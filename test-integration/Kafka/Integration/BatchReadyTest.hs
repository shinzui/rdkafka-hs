module Kafka.Integration.BatchReadyTest (tests, runBatchReadyProbe) where

import Control.Concurrent (ThreadId, forkOS, threadDelay)
import Control.Concurrent.MVar (MVar, isEmptyMVar, newEmptyMVar, putMVar, readMVar, tryPutMVar, tryReadMVar)
import Control.Exception (SomeException, bracket, finally, mask, throwIO, try)
import Control.Monad (foldM, forM, forM_, unless, void, when)
import Data.ByteString.Char8 qualified as BS
import Data.Either (partitionEithers)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.List (sort)
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import GHC.Conc (BlockReason (BlockedOnMVar), ThreadStatus (ThreadBlocked), threadStatus)
import Kafka.CallbackTestSupport (runChildProbe)
import Kafka.Consumer
import Kafka.ConsumerStateSupport (queueEventStat, withQueueTracking)
import Kafka.MessageTestSupport
import Kafka.Producer qualified as P
import Kafka.TestEnv
import System.Environment (lookupEnv)
import System.Exit (die)
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

tests :: TestEnv -> TestTree
tests env =
  testGroup
    "batch-ready"
    [ testCase "ready-latency" $ withBacklog env "ready-latency" readyLatency,
      testCase "idle callback progress" $ idleProgress env,
      testCase "callback first" $ probe "callback",
      testCase "batch first" $ probe "batch",
      testCase "destroy during callback" $ probe "destroy",
      testCase "retry expires waiting for the callback lock" $ probe "retry-timeout",
      testCase "retry observes shutdown under the callback lock" $ probe "retry-stop",
      testCase "rebalance under load" $ withBacklog env "batch-handoff" handoff
    ]
  where
    probe scenario = runChildProbe "batch-ready" ["--batch-ready-probe", scenario]

properties :: TestEnv -> Text -> ConsumerProperties
properties env label = brokersList (teBrokers env) <> groupId (makeGroupId env label) <> noAutoCommit

subscribe :: TopicName -> ConsumerProperties -> IO KafkaConsumer
subscribe topic props = newConsumer props (testSubscription topic) >>= either throwIO pure

payload :: Int -> Int -> BS.ByteString
payload partition number = BS.pack (show partition <> ":" <> show number)

-- Flush once for the whole topic. Keep the reports separate so an unrelated
-- success cannot stand in for a rejected or missing record.
withBacklog :: TestEnv -> Text -> (TopicName -> ConsumerProperties -> IO a) -> IO a
withBacklog env label action = withTopic env label 4 $ \topic producer -> do
  let records = [P.ProducerRecord topic (P.SpecifiedPartition p) Nothing (Just (payload p n)) mempty | p <- [0 .. 3], n <- [0 .. 1999]]
  slots <- forM records $ \record -> (record,) <$> newEmptyMVar
  let failure reason = do
        delivered <- length . filter isJust <$> traverse (tryReadMVar . snd) slots
        assertFailure (reason <> ", delivery reports=" <> show delivered)
  start <- getMonotonicTimeNSec
  result <- timeout 15000000 $ do
    forM_ slots $ \(record, slot) ->
      P.produceMessage' producer record (putMVar slot) >>= either (failure . show . (record,)) pure
    elapsed <- subtract start <$> getMonotonicTimeNSec
    let remaining = 15000 - fromIntegral (elapsed `div` 1000000)
    when (remaining <= 0) (failure "preload budget exhausted")
    P.flushProducerTimeout producer (Timeout remaining) >>= mapM_ (failure . show)
    forM_ slots $ \(record, slot) ->
      readMVar slot >>= \case
        P.DeliverySuccess actual _ | actual == record -> pure ()
        report -> failure (show (record, report))
  when (result == Nothing) (failure "preload timed out")
  action topic (properties env label)

readyDepth :: KafkaConsumer -> IO Int
readyDepth consumer = withQueueTracking $ do
  let loop = do
        setConsumerQueueIOEvent consumer Nothing
        depth <- queueEventStat 1
        if depth >= 2000 then pure depth else threadDelay 1000 >> loop
  timeout 10000000 loop >>= \case
    Just depth -> pure depth
    Nothing -> queueEventStat 1 >>= assertFailure . ("ready queue timed out at depth " <>) . show

milliseconds :: Word64 -> Double
milliseconds ns = fromIntegral ns / 1000000

readyLatency :: TopicName -> ConsumerProperties -> IO ()
readyLatency topic props = bracket (subscribe topic props) releaseConsumer $ \consumer -> do
  let firstRecord =
        pollMessage consumer (Timeout 200) >>= \case
          Left (KafkaResponseError RdKafkaRespErrTimedOut) -> firstRecord
          Left err -> throwIO err
          Right record -> pure record
      check offsets record = do
        let PartitionId p = crPartition record
            n = Map.findWithDefault 0 p offsets
        assertBool (show record) (p >= 0 && p < 4 && n < 2000)
        (crTopic record, p, crOffset record, crValue record) @?= (topic, p, Offset (fromIntegral n), Just (payload p n))
        pure (Map.insert p (n + 1) offsets)
  first <- timeout 10000000 firstRecord >>= maybe (assertFailure "first record timed out") pure
  depth <- readyDepth consumer
  initial <- check Map.empty first
  let sample (offsets, durations) index = do
        start <- getMonotonicTimeNSec
        batch <- pollMessageBatch consumer (Timeout 1000) (BatchSize 100)
        end <- getMonotonicTimeNSec
        let (errors, records) = partitionEithers batch
        when (length records /= 100 || not (null errors)) $
          assertFailure ("depth, full batches, successes, errors: " <> show (depth, index, length records, errors))
        next <- foldM check offsets records
        pure (next, (end - start) : durations)
  (_, samples) <- foldM sample (initial, []) [0 .. 19 :: Int]
  let times = sort samples
      middle = times !! 10
  putStrLn $ "depth=" <> show depth <> " full=" <> show (length samples) <> " errors=[] min/upper-middle/max ms=" <> show (map milliseconds [minimum times, middle, maximum times])
  assertBool ("ready upper middle exceeded 50 ms: " <> show (milliseconds middle)) (middle <= 50000000)

within :: Int -> String -> IO a -> IO a
within seconds label action = timeout (seconds * 1000000) action >>= maybe (assertFailure ("timeout waiting for " <> label)) pure

await :: String -> IO Bool -> IO ()
await label check = within 4 label loop
  where
    loop = check >>= \ok -> unless ok (threadDelay 1000 >> loop)

idleProgress :: TestEnv -> IO ()
idleProgress env = withTopic env "batch-idle" 1 $ \topic _ -> do
  assigned <- newEmptyMVar
  let onEvent _ = \case
        RebalanceAssign _ -> void (tryPutMVar assigned ())
        _ -> pure ()
      props = properties env "batch-idle" <> setCallback (rebalanceCallback onEvent)
  withIdleConsumer (subscribe topic props) releaseConsumer $ \_ -> do
    within 10 "background assignment" (readMVar assigned)
    before <- scheduleStat Background
    start <- getMonotonicTimeNSec
    threadDelay 1000000
    count <- subtract before <$> scheduleStat Background
    elapsed <- subtract start <$> getMonotonicTimeNSec
    putStrLn $ show count <> " background polls in " <> show (milliseconds elapsed) <> " ms"
    assertBool "idle poll rate outside bounds" (count >= 2 && fromIntegral count * 1000000000 <= 30 * elapsed)
    scheduleStat NonzeroCallback >>= (@?= 0)

type Result a = MVar (Either SomeException a)

joinWorker :: Result a -> IO a
joinWorker done = within 5 "worker completion" (readMVar done) >>= either throwIO pure

-- Open any held boundary before joining, including on assertion failure.
withWorker :: IO () -> IO a -> (ThreadId -> Result a -> IO b) -> IO b
withWorker release action body = mask $ \restore -> do
  done <- newEmptyMVar
  tid <- forkOS (try (restore action) >>= putMVar done)
  restore (body tid done) `finally` (release >> void (joinWorker done))

runBatchReadyProbe :: String -> IO ()
runBatchReadyProbe scenario = do
  brokers <- lookupEnv "RDKAFKA_TEST_BROKER" >>= either die pure . resolveBrokers
  env <- newTestEnv brokers
  withTopic env "batch-probe" 1 $ \topic producer -> do
    let props = properties env "batch-probe"
        send = produceTo producer topic 0
    beginPollProbe 0
    withScheduleTracking $ do
      case scenario of
        "callback" -> send "first" >> heldAssignment topic props callbackFirst
        "destroy" -> heldAssignment topic props destroyDuringCallback
        "retry-timeout" -> bracket (subscribe topic props) destroyConsumer (retryAfterLock False)
        "retry-stop" -> bracket (subscribe topic props) destroyConsumer (retryAfterLock True)
        "batch" -> do
          mapM_ send ["first", "second", "third"]
          bracket (subscribe topic props) destroyConsumer batchFirst
        _ -> die "unknown batch-ready probe"
      -- The existing Overlap counter also catches a client released before
      -- its queue. Conflicts includes callbacks active at either release.
      mapM pollStat [QueueRelease, ClientRelease, Overlap, Outstanding] >>= (@?= [1, 1, 0, 0])
      mapM scheduleStat [NonzeroCallback, Conflicts] >>= (@?= [0, 0])
      scheduleStat CallbackIn >>= \n -> scheduleStat CallbackOut >>= (@?= n)
      scheduleStat BatchIn >>= \n -> scheduleStat BatchOut >>= (@?= n)

heldAssignment :: TopicName -> ConsumerProperties -> (KafkaConsumer -> IO () -> IO ()) -> IO ()
heldAssignment topic props action = do
  entered <- newEmptyMVar
  gate <- newEmptyMVar
  expired <- newEmptyMVar
  let release = void (tryPutMVar gate ())
      onEvent _ = \case
        RebalanceAssign _ -> do
          first <- tryPutMVar entered ()
          when first $ do
            result <- timeout 5000000 (readMVar gate)
            when (result == Nothing) (void (tryPutMVar expired ()))
        _ -> pure ()
  bracket (subscribe topic (props <> setCallback (rebalanceCallback onEvent))) (\c -> release >> destroyConsumer c) $ \c -> do
    within 6 "held assignment" (readMVar entered)
    entries <- scheduleStat CallbackIn
    scheduleStat CallbackOut >>= (@?= entries - 1)
    action c release
  isEmptyMVar expired >>= (@?= True)

callbackFirst :: KafkaConsumer -> IO () -> IO ()
callbackFirst c release =
  withWorker release (observePoll (-1) (pollMessageBatch c (Timeout 3000) (BatchSize 1))) $ \tid done -> do
    awaitStat FatalCalls 1
    await "worker blocked on callback lock" ((== ThreadBlocked BlockedOnMVar) <$> threadStatus tid)
    mapM pollStat [ClientReads, BatchReads] >>= (@?= [0, 0])
    isEmptyMVar done >>= (@?= True)
    release
    records <- joinWorker done
    map (fmap crValue) records @?= [Right (Just "first")]
    pollStat ClientReads >>= (@?= 1)
    pollStat BatchReads >>= assertBool "missing native batch read" . (> 0)

batchFirst :: KafkaConsumer -> IO ()
batchFirst c = do
  await "three queued records" ((>= 3) <$> queuedRecords)
  withMessageFault 3 $
    withWorker releaseMessageBoundary (observePoll (-1) (pollMessageBatch c (Timeout 3000) (BatchSize 3))) $ \_ done -> do
      awaitMessageBoundary
      mapM scheduleStat [BatchIn, BatchOut] >>= (@?= [1, 1])
      before <- scheduleStat Background
      threadDelay 250000
      scheduleStat Background >>= (@?= before)
      releaseMessageBoundary
      records <- joinWorker done
      map (fmap crValue) records @?= map (Right . Just) ["first", "second", "third"]
      balanced 3
      await "background poll after copy" ((> before) <$> scheduleStat Background)

-- Hold a second batch's pre-read callback poll while the first batch
-- retries an empty slice. Neither a deadline nor shutdown permits the
-- waiting retry to start a new native read after it regains the lock.
retryAfterLock :: Bool -> KafkaConsumer -> IO ()
retryAfterLock stop c =
  withWorker release (batch (-1) (if stop then -1 else 500)) $ \tid first -> do
    awaitStat BatchReads 1
    withWorker release (batch 1 0) $ \_ second -> do
      awaitStat ClientReads 2
      await "retry blocked on callback lock" ((== ThreadBlocked BlockedOnMVar) <$> threadStatus tid)
      before <- pollStat BatchReads
      if stop
        then withWorker release (destroyConsumer c) $ \_ done -> do
          awaitClosed c
          release
          forM_ [first, second] $ \result ->
            joinWorker result >>= (@?= [Left (KafkaResponseError RdKafkaRespErrState)])
          joinWorker done
          pollStat BatchReads >>= (@?= before)
        else do
          threadDelay 600000
          release
          joinWorker first >>= (@?= [])
          joinWorker second >>= (@?= [])
          -- Only the second batch's nonblocking read is allowed.
          pollStat BatchReads >>= (@?= before + 1)
  where
    release = openGate 1
    batch slot ms = observePoll slot (pollMessageBatch c (Timeout ms) (BatchSize 1))

awaitClosed :: KafkaConsumer -> IO ()
awaitClosed c =
  await "closed admission" $
    pollMessageBatch c (Timeout 0) (BatchSize 0) >>= \case
      [Left (KafkaResponseError RdKafkaRespErrState)] -> pure True
      [] -> pure False
      other -> assertFailure (show other)

destroyDuringCallback :: KafkaConsumer -> IO () -> IO ()
destroyDuringCallback c release =
  withWorker release (destroyConsumer c) $ \_ done -> do
    awaitClosed c
    isEmptyMVar done >>= (@?= True)
    mapM pollStat [QueueRelease, ClientRelease] >>= (@?= [0, 0])
    release
    joinWorker done
    mapM pollStat [QueueRelease, ClientRelease] >>= (@?= [1, 1])
    entries <- scheduleStat CallbackIn
    threadDelay 250000
    scheduleStat CallbackIn >>= (@?= entries)

-- Keep a backlog for the whole join budget, even if no offsets are replayed.
-- Check delivery order only in readyLatency because these offsets are uncommitted.
handoff :: TopicName -> ConsumerProperties -> IO ()
handoff topic props = do
  initial <- newEmptyMVar
  revoked <- newEmptyMVar
  reassigned <- newEmptyMVar
  joined <- newEmptyMVar
  stop <- newEmptyMVar
  full <- newIORef (0 :: Int)
  let signal slot value = void (tryPutMVar slot value)
      firstEvent _ = \case
        RebalanceAssign ps -> do
          first <- tryPutMVar initial ps
          unless first (signal reassigned ps)
        RebalanceRevoke ps -> readIORef full >>= \n -> signal revoked (ps, n)
        _ -> pure ()
      secondEvent _ = \case
        RebalanceAssign ps -> signal joined ps
        _ -> pure ()
      start onEvent = subscribe topic (props <> setCallback (rebalanceCallback onEvent))
      poll c = do
        running <- isEmptyMVar stop
        when running $ do
          batch <- pollMessageBatch c (Timeout 100) (BatchSize 4)
          records <- traverse (either throwIO pure) batch
          when (length records == 4) (atomicModifyIORef' full (\n -> (n + 1, ())))
          threadDelay 20000
          poll c
      partitions = [(topic, PartitionId p) | p <- [0 .. 3]]
      halt = signal stop ()
  bracket (start firstEvent) releaseConsumer $ \first -> do
    within 10 "first assignment" (readMVar initial) >>= (\ps -> sort ps @?= partitions)
    withWorker halt (poll first) $ \_ done -> do
      await "first full batch" ((> 0) <$> readIORef full)
      let closeSecond second = (halt >> joinWorker done) `finally` releaseConsumer second
      within 30 "group handoff" $ bracket (start secondEvent) closeSecond $ \_ -> do
        atJoin <- readIORef full
        (removed, atRevoke) <- readMVar revoked
        sort removed @?= partitions
        assertBool "no full batches during join" (atRevoke > atJoin)
        left <- readMVar reassigned
        right <- readMVar joined
        assertBool "empty assignment" (not (null left || null right))
        sort (left <> right) @?= partitions
        -- Skip a possible in-flight batch and require a new full read.
        after <- readIORef full
        await "full batch after handoff" ((>= after + 2) <$> readIORef full)
        putStrLn $ "full batches during join=" <> show (atRevoke - atJoin) <> " assignments=" <> show (map snd left, map snd right)
