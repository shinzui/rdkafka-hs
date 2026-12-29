module Kafka.Integration.AssignmentRoutingTest (tests, stress, runRouteProbe) where

import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar, tryPutMVar)
import Control.Exception (bracket, fromException, onException, throwIO)
import Control.Monad (forM, forM_, unless, void, when)
import Data.ByteString.Char8 qualified as BS
import Data.IORef
import Data.Int (Int64)
import Data.List (sort, sortOn)
import Data.Map.Strict qualified as Map
import Data.Text qualified as Text
import GHC.Conc (getUncaughtExceptionHandler, setUncaughtExceptionHandler)
import Kafka.CallbackTestSupport (runChildProbe)
import Kafka.Consumer
import Kafka.ConsumerStateSupport
import Kafka.Producer qualified as P
import Kafka.TestEnv
import Kafka.TransactionTestSupport (sampleAssignment, txStat, withTxFault)
import System.Environment (lookupEnv)
import System.Exit (die)
import System.Timeout (timeout)
import Test.Tasty (TestTree, localOption, mkTimeout, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

data Strategy = Eager | Cooperative deriving stock (Eq, Show)

type Partition = (TopicName, PartitionId)

type History = [(RebalanceEvent, Int)]

data Reader = Reader {consumer :: KafkaConsumer, history :: IORef History, slot :: Int}

tests :: TestEnv -> TestTree
tests env =
  testGroup
    "assignment-routing"
    [ testGroup
        (show strategy <> " " <> show mode)
        $ [ testCase "order" $ order env strategy mode,
            testCase "delivery" $ delivery env strategy mode False 10,
            localOption (mkTimeout 180000000) $ testCase "handoff" $ handoff env strategy mode
          ]
          <> [testCase "missing second queue" $ runChildProbe "assignment-route" ["--assignment-route-probe", show strategy] | mode == CallbackPollModeAsync]
    | strategy <- [Eager, Cooperative],
      mode <- [CallbackPollModeAsync, CallbackPollModeSync]
    ]

stress :: Bool -> TestEnv -> TestTree
stress traced env =
  localOption (mkTimeout 180000000) $
    testGroup
      "assignment-stress"
      [ testCase (show strategy <> " 20000") $ delivery env strategy CallbackPollModeAsync traced 2500
      | strategy <- [Eager, Cooperative]
      ]

label :: String -> Strategy -> CallbackPollMode -> Text.Text
label kind strategy mode = Text.pack (kind <> "-" <> show strategy <> "-" <> show mode)

properties :: TestEnv -> Text.Text -> Strategy -> CallbackPollMode -> Bool -> ConsumerProperties
properties env name strategy mode traced =
  brokersList (teBrokers env)
    <> groupId (makeGroupId env name)
    <> noAutoCommit
    <> noAutoOffsetStore
    <> (if strategy == Cooperative then extraProp "partition.assignment.strategy" "cooperative-sticky" else mempty)
    <> (if mode == CallbackPollModeSync then callbackPollMode mode else mempty)
    <> (if traced then extraProp "debug" "cgrp,topic,fetch" else mempty)

withReader :: TopicName -> ConsumerProperties -> Int -> (Reader -> IO a) -> IO a
withReader topic props index action = do
  events <- newIORef []
  let mark _ event = do
        n <- routeCount index
        atomicModifyIORef' events (\xs -> ((event, n) : xs, ()))
      acquire = newConsumer (props <> setCallback (rebalanceCallback mark)) (testSubscription topic) >>= either throwIO pure
  bracket acquire releaseConsumer $ \c -> action (Reader c events index)

partitions :: TopicName -> [Partition]
partitions topic = [(topic, PartitionId p) | p <- [0 .. 7]]

assigned :: Reader -> IO [Partition]
assigned reader = do
  current <- assignment (consumer reader) >>= either throwIO pure
  pure $ sort [(t, p) | (t, ps) <- Map.toList current, p <- ps]

within :: Int -> String -> IO a -> IO a
within seconds name action = timeout (seconds * 1000000) action >>= maybe (assertFailure (name <> " timed out")) pure

initial :: Reader -> [Partition] -> IO () -> IO ()
initial reader ps drive = within 30 "first assignment" loop
  where
    loop =
      readIORef (history reader) >>= \case
        (RebalanceAssign _, _) : _ -> do
          assigned reader >>= (@?= ps)
          checkInitial reader ps
        _ -> drive >> loop

checkInitial :: Reader -> [Partition] -> IO ()
checkInitial reader ps = do
  events <- map fst <$> readIORef (history reader)
  case events of
    [RebalanceAssign after, RebalanceBeforeAssign before] -> (sort before, sort after) @?= (ps, ps)
    _ -> assertFailure ("unexpected rebalance history " <> show events)

order :: TestEnv -> Strategy -> CallbackPollMode -> IO ()
order env strategy mode = withTopic env name 8 $ \topic producer -> do
  let ps = partitions topic
  send producer ps 0 1
  withRoutingTrace False $ withTxFault 0 $ withReader topic (properties env name strategy mode False) 0 $ \reader -> do
    initial reader ps (pollConsumerEvents (consumer reader) (Just (Timeout 100)))
    checkTrace strategy mode reader
    txStat 11 >>= (@?= if mode == CallbackPollModeAsync then 1 else 0)
  where
    name = label "order" strategy mode

-- Compare each callback independently. The order of partitions in a native
-- list need not match the order in which the application routed them.
checkTrace :: Strategy -> CallbackPollMode -> Reader -> IO ()
checkTrace strategy mode reader = do
  calls <- routeHistory (slot reader)
  events <- reverse <$> readIORef (history reader)
  let go pos [] = pos @?= length calls
      go pos ((RebalanceBeforeAssign ps, start) : (RebalanceAssign qs, end) : rest) = do
        start @?= pos
        sort ps @?= sort qs
        checkAddition strategy mode ps (take (end - start) (drop start calls))
        go end rest
      go pos ((RebalanceBeforeRevoke ps, start) : (RebalanceRevoke qs, end) : rest) = do
        start @?= pos
        sort ps @?= sort qs
        start @?= end
        go end rest
      go _ unexpected = assertFailure ("incomplete callback " <> show unexpected)
  go 0 events

checkAddition :: Strategy -> CallbackPollMode -> [Partition] -> [RouteCall] -> IO ()
checkAddition strategy mode ps calls = do
  let async = mode == CallbackPollModeAsync
      expected = if async then [OnPartition op p | p <- ps, op <- ["lookup", "forward", "release"]] else []
  checkNative strategy ps expected async calls

checkNative :: Strategy -> [Partition] -> [RouteCall] -> Bool -> [RouteCall] -> IO ()
checkNative strategy ps expected capture calls = do
  let (routes, native) = break (== Action (if strategy == Eager then "assign" else "incremental")) calls
  -- Keep operation order within each partition, even if the list order varies.
  let key (OnPartition _ p) = Just p
      key (Action _) = Nothing
  assertBool ("wrong routing order " <> show calls) (sortOn key routes == sortOn key expected)
  case native of
    _ : xs -> do
      let (members, after) = splitAt (length ps) xs
      sort members @?= sort (map (OnPartition "member") ps)
      after @?= Action "success" : [Action "metadata" | capture]
    [] -> assertFailure "missing native assignment"

payload :: PartitionId -> Int64 -> BS.ByteString
payload (PartitionId p) n = BS.pack (show p <> ":" <> show n)

send :: P.KafkaProducer -> [Partition] -> Int64 -> Int64 -> IO ()
send producer ps start end = within 30 "preload and delivery reports" $ do
  reports <- forM [(t, p, n) | (t, p) <- ps, n <- [start .. end - 1]] $ \(topic, p, n) -> do
    ready <- newEmptyMVar
    let record = P.ProducerRecord topic (P.SpecifiedPartition (unPartitionId p)) Nothing (Just (payload p n)) mempty
    P.produceMessage' producer record (putMVar ready) >>= either (assertFailure . show) pure
    pure (record, ready)
  P.flushProducerTimeout producer (Timeout 15000) >>= (@?= Nothing)
  forM_ reports $ \(expected, ready) ->
    readMVar ready >>= \case
      P.DeliverySuccess actual _ -> actual @?= expected
      report -> assertFailure (show (expected, report))

type Counts = IORef (Map.Map Partition Int64)

-- Check every record at the read boundary, including any returned by a sync
-- poll while waiting for the first callback to finish.
poll :: Counts -> Reader -> [Partition] -> Int64 -> IO Bool
poll counts reader owned end =
  pollMessage (consumer reader) (Timeout 200) >>= \case
    Left (KafkaResponseError RdKafkaRespErrTimedOut) -> pure False
    Left err -> throwIO err
    Right record -> do
      let key = (crTopic record, crPartition record)
      n <- (Map.! key) <$> readIORef counts
      assertBool ("unexpected owner or replay " <> show record) (key `elem` owned && n < end)
      (crOffset record, crValue record) @?= (Offset n, Just (payload (snd key) n))
      modifyIORef' counts (Map.insert key (n + 1))
      pure True

idle :: Reader -> IO ()
idle reader = pollMessage (consumer reader) (Timeout 1000) >>= (@?= Left (KafkaResponseError RdKafkaRespErrTimedOut))

drain :: Counts -> [(Reader, [Partition])] -> Int64 -> IO ()
drain counts owners end = loop (0 :: Int)
  where
    loop misses = do
      current <- readIORef counts
      unless (all (\p -> current Map.! p == end) (concatMap snd owners)) $ do
        when (misses >= 100) (assertFailure "100 consecutive timeouts")
        received <- forM owners $ \(reader, ps) -> poll counts reader ps end
        loop (if or received then 0 else misses + length owners)

diagnose :: Counts -> Reader -> IO ()
diagnose counts reader = do
  print =<< readIORef (history reader)
  print =<< assignment (consumer reader)
  print =<< readIORef counts

delivery :: TestEnv -> Strategy -> CallbackPollMode -> Bool -> Int64 -> IO ()
delivery env strategy mode traced end = withTopic env name 8 $ \topic producer -> do
  let ps = partitions topic
  send producer ps 0 end
  counts <- newIORef (Map.fromList [(p, 0) | p <- ps])
  withReader topic (properties env name strategy mode traced) 0 $ \reader ->
    flip onException (diagnose counts reader) $ do
      initial reader ps (poll counts reader ps end >> pure ())
      drain counts [(reader, ps)] end
      idle reader
      checkInitial reader ps
      print . Map.elems =<< readIORef counts
  where
    name = label "delivery" strategy mode

-- During a transition all previously sent records have been consumed and
-- committed. Poll every member to drive sync callbacks and reject any replay.
awaitChange :: Counts -> [Reader] -> IO (Maybe a) -> IO a
awaitChange counts readers observe = within 30 "group transition" loop
  where
    loop = do
      forM_ readers $ \reader -> void (poll counts reader [] 0)
      observe >>= maybe loop pure

completedSince :: Reader -> Int -> IO Bool
completedSince reader previous =
  readIORef (history reader) >>= \case
    (RebalanceAssign _, _) : rest -> pure (length rest >= previous)
    _ -> pure False

awaitJoin :: Counts -> [Partition] -> Int64 -> Reader -> Reader -> IO ([Partition], [Partition], Int64)
awaitJoin counts ps old first second = awaitChange counts [first, second] $ do
  (left, (generation, member)) <- sampleAssignment (assigned first)
  (right, (generation', member')) <- sampleAssignment (assigned second)
  -- The first member has already completed its initial before/after pair.
  ready <- (&&) <$> completedSince first 2 <*> completedSince second 0
  let sameGroup = generation > old && generation == generation'
      distinct = member /= member' && not (BS.null member || BS.null member')
      split = not (null left || null right) && sort (left <> right) == ps
  pure $ if ready && sameGroup && distinct && split then Just (left, right, generation) else Nothing

-- The cooperative rejoin can produce several empty additions. Verify the
-- first one after revocation here and every native call in checkTrace.
checkEmptyAddition :: [Partition] -> [RebalanceEvent] -> IO ()
checkEmptyAddition moved events = case dropWhile beforeRevoke events of
  RebalanceRevoke ps : RebalanceBeforeAssign [] : RebalanceAssign [] : _ -> sort ps @?= moved
  _ -> assertFailure ("missing empty cooperative addition " <> show events)
  where
    beforeRevoke (RebalanceRevoke _) = False
    beforeRevoke _ = True

commitWave :: Int64 -> (Reader, [Partition]) -> IO ()
commitWave next (reader, ps) = do
  let offsets = [TopicPartition topic p (PartitionOffset next) | (topic, p) <- ps]
  commitPartitionsOffsets OffsetCommit (consumer reader) offsets >>= (@?= Nothing)
  committed (consumer reader) (Timeout 5000) ps >>= (@?= Right offsets)

handoff :: TestEnv -> Strategy -> CallbackPollMode -> IO ()
handoff env strategy mode = withTopic env name 8 $ \topic producer -> do
  let ps = partitions topic
      props = properties env name strategy mode False
  counts <- newIORef (Map.fromList [(p, 0) | p <- ps])
  let wave owners start = do
        send producer ps start (start + 10)
        drain counts owners (start + 10)
        forM_ owners $ \(reader, _) -> checkTrace strategy mode reader
  withRoutingTrace False $ withTxFault 0 $ withReader topic props 0 $ \first ->
    flip onException (diagnose counts first) $ do
      let sole = [(first, ps)]
      initial first ps (void (poll counts first [] 0))
      wave sole 0
      mapM_ (commitWave 10) sole
      (_, (old, _)) <- sampleAssignment (assigned first)
      (returned, retained, joined, beforeLeave) <- withReader topic props 1 $ \second ->
        flip onException (diagnose counts second) $ do
          (left, right, generation) <- awaitJoin counts ps old first second
          let shared = [(first, left), (second, right)]
          wave shared 10
          mapM_ (commitWave 20) shared
          events <- reverse . map fst <$> readIORef (history first)
          when (strategy == Cooperative) (checkEmptyAddition right events)
          pure (right, left, generation, length events)
      awaitChange counts [first] $ do
        (current, (g, _)) <- sampleAssignment (assigned first)
        ready <- completedSince first beforeLeave
        pure $ if ready && g > joined && current == ps then Just () else Nothing
      wave sole 20
      case (returned, retained) of
        (paused : _, active : _) -> do
          let c = consumer first
          start <- routeCount 0
          pausePartitions c [paused] >>= (@?= KafkaResponseError RdKafkaRespErrNoError)
          send producer [paused, active] 30 40
          drain counts [(first, [active])] 40
          idle first
          resumePartitions c [paused] >>= (@?= KafkaResponseError RdKafkaRespErrNoError)
          drain counts [(first, [paused])] 40
          idle first
          drop start <$> routeHistory 0 >>= (@?= [Action "pause", OnPartition "member" paused, Action "resume", OnPartition "member" paused])
        _ -> assertFailure "expected both returned and retained partitions"
  where
    name = label "handoff" strategy mode

-- Run in a child because the uncaught exception handler is process-wide.
-- The handler runs on a separate thread and can beat the callback's return.
runRouteProbe :: String -> IO ()
runRouteProbe protocol = do
  strategy <- case protocol of
    "Eager" -> pure Eager
    "Cooperative" -> pure Cooperative
    _ -> die "invalid route probe strategy"
  brokers <- lookupEnv "RDKAFKA_TEST_BROKER" >>= either die pure . resolveBrokers
  env <- newTestEnv brokers
  reported <- newEmptyMVar
  let name = "route-failure"
      props = properties env name strategy CallbackPollModeAsync False
  withTopic env name 3 $ \topic _ -> bracket getUncaughtExceptionHandler setUncaughtExceptionHandler $ \_ -> do
    setUncaughtExceptionHandler (void . tryPutMVar reported)
    withRoutingTrace True $ withTxFault 0 $ withReader topic props 0 $ \reader -> do
      failure <- within 10 "contained route failure" (readMVar reported)
      fromException failure @?= Just (KafkaResponseError RdKafkaRespErrState)
      pollConsumerEvents (consumer reader) (Just (Timeout 0))
      txStat 11 >>= (@?= 0)
      let ps = take 3 (partitions topic)
      assigned reader >>= (@?= ps)
      readIORef (history reader) >>= \case
        [(RebalanceBeforeAssign before, 0)] -> sort before @?= ps
        other -> assertFailure (show other)
      calls <- routeHistory 0
      case [p | OnPartition "lookup" p <- calls] of
        [a, b, c] -> do
          sort [a, b, c] @?= ps
          let routed p = [OnPartition op p | op <- ["lookup", "forward", "release"]]
          checkNative strategy ps (routed a <> [OnPartition "lookup" b] <> routed c) False calls
        _ -> assertFailure ("wrong lookup attempts " <> show calls)
