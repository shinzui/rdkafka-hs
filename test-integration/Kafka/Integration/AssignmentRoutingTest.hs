module Kafka.Integration.AssignmentRoutingTest (tests, stress) where

import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar)
import Control.Exception (bracket, onException, throwIO)
import Control.Monad (forM, forM_, unless, when)
import Data.ByteString.Char8 qualified as BS
import Data.IORef
import Data.Int (Int64)
import Data.List (sort)
import Data.Map.Strict qualified as Map
import Data.Text qualified as Text
import Kafka.Consumer
import Kafka.ConsumerStateSupport
import Kafka.Producer qualified as P
import Kafka.TestEnv
import Kafka.TransactionTestSupport (txStat, withTxFault)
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
        [ testCase "order" $ order env strategy mode,
          testCase "delivery" $ delivery env strategy mode False 10
        ]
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
  let go [] = pure ()
      go ((RebalanceBeforeAssign ps, start) : (RebalanceAssign qs, end) : rest) = do
        sort ps @?= sort qs
        checkAddition strategy mode ps (take (end - start) (drop start calls))
        go rest
      go ((RebalanceBeforeRevoke _, start) : (RebalanceRevoke _, end) : rest) = (start @?= end) >> go rest
      go unexpected = assertFailure ("incomplete callback " <> show unexpected)
  go events

checkAddition :: Strategy -> CallbackPollMode -> [Partition] -> [RouteCall] -> IO ()
checkAddition strategy mode ps calls = do
  let (routes, native) = break (== Action (if strategy == Eager then "assign" else "incremental")) calls
      async = mode == CallbackPollModeAsync
      expected = if async then [OnPartition op p | p <- ps, op <- ["lookup", "forward", "release"]] else []
  assertBool ("wrong routing order " <> show calls) (sort routes == sort expected)
  case native of
    _ : xs -> do
      let (members, after) = splitAt (length ps) xs
      sort members @?= sort (map (OnPartition "member") ps)
      after @?= Action "success" : [Action "metadata" | async]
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
