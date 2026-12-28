module Kafka.Integration.TransactionFenceTest (tests) where

import Control.Concurrent (threadDelay)
import Control.Exception (bracket, throwIO)
import Control.Monad (forM_, unless)
import Data.ByteString qualified as BS
import Data.IORef
import Data.Int (Int64)
import Data.List (sort)
import Data.Map.Strict qualified as M
import Data.Text qualified as Text
import Kafka.Consumer qualified as C
import Kafka.Producer qualified as P
import Kafka.TestEnv
import Kafka.Transaction qualified as T
import Kafka.TransactionTestSupport
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

type Record = C.ConsumerRecord (Maybe BS.ByteString) (Maybe BS.ByteString)

type Membership = (Int64, BS.ByteString)

type Events = IORef [C.RebalanceEvent]

tests :: TestEnv -> TestTree
tests env =
  testGroup
    "rebalance-fence"
    [ testCase "stable" $ fixture env "stable" "range" $ \source _ props producer ->
        withReader source props $ \reader _ -> withTxFault 0 $ do
          records <- initialBatch reader
          (_, original) <- assignment reader
          T.beginTransaction producer >>= (@?= Nothing)
          T.commitOffsetMessageTransaction producer reader (records M.! C.PartitionId 0) limit >>= noTxError
          sendCount >>= (@?= 1)
          sentMembership >>= (@?= original)
          T.commitTransaction producer limit >>= noTxError
          positions reader source >>= (@?= C.PartitionOffset 1 : replicate 3 C.PartitionOffsetInvalid),
      testCase "range" $ handoff env "range",
      testCase "cooperative-sticky" $ handoff env "cooperative-sticky"
    ]

limit :: C.Timeout
limit = C.Timeout 10000

partitions :: [C.PartitionId]
partitions = map C.PartitionId [0 .. 3]

fixture :: TestEnv -> String -> Text.Text -> (C.TopicName -> C.TopicName -> C.ConsumerProperties -> P.KafkaProducer -> IO ()) -> IO ()
fixture env name strategy action =
  withTopic env ("in-" <> label) 4 $ \source ordinary ->
    withTopic env ("out-" <> label) 1 $ \output _ ->
      withTxProducer env name True (teBrokers env) $ \producer -> do
        forM_ [0 .. 3] $ \p -> produceTo ordinary source p "input"
        T.initTransactions producer limit >>= (@?= Nothing)
        action source output props producer
  where
    label = Text.pack ("fence-" <> name)
    props =
      C.brokersList (teBrokers env)
        <> C.groupId (makeGroupId env label)
        <> C.noAutoCommit
        <> C.noAutoOffsetStore
        <> C.extraProps (M.fromList [("isolation.level", "read_committed"), ("partition.assignment.strategy", strategy)])

withReader :: C.TopicName -> C.ConsumerProperties -> (C.KafkaConsumer -> Events -> IO a) -> IO a
withReader source props action = do
  events <- newIORef []
  let signal _ event = atomicModifyIORef' events (\xs -> (event : xs, ()))
      acquire = C.newConsumer (props <> C.setCallback (C.rebalanceCallback signal)) (testSubscription source) >>= either throwIO pure
  bracket acquire releaseConsumer (\reader -> action reader events)

initialBatch :: C.KafkaConsumer -> IO (M.Map C.PartitionId Record)
initialBatch reader = timeout 20000000 (go M.empty) >>= maybe (assertFailure "missing input partition") pure
  where
    go records
      | M.keys records == partitions = pure records
      | otherwise = do
          batch <- C.pollMessageBatch reader (C.Timeout 200) (C.BatchSize 4) >>= traverse (either throwIO pure)
          go (M.union records (M.fromList [(C.crPartition r, r) | r <- batch]))

positions :: C.KafkaConsumer -> C.TopicName -> IO [C.PartitionOffset]
positions reader source = do
  ps <- C.committed reader limit [(source, p) | p <- partitions] >>= either throwIO pure
  map C.tpPartition ps @?= partitions
  pure (map C.tpOffset ps)

assignment :: C.KafkaConsumer -> IO ([C.PartitionId], Membership)
assignment reader = sampleAssignment $ sort . concat . M.elems <$> (C.assignment reader >>= either throwIO pure)

awaitJoin :: Int64 -> (C.KafkaConsumer, Events) -> (C.KafkaConsumer, Events) -> IO ([C.PartitionId], [C.PartitionId], Membership)
awaitJoin old (first, events) (second, other) = do
  lastSeen <- newIORef "no assignment"
  let handedOff (C.RebalanceAssign _ : xs) = any (\case C.RebalanceRevoke _ -> True; _ -> False) xs
      handedOff _ = False
      loop = do
        (left, identity@(generation, member)) <- assignment first
        (right, (generation', member')) <- assignment second
        a <- readIORef events
        b <- readIORef other
        writeIORef lastSeen (show (a, b, left, right, generation, generation'))
        if handedOff a
          && (case b of C.RebalanceAssign _ : _ -> True; _ -> False)
          && not (null left || null right)
          && sort (left <> right) == partitions
          && generation > old
          && generation == generation'
          && not (BS.null member || BS.null member')
          && member /= member'
          then pure (left, right, identity)
          else threadDelay 20000 >> loop
  timeout 30000000 loop >>= maybe (readIORef lastSeen >>= assertFailure . ("handoff timed out " <>)) pure

handoff :: TestEnv -> Text.Text -> IO ()
handoff env strategy = fixture env (Text.unpack strategy) strategy $ \source output props producer ->
  withTxFault 0 $ withReader source props $ \reader events -> do
    records <- initialBatch reader
    (owned, (old, member)) <- assignment reader
    owned @?= partitions
    assertBool "no initial membership" (old > 0 && not (BS.null member))
    T.beginTransaction producer >>= (@?= Nothing)
    produceTo producer output 0 "pending"
    withReader source props $ \second other -> do
      (retained, moved, later) <- awaitJoin old (reader, events) (second, other)
      forM_ (retained <> moved) $ \p -> do
        result <- T.commitOffsetMessageTransaction producer reader (records M.! p) limit
        case result of
          Nothing -> do
            sendCount >>= (@?= 1)
            sentMembership >>= (@?= later)
            assertFailure ("stale send succeeded with later generation " <> show (old, fst later))
          Just err -> do
            unless (T.kafkaErrorTxnRequiresAbort err) (assertFailure (show (T.getKafkaError err)))
            sendCount >>= (@?= 0)
      T.abortTransaction producer limit >>= (@?= Nothing)
      positions reader source >>= (@?= replicate 4 C.PartitionOffsetInvalid)
