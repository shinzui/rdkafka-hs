module Kafka.Integration.BatchReadyTest (tests) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar, tryReadMVar)
import Control.Exception (bracket, throwIO)
import Control.Monad (foldM, forM, forM_, when)
import Data.ByteString.Char8 qualified as BS
import Data.Either (partitionEithers)
import Data.List (sort)
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import Kafka.Consumer
import Kafka.ConsumerStateSupport (queueEventStat, withQueueTracking)
import Kafka.Producer qualified as P
import Kafka.TestEnv
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

tests :: TestEnv -> TestTree
tests env =
  testGroup
    "batch-ready"
    [ testCase "ready-latency" $ withBacklog env "ready-latency" readyLatency
    ]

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
