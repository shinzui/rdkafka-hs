module Kafka.Integration.TransactionErrorTest (tests) where

import Control.Concurrent (forkFinally, forkIOWithUnmask, killThread, threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar, tryReadMVar)
import Control.Exception (AsyncException (ThreadKilled), SomeException, allowInterrupt, bracket, bracket_, finally, fromException, throwIO, try)
import Control.Monad (forM_, replicateM, replicateM_, void, when)
import Data.ByteString qualified as BS
import Data.Either (isLeft)
import Data.Int (Int64)
import Data.List (sort, sortOn)
import Data.Map.Strict qualified as M
import Data.Text qualified as Text
import GHC.Conc (BlockReason (BlockedOnException), ThreadStatus (ThreadBlocked), threadStatus)
import Kafka.Consumer qualified as C
import Kafka.Integration.TransactionFenceTest qualified as Fence
import Kafka.Producer qualified as P
import Kafka.TestEnv
import Kafka.Topic qualified as Topic
import Kafka.Transaction qualified as T
import Kafka.TransactionTestSupport
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

tests :: TestEnv -> TestTree
tests testEnv =
  testGroup "transaction-errors" $
    [ Fence.tests testEnv,
      pairErrors testEnv,
      testCase "subscribed offset cancellation during decoding releases all owners" $
        withTopic testEnv "cancel-subscribed" 1 $ \topic ordinary -> do
          produceTo ordinary topic 0 "record"
          let props = C.brokersList (teBrokers testEnv) <> C.groupId (makeGroupId testEnv "cancel-subscribed") <> C.noAutoCommit
          withTxFault 20 $ bracket (mkConsumerFor topic props) releaseConsumer $ \reader -> do
            rs <- T.pollTransactionBatch reader (C.Timeout 10000) (C.BatchSize 1)
            case rs of
              [Right r] -> withLists 0 $ do
                cancelDuringDecode (T.commitTransactionRecordOffset ordinary reader r (C.Timeout 1000))
                checkLists 1
                mapM txStat [6, 7, 16, 17, 18] >>= (@?= [1, 1, 1, 1, 0])
              _ -> assertFailure "no wrapped record",
      testCase "transaction-error-leak-probe releases 300 immediate native errors" $
        withClients testEnv "leaks" $ \producer consumer -> withTxFault 0 $ do
          replicateM_ 100 $ forM_ ["init", "begin", "abort"] $ \operation ->
            runOperation operation producer consumer >>= (@?= notConfigured)
          txStat 0 >>= (@?= 300)
          balanced 300,
      testCase "native allocation control detects the inherited three-error leak" $
        withClients testEnv "control" $ \producer _ -> withTxFault 0 $ do
          T.beginTransaction producer >>= (@?= notConfigured)
          balanced 1
          nativeLeakControl
          txStat 0 >>= (@?= 4)
          txStat 1 >>= (@?= 1),
      testCase "initialization timeout destroys its native error on each retry" $
        withTxProducer testEnv "timeout" True ["127.0.0.1:1"] $ \producer -> withTxFault 0 $ do
          replicateM_ 3 $ T.initTransactions producer (C.Timeout 10) >>= (@?= Just (C.KafkaResponseError C.RdKafkaRespErrTimedOut))
          txStat 0 >>= (@?= 3)
          balanced 3,
      testCase "zero-timeout initialization resumes successfully against the broker" $
        withTxProducer testEnv "resume" True (teBrokers testEnv) $ \producer -> withTxFault 0 $ do
          T.initTransactions producer (C.Timeout 0) >>= (@?= Just (C.KafkaResponseError C.RdKafkaRespErrTimedOut))
          T.initTransactions producer (C.Timeout 10000) >>= (@?= Nothing)
          T.beginTransaction producer >>= (@?= Nothing)
          T.commitTransaction producer (C.Timeout 10000) >>= noTxError
          balanced 1,
      testCase "transaction state errors preserve empty commit and abort recovery" $
        withTxProducer testEnv "states" True (teBrokers testEnv) $ \producer -> withTxFault 0 $ do
          T.beginTransaction producer >>= (@?= stateError)
          T.initTransactions producer (C.Timeout 10000) >>= (@?= Nothing)
          T.beginTransaction producer >>= (@?= Nothing)
          T.beginTransaction producer >>= (@?= stateError)
          T.abortTransaction producer (C.Timeout 10000) >>= (@?= Nothing)
          T.abortTransaction producer (C.Timeout 1000) >>= (@?= stateError)
          T.commitTransaction producer (C.Timeout 1000) >>= checkTx C.RdKafkaRespErrState (False, False, False)
          T.beginTransaction producer >>= (@?= Nothing)
          T.commitTransaction producer (C.Timeout 10000) >>= noTxError
          T.initTransactions producer (C.Timeout 1000) >>= (@?= stateError)
          txStat 0 >>= (@?= 5)
          balanced 5,
      testCase "duplicate transactional IDs report a real fatal fencing error" $ fencing testEnv,
      testCase "broker-rejected delivery requires abort and permits a successful new transaction" $ abortRecovery testEnv
    ]
      <> [ testCase (operation <> " without transactional ID preserves native code and destroys error") $
             withClients testEnv operation $ \producer consumer -> withTxFault 0 $ do
               runOperation operation producer consumer >>= (@?= notConfigured)
               balanced 1
               if operation == "offset" then metadataBalanced else pure ()
         | operation <- operations
         ]
      <> [ testCase (operation <> " NULL return remains success") $
             withClients testEnv ("null-" <> operation) $ \producer consumer -> withTxFault 201 $ do
               runOperation operation producer consumer >>= (@?= Nothing)
               txStat 0 >>= (@?= 0)
               balanced 0
         | operation <- operations
         ]
      <> [ testCase (operation <> " invalid native code still destroys acquired error") $
             withClients testEnv ("decode-" <> operation) $ \producer consumer -> withTxFault 200 $ do
               result <- try @SomeException (runOperation operation producer consumer)
               assertBool (show result) (isLeft result)
               balanced 1
               if operation == "offset" then metadataBalanced else pure ()
         | operation <- operations
         ]
      <> [ testCase (operation <> " copies native flag combination " <> show bits <> " before destruction") $ do
             when (bits /= 0) requireNativeFlagDiagnostics
             withClients testEnv ("flags-" <> operation <> show bits) $ \producer consumer -> withTxFault (100 + bits) $ do
               result <- if operation == "commit" then T.commitTransaction producer (C.Timeout 1000) else T.commitOffsetMessageTransaction producer consumer dummy (C.Timeout 1000)
               checkTx C.RdKafkaRespErrState (odd bits, odd (bits `div` 2), odd (bits `div` 4)) result
               balanced 1
               forM_ [2 .. 5] $ \index -> txStat index >>= (@?= 1)
               if operation == "offset" then metadataBalanced >> (txStat 12 >>= (@?= 8)) else pure ()
         | operation <- ["commit", "offset"],
           bits <- [0 .. 7]
         ]
      <> [ testCase (operation <> " cancellation at decoder stage " <> show stage <> " releases once") $
             withClients testEnv ("cancel-" <> operation <> show stage) $ \producer consumer ->
               withTxFault stage (cancelDecoder operation producer consumer)
         | operation <- operations,
           stage <- if operation `elem` ["commit", "offset"] then [20 .. 23] else [20]
         ]
      <> [ testCase (label <> " commit publishes output and source next offset atomically; abort publishes neither") $
             atomicOffsets testEnv label mode
         | (label, mode) <- [("async", C.CallbackPollModeAsync), ("sync", C.CallbackPollModeSync)]
         ]
      <> [ testCase (label <> " stages two partition positions once and commits or aborts all output") $
             atomicPair testEnv label mode
         | (label, mode) <- [("sync", C.CallbackPollModeSync), ("async", C.CallbackPollModeAsync)]
         ]

operations :: [String]
operations = ["init", "begin", "abort", "commit", "offset"]

notConfigured, stateError :: Maybe C.KafkaError
notConfigured = Just (C.KafkaResponseError C.RdKafkaRespErrNotConfigured)
stateError = Just (C.KafkaResponseError C.RdKafkaRespErrState)

dummy :: C.ConsumerRecord (Maybe BS.ByteString) (Maybe BS.ByteString)
dummy = C.ConsumerRecord (C.TopicName "transaction-source-fixture") (C.PartitionId 0) (C.Offset 7) C.NoTimestamp mempty Nothing Nothing

runOperation :: String -> P.KafkaProducer -> C.KafkaConsumer -> IO (Maybe C.KafkaError)
runOperation operation producer consumer = case operation of
  "init" -> T.initTransactions producer (C.Timeout 1000)
  "begin" -> T.beginTransaction producer
  "abort" -> T.abortTransaction producer (C.Timeout 1000)
  "commit" -> fmap T.getKafkaError <$> T.commitTransaction producer (C.Timeout 1000)
  _ -> fmap T.getKafkaError <$> T.commitOffsetMessageTransaction producer consumer dummy (C.Timeout 1000)

withClients :: TestEnv -> String -> (P.KafkaProducer -> C.KafkaConsumer -> IO a) -> IO a
withClients testEnv label action = withTxProducer testEnv label False (teBrokers testEnv) $ \producer ->
  bracket
    (C.newAssignedConsumer (C.brokersList (teBrokers testEnv) <> C.groupId (makeGroupId testEnv (Text.pack ("tx-" <> label))) <> C.noAutoCommit) >>= either throwIO pure)
    releaseConsumer
    (action producer)

balanced :: Int64 -> IO ()
balanced count = do
  txStat 0 >>= (@?= count)
  txStat 1 >>= (@?= count)
  txStat 8 >>= (@?= 0)

metadataBalanced :: IO ()
metadataBalanced = do
  txStat 6 >>= (@?= 1)
  txStat 7 >>= (@?= 1)

checkTx :: C.RdKafkaRespErrT -> (Bool, Bool, Bool) -> Maybe T.TxError -> IO ()
checkTx code flags = \case
  Nothing -> assertFailure "expected a native transaction error"
  Just result -> do
    T.getKafkaError result @?= C.KafkaResponseError code
    (T.kafkaErrorIsFatal result, T.kafkaErrorIsRetriable result, T.kafkaErrorTxnRequiresAbort result) @?= flags

bounded :: IO a -> IO a
bounded action = timeout 10000000 action >>= maybe (assertFailure "transaction stage timed out") pure

cancelDecoder :: String -> P.KafkaProducer -> C.KafkaConsumer -> IO ()
cancelDecoder operation producer consumer = do
  cancelDuringDecode (runOperation operation producer consumer)
  when (operation == "offset") metadataBalanced

cancelDuringDecode :: IO a -> IO ()
cancelDuringDecode action = do
  done <- newEmptyMVar
  worker <- forkIOWithUnmask $ \unmask -> try @SomeException (unmask (action <* allowInterrupt)) >>= putMVar done
  flip finally (releaseTxBoundary >> bounded (readMVar done)) $ do
    awaitTxBoundary
    txStat 0 >>= (@?= 1)
    txStat 1 >>= (@?= 0)
    killed <- newEmptyMVar
    killer <- forkFinally (killThread worker) (putMVar killed)
    let awaitPending =
          threadStatus killer >>= \status ->
            if status == ThreadBlocked BlockedOnException then pure () else threadDelay 1000 >> awaitPending
    bounded awaitPending
    tryReadMVar done >>= maybe (pure ()) (const (assertFailure "decoder returned before observed cancellation"))
    releaseTxBoundary
    bounded (readMVar done) >>= \case
      Left exception -> (fromException exception :: Maybe AsyncException) @?= Just ThreadKilled
      Right _ -> assertFailure "pending decoder cancellation was not delivered"
    bounded (readMVar killed) >>= either throwIO pure
    balanced 1

pairErrors :: TestEnv -> TestTree
pairErrors env =
  testGroup "partition list" $
    [ testCase "rejects embedded NUL before allocation" $
        invalid (second {C.tpTopicName = "other\0topic"}) "topic name contains NUL",
      testCase "rejects oversized partition before allocation" $
        invalid (second {C.tpPartition = C.PartitionId maxBound}) "partition is outside the C int range",
      testCase "preserves real not-configured error" $
        attempt 0 (>>= checkTx C.RdKafkaRespErrNotConfigured (False, False, False)),
      testCase "NULL return remains success" $ attempt 201 (>>= noTxError),
      testCase "decoder exception releases all owners" $ attempt 200 $ \send ->
        try @SomeException send >>= assertBool "expected decoder exception" . isLeft
    ]
      <> [ testCase ("copies native flags " <> show bits) $ do
             when (bits /= 0) requireNativeFlagDiagnostics
             attempt (100 + bits) $ \send -> do
               send >>= checkTx C.RdKafkaRespErrState (odd bits, odd (div bits 2), odd (div bits 4))
               mapM txStat [2 .. 5] >>= (@?= [1, 1, 1, 1])
         | bits <- [0 .. 7]
         ]
      <> [ testCase ("cancellation at decoder stage " <> show stage) $ attempt stage cancelDuringDecode
         | stage <- [20 .. 23]
         ]
  where
    first = C.TopicPartition "z-source" (C.PartitionId 7) (C.PartitionOffset 4294967297)
    second = C.TopicPartition "a-source" (C.PartitionId 2) (C.PartitionOffset 0)
    invalid bad reason = withClients env "invalid-pair" $ \producer reader -> withTxFault 0 $ withLists 0 $ do
      T.commitPartitionsOffsetsTransaction producer reader [first, bad] (C.Timeout 1000) >>= \case
        Nothing -> assertFailure "accepted invalid positions"
        Just e -> do
          T.getKafkaError e @?= C.KafkaBadSpecification reason
          (T.kafkaErrorIsFatal e, T.kafkaErrorIsRetriable e, T.kafkaErrorTxnRequiresAbort e) @?= (False, False, False)
      checkLists 0
      sendCount >>= (@?= 0)
      mapM txStat [6, 11, 16] >>= (@?= [0, 0, 0])
    attempt mode check = withClients env ("pair-" <> show mode) $ \producer reader -> withTxFault mode $ withLists 0 $ do
      check (T.commitPartitionsOffsetsTransaction producer reader [first, second] (C.Timeout 1000))
      checkSentPair [first, second]
      checkLists 1
      mapM txStat [6, 7, 11, 16, 17, 18] >>= (@?= [1, 1, 1, 0, 0, 0])
      balanced (if mode == 201 then 0 else 1)

atomicPair :: TestEnv -> String -> C.CallbackPollMode -> IO ()
atomicPair env label mode =
  withTopic env (name <> "-source") 2 $ \source ordinary ->
    withTopic env (name <> "-output") 1 $ \output _ ->
      withTxProducer env (Text.unpack name) True (teBrokers env) $ \producer -> do
        let inputs = [(0, 0, "a"), (0, 1, "b"), (1, 0, "c")]
            labels prefix = [prefix <> value | (_, _, value) <- inputs]
            pair a b = [C.TopicPartition source (C.PartitionId 0) a, C.TopicPartition source (C.PartitionId 1) b]
            initial = pair C.PartitionOffsetInvalid C.PartitionOffsetInvalid
            next = pair (C.PartitionOffset 2) (C.PartitionOffset 1)
            keys = [(C.tpTopicName tp, C.tpPartition tp) | tp <- next]
            acquire = C.newConsumer (props name) (C.topics [source] <> C.offsetReset C.Earliest) >>= either throwIO pure
        forM_ inputs $ \(pid, _, value) -> produceTo ordinary source pid value
        bracket acquire releaseConsumer $ \reader -> do
          records <- replicateM 3 (C.pollMessage reader limit >>= either throwIO pure)
          sort [(C.crTopic r, C.crPartition r, C.crOffset r, C.crValue r) | r <- records]
            @?= [(source, C.PartitionId pid, C.Offset offset, Just value) | (pid, offset, value) <- inputs]
          (_, original@(generation, member)) <- withTxFault 0 $ sampleAssignment (C.assignment reader >>= either throwIO pure)
          when (mode == C.CallbackPollModeAsync) $
            assertBool "missing read membership" (generation > 0 && not (BS.null member))
          let checkPositions expected = do
                actual <- C.committed reader limit keys >>= either throwIO pure
                sortOn C.tpPartition actual @?= expected
              stage prefix = do
                T.beginTransaction producer >>= (@?= Nothing)
                mapM_ (produceTo producer output 0) (labels prefix)
                withTxFault 0 $ withLists 0 $ do
                  T.commitPartitionsOffsetsTransaction producer reader next limit >>= noTxError
                  checkSentPair next
                  checkLists 1
                  balanced 0
                  case mode of
                    C.CallbackPollModeAsync -> do
                      sentMembership >>= (@?= original)
                      mapM txStat [6, 7, 11, 16, 17] >>= (@?= [0, 0, 0, 1, 1])
                    C.CallbackPollModeSync -> metadataBalanced
          checkPositions initial
          T.initTransactions producer limit >>= (@?= Nothing)
          stage "abort-"
          T.abortTransaction producer limit >>= (@?= Nothing)
          checkPositions initial
          stage "commit-"
          T.commitTransaction producer limit >>= noTxError
          checkPositions next
        let visibleAt level = Fence.checkOutputWith (props (name <> level) <> C.extraProp "isolation.level" level) output
        visibleAt "read_committed" (labels "commit-")
        visibleAt "read_uncommitted" (labels "abort-" <> labels "commit-")
  where
    limit = C.Timeout 10000
    name = Text.pack ("tx-pair-" <> label)
    props group = C.brokersList (teBrokers env) <> C.groupId (makeGroupId env group) <> C.noAutoCommit <> C.noAutoOffsetStore <> C.callbackPollMode mode

atomicOffsets :: TestEnv -> String -> C.CallbackPollMode -> IO ()
atomicOffsets testEnv label mode =
  withTopic testEnv (Text.pack ("tx-source-" <> label)) 1 $ \source ordinary ->
    withTopic testEnv (Text.pack ("tx-output-" <> label)) 1 $ \output _ ->
      withTxProducer testEnv ("atomic-" <> label) True (teBrokers testEnv) $ \producer -> do
        produceTo ordinary source 0 "first-input"
        produceTo ordinary source 0 "second-input"
        let props = C.brokersList (teBrokers testEnv) <> C.groupId (makeGroupId testEnv (Text.pack ("tx-source-" <> label))) <> C.noAutoCommit <> C.noAutoOffsetStore <> C.callbackPollMode mode
        bracket (C.newConsumer props (C.topics [source] <> C.offsetReset C.Earliest) >>= either throwIO pure) releaseConsumer $ \consumer -> do
          first <- C.pollMessage consumer (C.Timeout 10000) >>= either throwIO pure
          C.crOffset first @?= C.Offset 0
          committedOffset consumer source >>= (@?= C.PartitionOffsetInvalid)
          T.initTransactions producer (C.Timeout 10000) >>= (@?= Nothing)
          T.beginTransaction producer >>= (@?= Nothing)
          produceTo producer output 0 "aborted-output"
          T.commitOffsetMessageTransaction producer consumer first (C.Timeout 10000) >>= noTxError
          T.abortTransaction producer (C.Timeout 10000) >>= (@?= Nothing)
          committedOffset consumer source >>= (@?= C.PartitionOffsetInvalid)
          T.beginTransaction producer >>= (@?= Nothing)
          produceTo producer output 0 "committed-output"
          T.commitOffsetMessageTransaction producer consumer first (C.Timeout 10000) >>= noTxError
          T.commitTransaction producer (C.Timeout 10000) >>= noTxError
          committedOffset consumer source >>= (@?= C.PartitionOffset 1)
          second <- C.pollMessage consumer (C.Timeout 10000) >>= either throwIO pure
          C.crOffset second @?= C.Offset 1
          T.beginTransaction producer >>= (@?= Nothing)
          produceTo producer output 0 "next-output"
          T.commitOffsetMessageTransaction producer consumer second (C.Timeout 10000) >>= noTxError
          T.commitTransaction producer (C.Timeout 10000) >>= noTxError
          committedOffset consumer source >>= (@?= C.PartitionOffset 2)
        visible testEnv mode (label <> "-committed") output "read_committed" ["committed-output", "next-output"]
        visible testEnv mode (label <> "-uncommitted") output "read_uncommitted" ["aborted-output", "committed-output", "next-output"]

committedOffset :: C.KafkaConsumer -> C.TopicName -> IO C.PartitionOffset
committedOffset consumer topic =
  C.committed consumer (C.Timeout 10000) [(topic, C.PartitionId 0)] >>= \case
    Right [C.TopicPartition actual (C.PartitionId 0) offset] | actual == topic -> pure offset
    other -> assertFailure (show other)

visible :: TestEnv -> C.CallbackPollMode -> String -> C.TopicName -> Text.Text -> [BS.ByteString] -> IO ()
visible testEnv mode label topic level expected = bracket acquire releaseConsumer $ \consumer -> do
  C.assign consumer [C.TopicPartition topic (C.PartitionId 0) C.PartitionOffsetBeginning] >>= (@?= Nothing)
  records <- receiveMessages consumer (length expected) >>= either throwIO pure
  map C.crValue records @?= map Just expected
  where
    acquire =
      C.newAssignedConsumer
        (C.brokersList (teBrokers testEnv) <> C.groupId (makeGroupId testEnv (Text.pack ("tx-visible-" <> label))) <> C.noAutoCommit <> C.callbackPollMode mode <> C.extraProps (M.singleton "isolation.level" level))
        >>= either throwIO pure

fencing :: TestEnv -> IO ()
fencing testEnv = withTopic testEnv "tx-fencing" 1 $ \topic _ ->
  withTxProducer testEnv "fenced" True (teBrokers testEnv) $ \first -> do
    T.initTransactions first (C.Timeout 10000) >>= (@?= Nothing)
    T.beginTransaction first >>= (@?= Nothing)
    produceTo first topic 0 "fenced-output"
    withTxProducer testEnv "fenced" True (teBrokers testEnv) $ \replacement -> do
      T.initTransactions replacement (C.Timeout 10000) >>= (@?= Nothing)
      withTxFault 0 $ do
        T.commitTransaction first (C.Timeout 10000) >>= checkTx C.RdKafkaRespErrFenced (True, False, False)
        balanced 1
      T.beginTransaction replacement >>= (@?= Nothing)
      produceTo replacement topic 0 "replacement-output"
      T.commitTransaction replacement (C.Timeout 10000) >>= noTxError
      visible testEnv C.CallbackPollModeSync "fencing" topic "read_committed" ["replacement-output"]

abortRecovery :: TestEnv -> IO ()
abortRecovery testEnv = withTxProducer testEnv "small-admin" False (teBrokers testEnv) $ \admin -> do
  let topic = C.TopicName (prefixedName testEnv "tx-small-records")
      request = Topic.NewTopic topic (Topic.PartitionCount 1) (Topic.ReplicationFactor 1) (M.singleton "max.message.bytes" "1024")
  bracket_
    (Topic.createTopic admin request >>= either throwIO (const (pure ())))
    (void (Topic.deleteTopic admin topic))
    $ withTxProducer testEnv "abort-recovery" True (teBrokers testEnv)
    $ \producer -> do
      T.initTransactions producer (C.Timeout 10000) >>= (@?= Nothing)
      T.beginTransaction producer >>= (@?= Nothing)
      report <- newEmptyMVar
      let record = P.ProducerRecord topic (P.SpecifiedPartition 0) Nothing (Just (BS.replicate 4096 97)) mempty
      P.produceMessage' producer record (putMVar report) >>= (@?= Right ())
      P.flushProducerTimeout producer (C.Timeout 10000) >>= (@?= Nothing)
      bounded (readMVar report) >>= (@?= P.DeliveryFailure record (C.KafkaResponseError C.RdKafkaRespErrMsgSizeTooLarge))
      withTxFault 0 $ do
        T.commitTransaction producer (C.Timeout 10000) >>= checkTx C.RdKafkaRespErrMsgSizeTooLarge (False, False, True)
        balanced 1
      T.abortTransaction producer (C.Timeout 10000) >>= (@?= Nothing)
      T.beginTransaction producer >>= (@?= Nothing)
      let recovered = P.ProducerRecord topic (P.SpecifiedPartition 0) Nothing (Just "recovered-output") mempty
      recovery <- newEmptyMVar
      P.produceMessage' producer recovered (putMVar recovery) >>= (@?= Right ())
      P.flushProducerTimeout producer (C.Timeout 10000) >>= (@?= Nothing)
      bounded (readMVar recovery) >>= \case
        P.DeliverySuccess actual _ -> actual @?= recovered
        P.DeliveryFailure actual (C.KafkaResponseError C.RdKafkaRespErrPurgeQueue) -> do
          actual @?= recovered
          -- Apache 4.4/native 2.16 can reject this first recovery with a
          -- sequence error. An independent C probe reproduces the exact
          -- purge/abort-required sequence. Honor that native decision once;
          -- no arbitrary delivery error or unbounded retry is accepted.
          withTxFault 0 $ do
            T.commitTransaction producer (C.Timeout 10000) >>= checkTx C.RdKafkaRespErrOutOfOrderSequenceNumber (False, False, True)
            balanced 1
          T.abortTransaction producer (C.Timeout 10000) >>= (@?= Nothing)
          T.beginTransaction producer >>= (@?= Nothing)
          produceTo producer topic 0 "recovered-output"
          putStrLn "[transaction-recovery] observed purge and abort-required sequence error; next transaction delivered"
        other -> assertFailure (show other)
      T.commitTransaction producer (C.Timeout 10000) >>= noTxError
      visible testEnv C.CallbackPollModeSync "abort-recovery" topic "read_committed" ["recovered-output"]
