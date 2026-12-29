module Kafka.Integration.TransactionFenceTest (tests, checkOutputWith) where

import Control.Concurrent (forkFinally, newEmptyMVar, putMVar, readMVar, threadDelay)
import Control.Exception (SomeException, bracket, bracket_, finally, throwIO, try)
import Control.Monad (forM, forM_, void)
import Data.ByteString qualified as BS
import Data.ByteString.Char8 qualified as B8
import Data.Either (isLeft)
import Data.IORef
import Data.Int (Int64)
import Data.List (sort)
import Data.Map.Strict qualified as M
import Data.Text qualified as Text
import Kafka.Consumer qualified as C
import Kafka.MessageTestSupport qualified as Messages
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
        withTxFault 0 $ withReader source props $ \reader _ -> do
          records <- initialBatch reader
          (_, original) <- assignment reader
          T.beginTransaction producer >>= (@?= Nothing)
          T.commitOffsetMessageTransaction producer reader (records M.! C.PartitionId 0) limit >>= noTxError
          sendCount >>= (@?= 1)
          assertSent original
          owners 1 1
          T.commitTransaction producer limit >>= noTxError
          positions reader source >>= (@?= C.PartitionOffset 1 : replicate 3 C.PartitionOffsetInvalid),
      testCase "range" $ handoff env "range",
      testCase "cooperative-sticky" $ handoff env "cooperative-sticky",
      testCase "plain send race" $ race env Plain RealSend,
      testCase "wrapped send race" $ race env Wrapped RealSend,
      testCase "successful native send still requires abort after handoff" $ race env Wrapped SimulateSuccess,
      testCase "partition list sent during handoff requires abort" $ pairRace env,
      testCase "single read stays fenced after fresh batch" $ single env "single" (\c -> C.pollMessage c limit >>= either throwIO pure),
      testCase "attributed read stays fenced after fresh batch" $ single env "attributed" (\c -> C.pollMessageAttributed c limit >>= either (throwIO . C.cmeError) pure),
      testCase "retry stable" $ retryStable env,
      testCase "retry across handoff and mixed APIs" $ mixed env,
      testCase "missing capture" $ missing env,
      testCase "manual poll rejected before consumption" $ manual env,
      testCase "metadata control detects a retained owner" $ withTxFault 0 $ do
        bracket_ (metadataControl 0) (metadataControl 1) $ mapM txStat [16, 17] >>= (@?= [1, 0])
        owners 0 1,
      testCase "dynamic grüppe" $ unicode env False,
      testCase "static grüppe" $ unicode env True,
      testCase "mixed errors and decoder exceptions" $ exceptions env,
      testCase "replay after recreating a plain reader" $ replay env Plain "range",
      testCase "replay after rewinding a wrapped reader" $ replay env Wrapped "cooperative-sticky"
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
    props = subscriberProps env label strategy

subscriberProps :: TestEnv -> Text.Text -> Text.Text -> C.ConsumerProperties
subscriberProps env label strategy =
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
      (retained, moved, _) <- awaitJoin old (reader, events) (second, other)
      let pair = [C.TopicPartition source p (C.PartitionOffset 1) | p <- take 1 retained <> take 1 moved]
      length pair @?= 2
      rejected (T.commitPartitionsOffsetsTransaction producer reader pair limit)
      forM_ (retained <> moved) $ \p ->
        rejected (T.commitOffsetMessageTransaction producer reader (records M.! p) limit)
      T.abortTransaction producer limit >>= (@?= Nothing)
      positions reader source >>= (@?= replicate 4 C.PartitionOffsetInvalid)

assertSent :: Membership -> IO ()
assertSent expected = do
  actual <- sentMembership
  assertBool ("sent membership differs from read membership, generations " <> show (fst actual, fst expected)) (actual == expected)

owners :: Int64 -> Int64 -> IO ()
owners originals copies = do
  mapM txStat [6, 7, 16, 17, 18] >>= (@?= [originals, originals, copies, copies, 0])
  errors <- txStat 0
  mapM txStat [1, 8] >>= (@?= [errors, 0])

flags :: T.TxError -> (Bool, Bool, Bool)
flags e = (T.kafkaErrorIsFatal e, T.kafkaErrorIsRetriable e, T.kafkaErrorTxnRequiresAbort e)

localFence :: Maybe T.TxError -> IO ()
localFence (Just e) | C.KafkaBadSpecification reason <- T.getKafkaError e = do
  flags e @?= (False, False, True)
  assertBool "missing recovery guidance" (all (`Text.isInfixOf` Text.toLower reason) ["abort", "rewind", "recreate"])
localFence result = assertFailure ("expected local rejection, got " <> show (T.getKafkaError <$> result))

rejected :: IO (Maybe T.TxError) -> IO ()
rejected action = withLists 0 $ do
  before <- sendCount
  action >>= localFence
  sendCount >>= (@?= before)
  checkLists 0

data Path = Plain | Wrapped deriving stock (Eq, Show)

data Item = Bare Record | Bound T.TransactionRecord

record :: Item -> Record
record (Bare r) = r
record (Bound r) = T.transactionRecord r

poll :: Path -> C.KafkaConsumer -> IO [Item]
poll path reader = case path of
  Plain -> map Bare <$> (C.pollMessageBatch reader limit (C.BatchSize 200) >>= traverse (either throwIO pure))
  Wrapped -> map Bound <$> (T.pollTransactionBatch reader limit (C.BatchSize 200) >>= traverse (either throwIO pure))

stage :: P.KafkaProducer -> C.KafkaConsumer -> Item -> IO (Maybe T.TxError)
stage p c (Bare r) = T.commitOffsetMessageTransaction p c r limit
stage p c (Bound r) = T.commitTransactionRecordOffset p c r limit

one :: Path -> C.KafkaConsumer -> IO Item
one path reader =
  poll path reader >>= \case
    [] -> assertFailure "missing batch"
    item : _ -> pure item

single :: TestEnv -> String -> (C.KafkaConsumer -> IO Record) -> IO ()
single env name readOne = fixture env name "range" $ \source _ props producer ->
  withTxFault 0 $ withReader source props $ \reader events -> do
    item <- Bare <$> readOne reader
    (_, (old, _)) <- assignment reader
    T.beginTransaction producer >>= (@?= Nothing)
    stage producer reader item >>= noTxError
    T.abortTransaction producer limit >>= (@?= Nothing)
    withReader source props $ \second other -> do
      _ <- awaitJoin old (reader, events) (second, other)
      C.rewindConsumer reader limit >>= (@?= Nothing)
      fresh <- one Plain reader
      T.beginTransaction producer >>= (@?= Nothing)
      rejected (stage producer reader item)
      rejected (stage producer reader fresh)
      T.abortTransaction producer limit >>= (@?= Nothing)

data SendMode = RealSend | SimulateSuccess deriving stock (Eq, Show)

race :: TestEnv -> Path -> SendMode -> IO ()
race env path mode = raceWith env (show path) mode $ \_ producer reader -> do
  item <- one path reader
  pure (stage producer reader item)

pairRace :: TestEnv -> IO ()
pairRace env = raceWith env "pair" SimulateSuccess $ \source producer reader -> do
  _ <- initialBatch reader
  let pair = [C.TopicPartition source p (C.PartitionOffset 1) | p <- [C.PartitionId 0, C.PartitionId 3]]
  pure (T.commitPartitionsOffsetsTransaction producer reader pair limit <* checkSentPair pair)

raceWith :: TestEnv -> String -> SendMode -> (C.TopicName -> P.KafkaProducer -> C.KafkaConsumer -> IO (IO (Maybe T.TxError))) -> IO ()
raceWith env label mode prepare = fixture env ("race-" <> label <> show mode) "range" $ \source output props producer ->
  withTxFault 0 $ withReader source props $ \reader events -> do
    send <- prepare source producer reader
    (_, original) <- assignment reader
    T.beginTransaction producer >>= (@?= Nothing)
    produceTo producer output 0 "pending"
    withLists 9 $ do
      done <- newEmptyMVar
      _ <- forkFinally send (putMVar done)
      let finish = timeout 15000000 (readMVar done) >>= maybe (assertFailure "sender timed out") (either throwIO pure)
      flip finally (releaseLists >> void finish) $ do
        awaitList
        sendCount >>= (@?= 0)
        withReader source props $ \second other -> do
          _ <- awaitJoin (fst original) (reader, events) (second, other)
          -- Exercise the post-send fence even if this broker rejects
          -- the stale membership in both real races.
          result <- case mode of
            RealSend -> releaseLists >> finish
            SimulateSuccess -> bracket_ (setTxMode 201) (setTxMode 0) (releaseLists >> finish)
          sendCount >>= (@?= 1)
          assertSent original
          case result of
            Just e | mode == RealSend, C.KafkaResponseError _ <- T.getKafkaError e -> assertBool "native rejection must require abort" (T.kafkaErrorTxnRequiresAbort e)
            _ -> localFence result
          T.abortTransaction producer limit >>= (@?= Nothing)
          positions reader source >>= (@?= replicate 4 C.PartitionOffsetInvalid)

retriable :: Membership -> IO (Maybe T.TxError) -> IO ()
retriable expected action = do
  requireNativeFlagDiagnostics
  bracket_ (setTxMode 102) (setTxMode 0) action >>= \case
    Just e -> do
      T.getKafkaError e @?= C.KafkaResponseError C.RdKafkaRespErrState
      flags e @?= (False, True, False)
    Nothing -> assertFailure "expected retriable error"
  assertSent expected
  txStat 12 >>= (@?= 1)

retryStable :: TestEnv -> IO ()
retryStable env = fixture env "retry" "range" $ \source _ props producer ->
  withTxFault 0 $ withReader source props $ \reader _ -> do
    item <- one Wrapped reader
    (_, original) <- assignment reader
    let send = stage producer reader item
    T.beginTransaction producer >>= (@?= Nothing)
    withLists 0 $ do
      retriable original send
      send >>= noTxError
      assertSent original
      txStat 12 >>= (@?= 1)
      checkLists 2
      owners 1 2
    T.commitTransaction producer limit >>= noTxError

mixed :: TestEnv -> IO ()
mixed env = fixture env "mixed" "cooperative-sticky" $ \source _ props producer ->
  withTxFault 0 $ withReader source props $ \reader events -> do
    item <- one Wrapped reader
    (_, original) <- assignment reader
    T.beginTransaction producer >>= (@?= Nothing)
    retriable original (stage producer reader item)
    withReader source props $ \second other -> do
      _ <- awaitJoin (fst original) (reader, events) (second, other)
      rejected (stage producer reader item)
      T.abortTransaction producer limit >>= (@?= Nothing)
      C.rewindConsumer reader limit >>= (@?= Nothing)
      fresh <- one Wrapped reader
      T.beginTransaction producer >>= (@?= Nothing)
      rejected (stage producer second fresh)
      rejected (stage producer reader item)
      rejected (stage producer reader (Bare (record item)))
      rejected (stage producer reader (Bare (record fresh)))
      T.abortTransaction producer limit >>= (@?= Nothing)
      T.beginTransaction producer >>= (@?= Nothing)
      stage producer reader fresh >>= noTxError
      T.commitTransaction producer limit >>= noTxError

missing :: TestEnv -> IO ()
missing env = fixture env "missing" "range" $ \source _ props producer ->
  withTxFault 400 $ withReader source props $ \reader _ -> do
    item <- one Wrapped reader
    setTxMode 0
    C.rewindConsumer reader limit >>= (@?= Nothing)
    plain <- one Plain reader
    T.beginTransaction producer >>= (@?= Nothing)
    rejected (stage producer reader item)
    rejected (stage producer reader plain)
    T.abortTransaction producer limit >>= (@?= Nothing)
    txStat 11 >>= (@?= 1)
    owners 0 0

manual :: TestEnv -> IO ()
manual env = fixture env "manual" "range" $ \source _ props _ ->
  bracket (C.newAssignedConsumer props >>= either throwIO pure) releaseConsumer $ \reader -> do
    C.assign reader [C.TopicPartition source (C.PartitionId 0) C.PartitionOffsetBeginning] >>= (@?= Nothing)
    T.pollTransactionBatch reader limit (C.BatchSize 1) >>= \case
      [Left (C.KafkaBadSpecification _)] -> pure ()
      _ -> assertFailure "manual reader accepted"
    C.pollMessage reader limit >>= either throwIO ((@?= C.Offset 0) . C.crOffset)

unicode :: TestEnv -> Bool -> IO ()
unicode env static = fixture env ("unicode-" <> show static) "range" $ \source _ props producer -> do
  let extra =
        C.groupId (makeGroupId env (if static then "static-grüppe" else "dynamic-grüppe"))
          <> if static then C.extraProp "group.instance.id" "instance" else mempty
  withTxFault 0 $ withReader source (props <> extra) $ \reader _ -> do
    item <- one Wrapped reader
    (_, original) <- assignment reader
    T.beginTransaction producer >>= (@?= Nothing)
    stage producer reader item >>= noTxError
    assertSent original
    txStat 19 >>= (@?= if static then 2 else 1)
    owners 1 1
    T.commitTransaction producer limit >>= noTxError
    positions reader source >>= (@?= [if p == C.crPartition (record item) then C.PartitionOffset 1 else C.PartitionOffsetInvalid | p <- partitions])

exceptions :: TestEnv -> IO ()
exceptions env = fixture env "exceptions" "range" $ \source _ props producer ->
  withTxFault 0 $ bracket (mkConsumerFor source props) releaseConsumer $ \reader -> do
    Messages.withMessageFault 1 $ do
      failure <- try @SomeException (T.pollTransactionBatch reader limit (C.BatchSize 3))
      assertBool "expected copy exception" (isLeft failure)
      Messages.balanced 3
    owners 1 0
    C.rewindConsumer reader limit >>= (@?= Nothing)
    item <- Messages.withMessageFault 6 $ do
      result <- T.pollTransactionBatch reader limit (C.BatchSize 3)
      Messages.balanced 3
      case result of
        [Right r, Left (C.KafkaResponseError C.RdKafkaRespErrBadMsg), Right _] -> pure r
        _ -> assertFailure "expected mixed batch"
    withLists 0 $ do
      setTxMode 200
      failure <- try @SomeException (T.commitOffsetMessageTransaction producer reader (T.transactionRecord item) limit)
      assertBool "expected decoder exception" (isLeft failure)
      txStat 0 >>= (@?= 1)
      checkLists 1
      owners 1 1

-- Flush once per batch, checking each delivery before staging its offset.
deliver :: P.KafkaProducer -> C.TopicName -> Int -> [BS.ByteString] -> IO ()
deliver producer topic partition values = do
  reports <- forM values $ \value -> do
    ready <- newEmptyMVar
    let message = P.ProducerRecord topic (P.SpecifiedPartition partition) Nothing (Just value) mempty
    P.produceMessage' producer message (putMVar ready) >>= (@?= Right ())
    pure (message, ready)
  P.flushProducerTimeout producer limit >>= (@?= Nothing)
  forM_ reports $ \(expected, ready) ->
    timeout 1000000 (readMVar ready) >>= \case
      Just (P.DeliverySuccess actual _) -> actual @?= expected
      other -> assertFailure ("missing or failed delivery " <> show other)

labelAt :: C.PartitionId -> Int64 -> BS.ByteString
labelAt (C.PartitionId p) n = B8.pack (show p <> "/" <> show n)

-- Preserve poll order within each partition. Checking the entire sequence
-- also checks the first record after recovery, including unset positions.
readSource :: Path -> C.KafkaConsumer -> [(C.PartitionId, Int64)] -> IO [[Item]]
readSource path reader starts = do
  let expected = sum [500 - n | (_, n) <- starts]
      collect 0 acc = pure acc
      collect remaining acc = do
        items <- poll path reader
        let count = fromIntegral (length items)
        assertBool ("unexpected batch with " <> show remaining <> " remaining") (count > 0 && count <= remaining)
        let append m item = M.insertWith (++) (C.crPartition (record item)) [item] m
        collect (remaining - count) (foldl' append acc items)
  groups <- timeout 30000000 (collect expected M.empty) >>= maybe (assertFailure "source read timed out") pure
  forM starts $ \(p, start) -> do
    let items = reverse (M.findWithDefault [] p groups)
    [(C.crOffset r, C.crValue r) | r <- map record items]
      @?= [(C.Offset n, Just (labelAt p n)) | n <- [start .. 499]]
    pure items

-- Control records can occupy offsets. Count all visible labels to EOF
-- and require a trailing idle poll with the writers stopped.
checkOutput :: TestEnv -> C.TopicName -> [BS.ByteString] -> IO ()
checkOutput env = checkOutputWith (subscriberProps env "output-check" "range")

checkOutputWith :: C.ConsumerProperties -> C.TopicName -> [BS.ByteString] -> IO ()
checkOutputWith properties topic expected = bracket acquire releaseConsumer $ \reader -> do
  let p = C.PartitionId 0
      readNext = C.pollMessageAttributed reader (C.Timeout 200)
      collect counts =
        readNext >>= \case
          Right r -> collect (M.insertWith (+) (C.crValue r) (1 :: Int) counts)
          Left (C.ConsumerMessageError (C.KafkaResponseError C.RdKafkaRespErrPartitionEof) (Just t) (Just q) _) -> do
            (t, q) @?= (topic, p)
            pure counts
          Left err | C.cmeError err == C.KafkaResponseError C.RdKafkaRespErrTimedOut -> collect counts
          Left err -> assertFailure (show err)
  C.assign reader [C.TopicPartition topic p C.PartitionOffsetBeginning] >>= (@?= Nothing)
  actual <- timeout 20000000 (collect M.empty) >>= maybe (assertFailure "missing output EOF") pure
  readNext >>= (@?= Left (C.ConsumerMessageError (C.KafkaResponseError C.RdKafkaRespErrTimedOut) Nothing Nothing Nothing))
  actual @?= M.fromList [(Just value, 1) | value <- expected]
  where
    props = properties <> C.extraProp "enable.partition.eof" "true"
    acquire = C.newAssignedConsumer props >>= either throwIO pure

type Worker = (C.KafkaConsumer, Events)

-- A seek is only meaningful for the assignment used to look up progress.
-- Retry both seeks if either worker observed another change during recovery.
rewindPair :: Int64 -> Worker -> Worker -> IO ([C.PartitionId], [C.PartitionId])
rewindPair old a@(first, events) b@(second, other) =
  timeout 45000000 go >>= maybe (assertFailure "assignment changed throughout recovery") pure
  where
    snapshot = (,,,) <$> assignment first <*> assignment second <*> readIORef events <*> readIORef other
    go = do
      (left, right, identity) <- awaitJoin old a b
      before@((ls, member), (rs, peer), _, _) <- snapshot
      if (left, right, identity) /= (ls, rs, member) || fst member /= fst peer
        then go
        else do
          results <- traverse (\reader -> C.rewindConsumer reader limit) [first, second]
          after <- snapshot
          if before /= after then go else (results @?= [Nothing, Nothing]) >> pure (left, right)

replay :: TestEnv -> Path -> Text.Text -> IO ()
replay env path strategy =
  withTopic env ("source-" <> name) 4 $ \source ordinary ->
    withTopic env ("output-" <> name) 1 $ \output _ ->
      withTxProducer env (show path <> "-first") True (teBrokers env) $ \writer ->
        withTxProducer env (show path <> "-second") True (teBrokers env) $ \peer -> do
          forM_ partitions $ \p -> deliver ordinary source (C.unPartitionId p) (labels p)
          forM_ [writer, peer] $ \producer -> T.initTransactions producer limit >>= (@?= Nothing)
          let begin producer items = do
                length items @?= 50
                T.beginTransaction producer >>= (@?= Nothing)
                values <- traverse (maybe (assertFailure "missing label") pure . C.crValue . record) items
                deliver producer output 0 values
                pure (last items)
              commit producer reader items = do
                final <- begin producer items
                withLists 0 $ do
                  stage producer reader final >>= noTxError
                  checkLists 1
                T.commitTransaction producer limit >>= noTxError
              resume producer reader owned = do
                let starts = [(p, if p == C.PartitionId 0 then 100 else 0) | p <- owned]
                    process [] = pure ()
                    process items = commit producer reader (take 50 items) >> process (drop 50 items)
                readSource path reader starts >>= mapM_ process
          withTxFault 0 $ withReader source props $ \first events -> do
            records : _ <- readSource path first [(p, 0) | p <- partitions]
            (_, (old, _)) <- assignment first
            commit writer first (take 50 records)
            commit writer first (take 50 (drop 50 records))
            saved <- positions first source
            saved @?= C.PartitionOffset 100 : replicate 3 C.PartitionOffsetInvalid
            stale <- begin writer (take 50 (drop 100 records))
            withReader source props $ \second other -> do
              let a = (first, events)
                  b = (second, other)
              (_, _, (joined, _)) <- awaitJoin old a b
              rejected (stage writer first stale)
              T.abortTransaction writer limit >>= (@?= Nothing)
              positions first source >>= (@?= saved)
              checkOutput env output (take 100 (labels (C.PartitionId 0)))
              case path of
                Wrapped -> do
                  (left, right) <- rewindPair old a b
                  resume writer first left
                  resume peer second right
                Plain -> do
                  C.closeConsumer first >>= (@?= Nothing)
                  let awaitSole =
                        assignment second >>= \case
                          (owned, (generation, _)) | owned == partitions && generation > joined -> pure generation
                          _ -> threadDelay 20000 >> awaitSole
                  sole <- timeout 30000000 awaitSole >>= maybe (assertFailure "peer did not take over") pure
                  withReader source props $ \replacement changed -> do
                    (right, left, _) <- awaitJoin sole b (replacement, changed)
                    resume writer replacement left
                    resume peer second right
              positions second source >>= (@?= replicate 4 (C.PartitionOffset 500))
              checkOutput env output (concatMap labels partitions)
              sendCount >>= (@?= 40)
              captures <- txStat 6
              owners captures 40
  where
    name = "replay-" <> strategy
    props = subscriberProps env name strategy
    labels p = map (labelAt p) [0 .. 499]
