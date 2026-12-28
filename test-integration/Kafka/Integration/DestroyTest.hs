-- | 'destroyConsumer' tears the client down synchronously (improvement
-- request IR-2, AC-3), in both callback poll modes, and the close/destroy
-- transitions are idempotent.
module Kafka.Integration.DestroyTest
  ( tests,
    runPollProbe,
  )
where

import Control.Concurrent (ThreadId, forkFinally, forkIO, forkOS, killThread, threadDelay)
import Control.Concurrent.MVar (MVar, isEmptyMVar, modifyMVar_, newEmptyMVar, newMVar, putMVar, readMVar, tryPutMVar)
import Control.Exception (AsyncException (ThreadKilled), ErrorCall, SomeException, bracket, finally, fromException, mask, throwIO, try)
import Control.Monad (forM_, forever, replicateM, replicateM_, unless, void, when)
import Data.Bifunctor (first)
import Data.ByteString qualified as BS
import Data.IORef (atomicModifyIORef', newIORef)
import Data.Maybe (isJust)
import Data.Text qualified as Text
import GHC.Clock (getMonotonicTime)
import GHC.Conc (BlockReason (BlockedOnException), ThreadStatus (..), threadStatus)
import Kafka.CallbackTestSupport (runChildProbe)
import Kafka.Consumer
import Kafka.MessageTestSupport
import Kafka.TestEnv
import Kafka.Transaction qualified as T
import Network.Socket qualified as N
import Network.Socket.ByteString qualified as NB
import System.Environment (lookupEnv)
import System.Exit (die)
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (Assertion, assertBool, assertFailure, testCase, testCaseInfo, (@?=))

tests :: TestEnv -> TestTree
tests env =
  testGroup
    "destroy"
    [ testGroup label (modeCases env label mode)
    | (label, mode) <- [("async", CallbackPollModeAsync), ("sync", CallbackPollModeSync)]
    ]

modeCases :: TestEnv -> String -> CallbackPollMode -> [TestTree]
modeCases env label mode =
  pollCases label (mode == CallbackPollModeSync)
    <> [ testCase "native interruption and attributed timeout are terminal" (probe label "errors"),
         testCaseInfo "closes broker connections within one second" $
           withSilentBroker $ \broker -> do
             consumer <- silentConsumer env mode (label <> "-sockets") broker
             connections <- awaitConnections broker
             start <- getMonotonicTime
             destroyConsumer consumer
             returned <- getMonotonicTime
             allClosedBy broker connections (start + 1)
             closed <- getMonotonicTime
             pure $
               "destroyConsumer returned after "
                 <> showMillis (returned - start)
                 <> "; all "
                 <> show (length connections)
                 <> " connection(s) closed after "
                 <> showMillis (closed - start),
         testCase "is safe to repeat" $
           withSilentBroker $ \broker -> do
             consumer <- silentConsumer env mode (label <> "-repeat") broker
             connections <- awaitConnections broker
             start <- getMonotonicTime
             destroyConsumer consumer
             destroyConsumer consumer
             allClosedBy broker connections (start + 1)
             closeConsumer consumer >>= (@?= Nothing),
         testCase "concurrent destroys both return after cleanup" $
           withSilentBroker $ \broker -> do
             consumer <- silentConsumer env mode (label <> "-concurrent") broker
             connections <- awaitConnections broker
             start <- getMonotonicTime
             done <- replicateM 2 newEmptyMVar
             forM_ done $ \var -> forkIO (try (destroyConsumer consumer) >>= putMVar var)
             forM_ done $ \var -> do
               result <- timeout 2000000 (readMVar var)
               case result of
                 Just (Right ()) -> do
                   -- Neither caller returns before the sockets are gone.
                   closed <- countClosed broker connections
                   closed @?= length connections
                 Just (Left err) -> assertFailure ("destroyConsumer threw " <> show (err :: SomeException))
                 Nothing -> assertFailure "destroyConsumer did not return within 2 seconds"
             allClosedBy broker connections (start + 1),
         testCase "completes after an interrupted destroy" $
           withSilentBroker $ \broker -> do
             consumer <- silentConsumer env mode (label <> "-interrupted") broker
             connections <- awaitConnections broker
             interrupted <- forkIO (destroyConsumer consumer)
             killThread interrupted
             start <- getMonotonicTime
             destroyConsumer consumer
             allClosedBy broker connections (start + 1),
         testCase "close then destroy, destroy then close" $ do
           let props suffix =
                 consumerProps env
                   <> groupId (makeGroupId env (Text.pack ("destroy-" <> label <> "-" <> suffix)))
                   <> noAutoCommit
                   <> callbackPollMode mode
           closing <- newAssignedConsumer (props "close-first") >>= either (assertFailure . show) pure
           closeConsumer closing >>= (@?= Nothing)
           closeConsumer closing >>= (@?= Nothing)
           destroyConsumer closing
           destroyConsumer closing

           destroying <- newAssignedConsumer (props "destroy-first") >>= either (assertFailure . show) pure
           destroyConsumer destroying
           closeConsumer destroying >>= (@?= Nothing)
       ]

-- | A consumer whose only bootstrap broker is the silent listener.
silentConsumer :: TestEnv -> CallbackPollMode -> String -> SilentBroker -> IO KafkaConsumer
silentConsumer env mode label broker =
  newAssignedConsumer
    ( brokersList [BrokerAddress ("127.0.0.1:" <> Text.pack (show (sbPort broker)))]
        <> groupId (makeGroupId env (Text.pack ("destroy-" <> label)))
        <> noAutoCommit
        <> callbackPollMode mode
    )
    >>= either (assertFailure . ("newAssignedConsumer: " <>) . show) pure

-- | A TCP listener on loopback that accepts connections and reads from them
-- but never writes, so a Kafka client connected to it waits forever.
data SilentBroker = SilentBroker
  { sbPort :: N.PortNumber,
    -- | One variable per accepted connection, filled when the peer closes it.
    sbConnections :: MVar [MVar ()]
  }

showMillis :: Double -> String
showMillis seconds = show (round (seconds * 1000) :: Int) <> " ms"

withSilentBroker :: (SilentBroker -> IO a) -> IO a
withSilentBroker body =
  bracket open close $ \(_, _, broker) -> body broker
  where
    open = do
      sock <- N.socket N.AF_INET N.Stream N.defaultProtocol
      N.setSocketOption sock N.ReuseAddr 1
      N.bind sock (N.SockAddrInet 0 (N.tupleToHostAddress (127, 0, 0, 1)))
      N.listen sock 16
      port <- N.socketPort sock
      connections <- newMVar []
      acceptor <- forkIO . forever $ do
        (conn, _) <- N.accept sock
        closed <- newEmptyMVar
        modifyMVar_ connections (pure . (closed :))
        void . forkIO $ readUntilClosed conn closed `finally` N.close conn
      pure (sock, acceptor, SilentBroker port connections)
    close (sock, acceptor, _) = killThread acceptor >> N.close sock
    readUntilClosed conn closed =
      (try (NB.recv conn 4096) :: IO (Either SomeException BS.ByteString)) >>= \case
        Right bytes | not (BS.null bytes) -> readUntilClosed conn closed
        _ -> void (tryPutMVar closed ())

-- | Wait (five seconds at most) until the client has connected, and return
-- the connections accepted so far.
awaitConnections :: SilentBroker -> IO [MVar ()]
awaitConnections broker = do
  deadline <- (+ 5) <$> getMonotonicTime
  let go = do
        connections <- readMVar (sbConnections broker)
        now <- getMonotonicTime
        if not (null connections)
          then pure connections
          else
            if now > deadline
              then assertFailure "the consumer did not connect within 5 seconds"
              else threadDelay 20000 >> go
  go

-- | Require every connection accepted so far to be closed by the deadline
-- (monotonic seconds).
allClosedBy :: SilentBroker -> [MVar ()] -> Double -> Assertion
allClosedBy broker earlier deadline = do
  connections <- readMVar (sbConnections broker)
  assertBool "connections accepted before destroy are tracked" (length connections >= length earlier)
  forM_ connections $ \closed -> do
    now <- getMonotonicTime
    let remaining = max 0 (deadline - now)
    result <- timeout (round (remaining * 1000000)) (readMVar closed)
    case result of
      Just () -> pure ()
      Nothing -> assertFailure "a broker connection was still open one second after destroyConsumer started"

-- | How many of the given connections the client has closed, allowing 200 ms
-- for the end-of-file to reach the listener.
countClosed :: SilentBroker -> [MVar ()] -> IO Int
countClosed _ connections =
  length . filter id
    <$> mapM (\closed -> maybe False (const True) <$> timeout 200000 (readMVar closed)) connections

probe :: String -> String -> IO ()
probe label scenario = runChildProbe "destroy" ["--destroy-poll-probe", label, scenario]

bounded :: String -> IO a -> IO a
bounded stage action = timeout 5000000 action >>= maybe (assertFailure ("timed out at " <> stage)) pure

spawn :: IO a -> IO (IO a)
spawn action = do
  done <- newEmptyMVar
  _ <- forkFinally action (putMVar done)
  pure (bounded "join" (readMVar done) >>= either throwIO pure)

runPollProbe :: String -> String -> IO ()
runPollProbe label scenario = do
  brokers <- lookupEnv "RDKAFKA_TEST_BROKER" >>= either die pure . resolveBrokers
  env <- newTestEnv brokers
  let sync = label == "sync"
      mode = if sync then CallbackPollModeSync else CallbackPollModeAsync
      readKind = if sync then ClientReads else QueueReads
      props = brokersList (teBrokers env) <> groupId (makeGroupId env "drain") <> noAutoCommit <> callbackPollMode mode <> extraProp "enable.partition.eof" "false"
  withTopic env "drain" 1 $ \topic producer -> do
    beginPollProbe (if scenario == "control" then 1 else 0)
    let transactional = "Transactional" `elem` words scenario
        acquire = if transactional then mkConsumerFor topic props else newAssignedConsumer props >>= either throwIO pure
    bracket acquire destroyConsumer $ \c -> flip finally (openGate 3 >> releaseMessageBoundary) $ do
      unless transactional $ assign c [TopicPartition topic (PartitionId 0) PartitionOffsetBeginning] >>= (@?= Nothing)
      case scenario of
        "control" -> do
          -- Run only against the old implementation. Hold its first release
          -- until the real read returns on a still-live client.
          finish <- spawn (observePoll 1 (pollMessage c (Timeout 10)))
          awaitStat readKind 1
          join <- spawn (destroyConsumer c)
          awaitStat Overlap 1
          openGate 1
          finish >>= (@?= Left (KafkaResponseError RdKafkaRespErrTimedOut))
          openGate 3
          join
        "errors" -> do
          observePoll (-2) (pollMessage c (Timeout 2000)) >>= (@?= Left (KafkaResponseError RdKafkaRespErrFail))
          pollStat readKind >>= (@?= 1)
          produceTo producer topic 0 "frame"
          withMessageFault 26 $ do
            observePoll (-1) (pollMessageAttributed c (Timeout 3000))
              >>= (@?= Left (ConsumerMessageError (KafkaResponseError RdKafkaRespErrTimedOut) (Just topic) (Just (PartitionId 0)) (Just (Offset 0))))
            balanced 1
          destroyConsumer c
        "overlap" -> overlap c
        "loop" -> pollLoop c readKind
        "syncBatch" -> do
          bounded "live sync batch" (observePoll (-1) (pollMessageBatch c (Timeout 30000) (BatchSize 3)))
            >>= (@?= [Left (KafkaBadSpecification "Calling pollMessageBatch while CallbackPollMode is set to CallbackPollModeSync.")])
          attempts >>= (@?= [1, 0, 0, 0])
        _ | [name, kind] <- words scenario -> do
          let api = read kind
              nativeRead = if api `elem` [Batch, Transactional] then BatchReads else readKind
              send = produceTo producer topic 0
          case name of
            "idle" -> idleRace c nativeRead api 1
            "four" -> idleRace c nativeRead api 4
            "wait" -> ordinary c nativeRead api topic send
            "indefinite" -> cancelIdle c nativeRead api
            _ -> do
              mapM_ send (if api `elem` [Batch, Transactional] then ["first", "second", "third"] else ["first"])
              heldResult c topic sync api name
        _ -> die "unknown destroy probe"
      destroyConsumer c
      counts <- mapM pollStat [ClientReads, QueueReads, BatchReads]
      pollStat Exits >>= (@?= sum counts)
      pollStat QueueRelease >>= (@?= if sync then 0 else 1)
      pollStat ClientRelease >>= (@?= 1)
      pollStat Active >>= (@?= 0)
      pollStat Outstanding >>= (@?= 0)
      pollStat Overlap >>= (@?= if scenario == "control" then 1 else 0)

data API = Plain | Attributed | Batch | Transactional deriving stock (Eq, Read, Show)

type Record = ConsumerRecord (Maybe BS.ByteString) (Maybe BS.ByteString)

type Answer = [Either ConsumerMessageError Record]

readPoll :: KafkaConsumer -> API -> Int -> IO Answer
readPoll c api ms = case api of
  Plain -> pure . first noOrigin <$> pollMessage c (Timeout ms)
  Attributed -> pure <$> pollMessageAttributed c (Timeout ms)
  Transactional -> map (either (Left . noOrigin) (Right . T.transactionRecord)) <$> T.pollTransactionBatch c (Timeout ms) (BatchSize 3)
  Batch -> map (first noOrigin) <$> pollMessageBatch c (Timeout ms) (BatchSize 3)

noOrigin :: KafkaError -> ConsumerMessageError
noOrigin err = ConsumerMessageError err Nothing Nothing Nothing

shutdown :: Answer
shutdown = [Left (noOrigin (KafkaResponseError RdKafkaRespErrState))]

emptyAnswer :: API -> Answer
emptyAnswer Batch = []
emptyAnswer Transactional = []
emptyAnswer _ = [Left (noOrigin (KafkaResponseError RdKafkaRespErrTimedOut))]

pollCases :: String -> Bool -> [TestTree]
pollCases label sync =
  [ testCase (show api <> " " <> name) (probe label (scenario <> " " <> show api))
  | api <- [Plain, Attributed] <> [Batch | not sync],
    (scenario, name) <-
      [ ("idle", "idle poll drains before release"),
        ("four", "idle poll drains before four destroyers return"),
        ("wait", "empty waits and delivery after a slice"),
        ("copy", "acquired records survive destroyer cancellation"),
        ("cancel", "cancellation at native return drains before release"),
        ("indefinite", "indefinite poll can be cancelled")
      ]
  ]
    <> [testCase "polling across shutdown rejects 10000 later calls per API" (probe label "loop")]
    <> if sync
      then [testCase "live sync batch rejects without a read" (probe label "syncBatch")]
      else
        [ testCase "idle transactional batch drains" (probe label "idle Transactional"),
          testCase "transactional copy drains before release" (probe label "copy Transactional"),
          testCase "both overlapping polls must drain" (probe label "overlap"),
          testCase "batch decoder exception drains all members" (probe label "decode Batch")
        ]

-- One counter gives a total order even when two clock samples coincide.
idleRace :: KafkaConsumer -> PollStat -> API -> Int -> IO ()
idleRace c readKind api callers = do
  sequenceRef <- newIORef (0 :: Int)
  let stamp = (,) <$> atomicModifyIORef' sequenceRef (\n -> (n + 1, n)) <*> getMonotonicTime
  started <- newEmptyMVar
  returned <- newEmptyMVar
  go <- newEmptyMVar
  joins <- replicateM callers $ spawn $ do
    readMVar go
    entry <- stamp
    destroyConsumer c
    exit <- stamp
    pure (entry, exit)
  finish <- spawn $ observePoll (-1) $ do
    stamp >>= putMVar started
    answer <- readPoll c api 30000
    stamp >>= putMVar returned
    pure answer
  (begin, start) <- bounded "poll start" (readMVar started)
  awaitStat readKind 1
  now <- getMonotonicTime
  threadDelay (max 0 (ceiling ((start + 0.5 - now) * 1e6)))
  isEmptyMVar returned >>= (@?= True)
  putMVar go ()
  finish >>= (@?= shutdown)
  (pollReturn, _) <- bounded "poll return" (readMVar returned)
  times <- sequence joins
  let firstEntry = minimum (map (fst . fst) times)
  assertBool (show times) (begin < firstEntry && firstEntry < pollReturn)
  forM_ times $ \((entry, before), (exit, after)) -> do
    assertBool (show (pollReturn, times)) (pollReturn < exit && entry < exit)
    assertBool ("destroy took " <> showMillis (after - before)) (after - before <= 1)
  pollStat FatalCalls >>= (@?= 1)
  pollStat BadWait >>= (@?= 0)

untilTrue :: String -> IO Bool -> IO ()
untilTrue stage check = bounded stage loop
  where
    loop = check >>= \ok -> unless ok (threadDelay 1000 >> loop)

-- Neither live answer needs the callback lock, even during a batch copy.
awaitClosed :: KafkaConsumer -> IO ()
awaitClosed c =
  untilTrue "closed admission" $
    pollMessageBatch c (Timeout 0) (BatchSize 0) >>= \case
      [Left (KafkaResponseError RdKafkaRespErrState)] -> pure True
      [] -> pure False
      [Left (KafkaBadSpecification _)] -> pure False
      other -> assertFailure (show other)

noRelease :: IO ()
noRelease = mapM pollStat [QueueRelease, ClientRelease] >>= (@?= [0, 0])

attempts :: IO [Int]
attempts = mapM pollStat [FatalCalls, ClientReads, QueueReads, BatchReads]

lateCalls :: KafkaConsumer -> Int -> IO ()
lateCalls c count = do
  before <- attempts
  observePoll (-1) $ replicateM_ count $ do
    forM_ [Plain, Attributed, Batch, Transactional] $ \api -> readPoll c api 0 >>= (@?= shutdown)
    forM_ [0, -1, maxBound] $ \size -> pollMessageBatch c (Timeout 0) (BatchSize size) >>= (@?= [Left (KafkaResponseError RdKafkaRespErrState)])
  attempts >>= (@?= before)

pollLoop :: KafkaConsumer -> PollStat -> IO ()
pollLoop c readKind = do
  destroyed <- newEmptyMVar
  let loop =
        readPoll c Plain 10 >>= \answer ->
          if answer == shutdown then pure () else (answer @?= emptyAnswer Plain) >> loop
  finish <- spawn $ do
    observePoll (-1) loop
    readMVar destroyed
    lateCalls c 10000
  awaitStat readKind 1
  destroyConsumer c
  putMVar destroyed ()
  finish

overlap :: KafkaConsumer -> IO ()
overlap c = do
  one <- spawn (observePoll 1 (readPoll c Plain (-1)))
  awaitStat Active 1
  two <- spawn (observePoll 2 (readPoll c Attributed (-1)))
  awaitStat Active 2
  join <- spawn (destroyConsumer c)
  awaitClosed c
  openGate 1
  one >>= (@?= shutdown)
  pollStat Active >>= (@?= 1)
  noRelease
  openGate 2
  two >>= (@?= shutdown)
  join

-- Use a bound worker so throwTo targets the exact thread executing the FFI.
worker :: IO a -> IO (ThreadId, IO (Either SomeException a))
worker action = mask $ \restore -> do
  done <- newEmptyMVar
  tid <- forkOS (try (restore action) >>= putMVar done)
  pure (tid, bounded "bound worker" (readMVar done))

killed :: Either SomeException a -> IO ()
killed (Left err) = fromException err @?= Just ThreadKilled
killed (Right _) = assertFailure "expected ThreadKilled"

cancelIdle :: KafkaConsumer -> PollStat -> API -> IO ()
cancelIdle c readKind api = do
  (tid, finish) <- worker (observePoll (-1) (readPoll c api (-1)))
  -- Observe two completed empty slices before cancelling the next read.
  awaitStat readKind 3
  bounded "cancel indefinite poll" (killThread tid)
  finish >>= killed
  destroyConsumer c

heldResult :: KafkaConsumer -> TopicName -> Bool -> API -> String -> IO ()
heldResult c topic sync api scenario = withMessageFault fault $ do
  (tid, finish) <- worker (observePoll (-1) (readPoll c api 5000))
  flip finally (releaseMessageBoundary >> void finish) $ do
    awaitMessageBoundary
    pollStat Outstanding >>= (@?= count)
    (destroyer, joined) <- worker (destroyConsumer c)
    awaitClosed c
    noRelease
    lateCalls c 1
    case scenario of
      "copy" -> do
        killThread destroyer
        joined >>= killed
        lateCalls c 1
        (retry, complete) <- worker (destroyConsumer c)
        untilTrue "retry waiting for drain" $
          threadStatus retry >>= \case
            ThreadBlocked _ -> pure True
            _ -> pure False
        noRelease
        releaseMessageBoundary
        finish >>= either throwIO (checkRecords topic (take count ["first", "second", "third"]))
        complete >>= either throwIO pure
      "cancel" -> do
        sent <- newEmptyMVar
        sender <- forkFinally (killThread tid) (putMVar sent)
        untilTrue "pending cancellation" ((== ThreadBlocked BlockedOnException) <$> threadStatus sender)
        releaseMessageBoundary
        finish >>= killed
        bounded "sender" (readMVar sent) >>= either throwIO pure
        joined >>= either throwIO pure
      _ -> do
        releaseMessageBoundary
        finish >>= \case
          Left err -> assertBool (show err) (isJust (fromException err :: Maybe ErrorCall))
          Right result -> assertFailure (show result)
        joined >>= either throwIO pure
    balanced count
    messageStat 6 >>= (@?= count)
    lateCalls c 1
  where
    count = if api `elem` [Batch, Transactional] then 3 else 1
    fault
      | scenario == "decode" = 1
      | api `elem` [Batch, Transactional] = if scenario == "cancel" then 2 else 3
      | otherwise = (if sync then 13 else 10) + if scenario == "cancel" then 0 else 1

checkRecords :: TopicName -> [BS.ByteString] -> Answer -> IO ()
checkRecords topic values records =
  map (fmap (\r -> (crTopic r, crPartition r, crOffset r, crKey r, crValue r, crHeaders r))) records
    @?= [Right (topic, PartitionId 0, Offset offset, Nothing, Just value, mempty) | (offset, value) <- zip [0 ..] values]

ordinary :: KafkaConsumer -> PollStat -> API -> TopicName -> (BS.ByteString -> IO ()) -> IO ()
ordinary c readKind api topic send = do
  forM_ [0, 10, 250] $ \ms -> do
    before <- pollStat readKind
    start <- getMonotonicTime
    observePoll (-1) (readPoll c api ms) >>= (@?= emptyAnswer api)
    elapsed <- subtract start <$> getMonotonicTime
    assertBool (show (ms, elapsed)) (elapsed * 1000 >= fromIntegral ms && elapsed < 3)
    readsMade <- subtract before <$> pollStat readKind
    if ms == 250
      then assertBool (show readsMade) (readsMade > 1)
      else do
        readsMade @?= 1
        pollStat LastWait >>= (@?= ms)
  exits <- pollStat Exits
  finish <- spawn (observePoll (-1) (readPoll c api maxBound))
  awaitStat Exits (exits + if api `elem` [Batch, Transactional] then 2 else 1)
  send "first"
  finish >>= checkRecords topic ["first"]
  pollStat BadWait >>= (@?= 0)
  when (api `elem` [Batch, Transactional]) $ do
    mapM_ send ["a", "b", "c"]
    untilTrue "full batch ready" ((>= 3) <$> queuedRecords)
    records <- observePoll (-1) (readPoll c Batch 0)
    map (fmap (\r -> (crOffset r, crValue r))) records @?= [Right (Offset offset, Just value) | (offset, value) <- zip [1 ..] ["a", "b", "c"]]
