module Kafka.MessageTestSupport (ScheduleStat (..), withScheduleTracking, withIdleConsumer, scheduleStat, PollStat (..), queuedRecords, beginPollProbe, observePoll, openGate, pollStat, awaitStat, withMessageFault, messageStat, awaitMessageBoundary, releaseMessageBoundary, balanced, withFatalConsumer, FatalProbe (..), checkFatalProbe, injectFatal) where

import Control.Concurrent (runInBoundThread, threadDelay)
import Control.Exception (bracket, bracket_, onException)
import Foreign.C.String (CString, withCString)
import Foreign.C.Types (CInt (..))
import Foreign.Marshal.Alloc (alloca)
import Foreign.Ptr (Ptr)
import Foreign.Storable (peek)
import Kafka.Consumer (KafkaConsumer)
import System.Timeout (timeout)
import Test.Tasty.HUnit (assertBool, assertEqual, assertFailure, (@?=))

foreign import ccall unsafe "rdkafka_hs_test_messages_begin" begin :: CInt -> IO ()

foreign import ccall safe "rdkafka_hs_test_messages_end" end :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_messages_release" releaseMessageBoundary :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_messages_stat" stat :: CInt -> IO CInt

withMessageFault :: Int -> IO a -> IO a
withMessageFault mode = bracket_ (begin (fromIntegral mode)) end

messageStat :: Int -> IO Int
messageStat index = fromIntegral <$> stat (fromIntegral index)

awaitMessageBoundary :: IO ()
awaitMessageBoundary = timeout 5000000 loop >>= maybe (assertFailure "message ownership boundary not reached") pure
  where
    loop = messageStat 4 >>= \value -> if value > 0 then pure () else threadDelay 1000 >> loop

balanced :: Int -> IO ()
balanced count = do
  messageStat 1 >>= (@?= count)
  messageStat 2 >>= (@?= count)
  messageStat 5 >>= (@?= 0)

foreign import ccall unsafe "rdkafka_hs_test_fatal_capture" captureConsumer :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_fatal_observe" observe :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_fatal_counts" counts :: Ptr CInt -> Ptr CInt -> Ptr CInt -> IO ()

foreign import ccall safe "rdkafka_hs_test_inject_fatal" inject :: CString -> IO CInt

-- The integration suite runs serially. Borrow the next consumer only while
-- its bracket keeps it alive, including during the safe injection call.
withFatalConsumer :: IO KafkaConsumer -> (KafkaConsumer -> IO ()) -> (KafkaConsumer -> IO a) -> IO a
withFatalConsumer acquire release =
  bracket
    (captureConsumer 1 >> (acquire `onException` captureConsumer 0))
    (\consumer -> captureConsumer 0 >> release consumer)

data FatalProbe = NoQuery | CodeOnly | WithText

checkFatalProbe :: String -> FatalProbe -> IO a -> IO a
checkFatalProbe label expected action =
  bracket_ (observe 1) (observe 0) $ do
    result <- action
    alloca $ \code -> alloca $ \text -> alloca $ \invalid -> do
      counts code text invalid
      c <- peek code
      t <- peek text
      i <- peek invalid
      assertEqual (label <> " invalid argument pairs") 0 i
      case expected of
        NoQuery -> assertEqual label (0, 0) (c, t)
        CodeOnly -> do
          assertEqual (label <> " text requests") 0 t
          assertBool (label <> " missing code query") (c > 0)
        WithText -> do
          assertEqual (label <> " code-only requests") 0 c
          assertBool (label <> " missing text query") (t > 0)
    pure result

injectFatal :: String -> IO ()
injectFatal reason = withCString reason inject >>= assertEqual "fatal injection" 0

-- Must match enum poll_stat in message_ownership.c.
data PollStat = FatalCalls | ClientReads | QueueReads | BatchReads | Exits | Active | Outstanding | QueueRelease | ClientRelease | Overlap | BadWait | LastWait
  deriving stock (Enum, Show, Bounded)

foreign import ccall unsafe "rdkafka_hs_test_poll_begin" beginPollProbe :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_poll_worker" register :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_poll_open" openGate :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_poll_stat" pollCounter :: CInt -> IO CInt

-- Positive slots wait for their gate, -1 observes only, -2 injects EINTR.
observePoll :: CInt -> IO a -> IO a
observePoll slot action = runInBoundThread $ bracket_ (register slot) (register 0) action

pollStat :: PollStat -> IO Int
pollStat key = fromIntegral <$> pollCounter (fromIntegral (fromEnum key))

awaitStat :: PollStat -> Int -> IO ()
awaitStat key target = do
  let loop = pollStat key >>= \n -> if n >= target then pure () else threadDelay 1000 >> loop
  timeout 3000000 loop >>= maybe (assertFailure ("did not reach " <> show (key, target))) pure

-- Borrow only on the live, assigned client, before any destroyer starts.
foreign import ccall safe "rdkafka_hs_test_poll_queued" queuedRecords :: IO CInt

-- Must match enum schedule_stat in message_ownership.c. Background entries
-- exclude bound workers, while callback totals include the pre-batch poll.
data ScheduleStat = Background | CallbackIn | CallbackOut | BatchIn | BatchOut | NonzeroCallback | Conflicts
  deriving stock (Enum, Show)

foreign import ccall unsafe "rdkafka_hs_test_schedule" trackSchedule :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_schedule_stat" scheduleCounter :: CInt -> IO CInt

-- Scope 1 observes every application poll in a single-consumer child.
withScheduleTracking :: IO a -> IO a
withScheduleTracking = bracket_ (trackSchedule 1) (trackSchedule 0)

-- Scope 2 borrows only the next consumer, ending before its cleanup.
withIdleConsumer :: IO KafkaConsumer -> (KafkaConsumer -> IO ()) -> (KafkaConsumer -> IO a) -> IO a
withIdleConsumer acquire release =
  bracket
    (trackSchedule 2 >> (acquire `onException` trackSchedule 0))
    (\consumer -> trackSchedule 0 >> release consumer)

scheduleStat :: ScheduleStat -> IO Int
scheduleStat key = fromIntegral <$> scheduleCounter (fromIntegral (fromEnum key))
