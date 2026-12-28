module Kafka.ConsumerStateSupport (withStateFault, endStateFault, stateStat, triggerRebalance, triggerCooperative, stateLeakControl, commitObservation, withQueueTracking, queueEventStat, awaitQueuedRecord, withRoutingTrace, routeCount, routeHistory, RouteCall (..)) where

import Control.Concurrent (threadDelay)
import Control.Exception (bracket_)
import Data.Text qualified as Text
import Foreign.C.String (CString, peekCString, withCString)
import Foreign.C.Types (CInt (..))
import Foreign.Marshal.Alloc (alloca)
import Foreign.Ptr (Ptr)
import Foreign.Storable (peek)
import Kafka.Types (PartitionId (..), TopicName (..))
import System.Timeout (timeout)
import Test.Tasty.HUnit (assertBool, assertFailure)

foreign import ccall unsafe "rdkafka_hs_test_state_begin" begin :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_state_end" endStateFault :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_state_stat" stat :: CInt -> IO CInt

foreign import ccall safe "rdkafka_hs_test_state_trigger" trigger :: CString -> IO ()

foreign import ccall safe "rdkafka_hs_test_state_trigger_cooperative" triggerCooperativeNative :: CString -> CInt -> IO ()

triggerCooperative :: TopicName -> Bool -> IO ()
triggerCooperative (TopicName topic) revoke = withCString (Text.unpack topic) (\name -> triggerCooperativeNative name (if revoke then 1 else 0))

foreign import ccall unsafe "rdkafka_hs_test_state_leak_control" stateLeakControl :: IO ()

withStateFault :: Int -> IO a -> IO a
withStateFault mode = bracket_ (begin (fromIntegral mode)) endStateFault

stateStat :: Int -> IO Int
stateStat index = fromIntegral <$> stat (fromIntegral index)

triggerRebalance :: TopicName -> IO ()
triggerRebalance (TopicName topic) = withCString (Text.unpack topic) trigger

foreign import ccall unsafe "rdkafka_hs_test_state_commit_count" commitCount :: IO CInt

foreign import ccall unsafe "rdkafka_hs_test_state_commit_async" commitAsync :: IO CInt

commitObservation :: IO (Int, Int)
commitObservation = (,) <$> (fromIntegral <$> commitCount) <*> (fromIntegral <$> commitAsync)

foreign import ccall unsafe "rdkafka_hs_test_queue_begin" beginQueue :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_queue_end" endQueue :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_queue_stat" statQueue :: CInt -> IO CInt

withQueueTracking :: IO a -> IO a
withQueueTracking = bracket_ beginQueue endQueue

queueEventStat :: Int -> IO Int
queueEventStat index = fromIntegral <$> statQueue (fromIntegral index)

awaitQueuedRecord :: IO () -> IO ()
awaitQueuedRecord refresh = timeout 10000000 loop >>= maybe (assertFailure "record was not queued before enabling notification") pure
  where
    loop = do
      refresh
      count <- queueEventStat 1
      if count < 0
        then assertFailure "notification destination queue was not observed"
        else if count > 0 then pure () else threadDelay 1000 >> loop

-- Consumers are numbered in creation order within the bracket. Snapshot the
-- length from a callback, then inspect its slice on the asserting thread.
data RouteCall = Action String | OnPartition String (TopicName, PartitionId)
  deriving stock (Eq, Ord, Show)

foreign import ccall unsafe "rdkafka_hs_route_begin" beginRoutes :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_route_end" endRoutes :: IO CInt

foreign import ccall unsafe "rdkafka_hs_route_count" countRoutes :: CInt -> IO CInt

foreign import ccall unsafe "rdkafka_hs_route_read" readRoute :: CInt -> CInt -> Ptr CString -> Ptr CInt -> IO CString

withRoutingTrace :: Bool -> IO a -> IO a
withRoutingTrace fault =
  bracket_ (beginRoutes (if fault then 1 else 0)) $
    endRoutes >>= assertBool "routing trace overflow, unmatched forward or unreleased queue" . (== 1)

routeCount :: Int -> IO Int
routeCount index = fromIntegral <$> countRoutes (fromIntegral index)

routeHistory :: Int -> IO [RouteCall]
routeHistory index = do
  count <- routeCount index
  assertBool "missing routing trace" (count >= 0)
  alloca $ \topic -> alloca $ \partition ->
    mapM (entry topic partition) [0 .. count - 1]
  where
    entry topic partition n = do
      op <- readRoute (fromIntegral index) (fromIntegral n) topic partition >>= peekCString
      name <- peek topic >>= peekCString
      p <- peek partition
      pure $ if null name then Action op else OnPartition op (TopicName (Text.pack name), PartitionId (fromIntegral p))
