module Kafka.MessageTestSupport (withMessageFault, messageStat, awaitMessageBoundary, releaseMessageBoundary, balanced, withFatalConsumer, FatalProbe (..), checkFatalProbe, injectFatal) where

import Control.Concurrent (threadDelay)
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
