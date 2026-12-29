module Kafka.TransactionTestSupport (setTxMode, metadataControl, withLists, releaseLists, awaitList, checkLists, withTxProducer, noTxError, sampleAssignment, sentMembership, checkSentPair, sendCount, withTxFault, txStat, awaitTxBoundary, releaseTxBoundary, nativeLeakControl, requireNativeFlagDiagnostics) where

import Control.Concurrent (threadDelay)
import Control.Exception (bracket, bracket_, finally, throwIO)
import Control.Monad (void, when)
import Data.ByteString qualified as BS
import Data.Int (Int32, Int64)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Encoding
import Foreign.C.String (CString)
import Foreign.C.Types (CInt (..))
import Foreign.Marshal.Alloc (alloca, allocaBytes)
import Foreign.Ptr (Ptr)
import Foreign.Storable (peek)
import Kafka.Consumer qualified as C
import Kafka.Producer qualified as P
import Kafka.TestEnv (TestEnv, prefixedName, releaseProducer)
import Kafka.Transaction qualified as T
import System.Timeout (timeout)
import Test.Tasty.HUnit (assertBool, assertFailure, (@?=))

foreign import ccall unsafe "rdkafka_hs_test_tx_begin" begin :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_end" end :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_release" releaseTxBoundary :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_stat" stat :: CInt -> IO Int64

foreign import ccall safe "rdkafka_hs_test_tx_leak_control" nativeLeakControl :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_flag_diagnostics_available" flagDiagnosticsAvailable :: IO CInt

requireNativeFlagDiagnostics :: IO ()
requireNativeFlagDiagnostics = flagDiagnosticsAvailable >>= assertBool "Native flag controls require the diagnostic librdkafka build exposing its three private error-flag setters; see docs/testing/coverage.md." . (/= 0)

withTxFault :: Int -> IO a -> IO a
withTxFault value = bracket_ (begin (fromIntegral value)) end

txStat :: Int -> IO Int64
txStat = stat . fromIntegral

awaitTxBoundary :: IO ()
awaitTxBoundary = timeout 5000000 loop >>= maybe (assertFailure "transaction decoder boundary not reached") pure
  where
    loop = txStat 9 >>= \n -> if n == 1 then pure () else threadDelay 1000 >> loop

foreign import ccall unsafe "rdkafka_hs_test_tx_sample" sample :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_member" member :: CInt -> CString -> CInt -> IO ()

membership :: Int -> IO (Int64, BS.ByteString)
membership slot = allocaBytes 1024 $ \buf -> do
  member (fromIntegral slot) buf 1024
  (,) <$> txStat (14 + slot) <*> BS.packCString buf

sampleAssignment :: IO a -> IO (a, (Int64, BS.ByteString))
sampleAssignment action = bracket_ (sample 1) (sample 0) $ (,) <$> action <*> membership 0

sentMembership :: IO (Int64, BS.ByteString)
sentMembership = membership 1

foreign import ccall unsafe "rdkafka_hs_test_tx_length" sentLength :: IO CInt

foreign import ccall unsafe "rdkafka_hs_test_tx_offset" sentOffset :: CInt -> CString -> CInt -> Ptr Int32 -> IO Int64

checkSentPair :: [C.TopicPartition] -> IO ()
checkSentPair expected = do
  sendCount >>= (@?= 1)
  sentLength >>= (@?= 2)
  traverse entry [0, 1] >>= (@?= expected)
  where
    entry slot = allocaBytes 1024 $ \buf -> alloca $ \partition -> do
      offset <- sentOffset slot buf 1024 partition
      topic <- C.TopicName . Encoding.decodeUtf8 <$> BS.packCString buf
      pid <- C.PartitionId . fromIntegral <$> peek partition
      pure (C.TopicPartition topic pid (C.PartitionOffset offset))

sendCount :: IO Int64
sendCount = txStat 13

withTxProducer :: TestEnv -> String -> Bool -> [C.BrokerAddress] -> (P.KafkaProducer -> IO a) -> IO a
withTxProducer testEnv label transactional brokers = bracket acquire cleanup
  where
    cleanup producer =
      when transactional (void (T.abortTransaction producer (C.Timeout 5000))) `finally` releaseProducer producer
    acquire =
      P.newProducer
        ( P.brokersList brokers
            <> P.extraProp "log_level" "0"
            <> if transactional then P.extraProp "transactional.id" (prefixedName testEnv (Text.pack ("tx-" <> label))) else mempty
        )
        >>= either throwIO pure

noTxError :: Maybe T.TxError -> IO ()
noTxError = maybe (pure ()) (assertFailure . show . T.getKafkaError)

foreign import ccall unsafe "rdkafka_hs_test_tx_mode" setTxMode :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_tx_control" metadataControl :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_lists_begin" listBegin :: CInt -> IO ()

foreign import ccall unsafe "rdkafka_hs_test_lists_end" listEnd :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_lists_release" releaseLists :: IO ()

foreign import ccall unsafe "rdkafka_hs_test_lists_stat" listStat :: CInt -> IO CInt

withLists :: CInt -> IO a -> IO a
withLists value = bracket_ (listBegin value) listEnd

checkLists :: Int -> IO ()
checkLists n = mapM listStat [0, 1, 2] >>= (@?= [fromIntegral n, fromIntegral n, 0])

awaitList :: IO ()
awaitList = timeout 5000000 loop >>= maybe (assertFailure "sender failed to allocate a list") pure
  where
    loop = listStat 3 >>= \n -> if n == 1 then pure () else threadDelay 1000 >> loop
