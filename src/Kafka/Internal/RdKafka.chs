{-# LANGUAGE ForeignFunctionInterface #-}
{-# LANGUAGE EmptyDataDecls #-}
-- This module re-exports every c2hs-generated binding, so it has no export
-- list, and c2hs marshalling emits fromIntegral calls between identical C
-- integer types and strategy-less `deriving (Enum)` clauses for contiguous
-- enums; neither can be changed from the .chs source. Hand-written deriving
-- below uses explicit strategies.
{-# OPTIONS_GHC -Wno-missing-export-lists -Wno-identities -Wno-missing-deriving-strategies #-}

-- Conventions for this module:
--
-- * New bindings go in the section of their function's @name group in
--   librdkafka's rdkafka.h; new sections follow the header's group order.
--   docs/bindings.md lists every exported function under its group.
-- * Plain calls use a {#fun ... as ^ ...#} directive.
-- * Anything that needs buffers, finalizers or rd_kafka_error_t handling gets a
--   hand-written wrapper directly below its {#fun#}. Bracket every non-null
--   rd_kafka_error_t with rdKafkaErrorDestroy, and treat NULL as success.
-- * Handles the caller must destroy are foreign pointers with the destroy
--   function attached as a finalizer by a newRdKafka... helper.
-- * After any change, run `just bindings-inventory` and commit
--   docs/bindings.md; `just bindings-check` fails when it is stale.

module Kafka.Internal.RdKafka where

import Data.ByteString (ByteString)
import Data.ByteString qualified as BS
import Text.Read (readMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text
import Control.Exception (bracket, bracketOnError, finally, mask_)
import Kafka.Internal.CallbackOwner (CallbackOwner, installCallback, checkCallbackOwner, attachCallbackOwner, releaseCallbackOwner, containCallbackException, containCallbackResult)
import Control.Monad (liftM)
import Data.Int (Int32, Int64)
import Data.Word (Word8)
import Foreign.Concurrent qualified as Concurrent
import Foreign.Marshal.Alloc (alloca, allocaBytes)
import Foreign.Marshal.Array (peekArray, allocaArray, withArrayLen)
import Foreign.Storable (Storable(..))
import Foreign.Ptr (Ptr, FunPtr, castFunPtr, castPtr, nullPtr)
import Foreign.ForeignPtr (FinalizerPtr, addForeignPtrFinalizer, newForeignPtr_, withForeignPtr, ForeignPtr, newForeignPtr, touchForeignPtr)
import Foreign.C.Error (Errno(..), getErrno, throwErrnoIfNull, throwErrnoIfMinus1_)
import Foreign.C.String (CString, withCString, peekCAString, peekCString)
import Foreign.C.Types (CFile, CInt(..), CSize, CChar, CLong)
import System.IO (Handle, hClose)
import GHC.IO.Handle (hDuplicate)
import System.Posix.IO (handleToFd, closeFd)
import System.Posix.Types (Fd(..))

#include <librdkafka/rdkafka.h>

-- The supported floor, checked against the header at build time. A pkg-config
-- bound would check it at configure time, but `pkg-config --cflags rdkafka`
-- also needs the .pc files of librdkafka's private dependencies, which the
-- shared Nix dev shells do not provide.
#if RD_KAFKA_VERSION < 0x020f0000
#error "rdkafka-hs requires librdkafka 2.15 or newer"
#endif

type CInt64T = {#type int64_t #}
type CInt32T = {#type int32_t #}

{#pointer *FILE as CFilePtr -> CFile #}
{#pointer *size_t as CSizePtr -> CSize #}

type Word8Ptr = Ptr Word8
type CCharBufPointer  = Ptr CChar

{#enum rd_kafka_type_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaTypeT
deriving stock instance Eq RdKafkaTypeT
{#enum rd_kafka_conf_res_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaConfResT
deriving stock instance Eq RdKafkaConfResT
{#enum rd_kafka_resp_err_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaRespErrT
deriving stock instance Eq RdKafkaRespErrT
deriving stock instance Bounded RdKafkaRespErrT
{#enum rd_kafka_timestamp_type_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaTimestampTypeT
deriving stock instance Eq RdKafkaTimestampTypeT

type RdKafkaMsgFlag = Int
rdKafkaMsgFlagFree :: RdKafkaMsgFlag
rdKafkaMsgFlagFree = 0x1
rdKafkaMsgFlagCopy :: RdKafkaMsgFlag
rdKafkaMsgFlagCopy = 0x2

-- Number of bytes allocated for an error buffer
nErrorBytes ::  Int
nErrorBytes = 1024 * 8

-- Helper functions
{#fun pure rd_kafka_version as ^
    {} -> `Int' #}

{#fun pure rd_kafka_version_str as ^
    {} -> `String' #}

{#fun pure rd_kafka_err2str as ^
    {enumToCInt `RdKafkaRespErrT'} -> `String' #}

{#fun pure rd_kafka_err2name as ^
    {enumToCInt `RdKafkaRespErrT'} -> `String' #}

{#fun pure rd_kafka_errno2err as ^
    {`Int'} -> `RdKafkaRespErrT' cIntToEnum #}

peekCAText :: CString -> IO Text
peekCAText cp = Text.pack <$> peekCAString cp

peekCText :: CString -> IO Text
peekCText cp = Text.pack <$> peekCString cp

kafkaErrnoString :: IO String
kafkaErrnoString = do
    (Errno num) <- getErrno
    return $ rdKafkaErr2str $ rdKafkaErrno2err (fromIntegral num)

-- Kafka Pointer Types
data RdKafkaConfT
{#pointer *rd_kafka_conf_t as RdKafkaConfTPtr foreign -> RdKafkaConfT #}

data RdKafkaTopicConfT
{#pointer *rd_kafka_topic_conf_t as RdKafkaTopicConfTPtr foreign -> RdKafkaTopicConfT #}

data RdKafkaT
{#pointer *rd_kafka_t as RdKafkaTPtr foreign -> RdKafkaT #}

data RdKafkaTopicPartitionT = RdKafkaTopicPartitionT
    { topic'RdKafkaTopicPartitionT :: CString
    , partition'RdKafkaTopicPartitionT :: Int
    , offset'RdKafkaTopicPartitionT :: Int64
    , metadata'RdKafkaTopicPartitionT :: Word8Ptr
    , metadataSize'RdKafkaTopicPartitionT :: Int
    , opaque'RdKafkaTopicPartitionT :: Word8Ptr
    , err'RdKafkaTopicPartitionT :: RdKafkaRespErrT
    }
    deriving stock (Show, Eq)

instance Storable RdKafkaTopicPartitionT where
    alignment _ = {#alignof rd_kafka_topic_partition_t#}
    sizeOf _ = {#sizeof rd_kafka_topic_partition_t#}
    peek p = RdKafkaTopicPartitionT
        <$> liftM id           ({#get rd_kafka_topic_partition_t->topic #} p)
        <*> liftM fromIntegral ({#get rd_kafka_topic_partition_t->partition #} p)
        <*> liftM fromIntegral ({#get rd_kafka_topic_partition_t->offset #} p)
        <*> liftM castPtr      ({#get rd_kafka_topic_partition_t->metadata #} p)
        <*> liftM fromIntegral ({#get rd_kafka_topic_partition_t->metadata_size #} p)
        <*> liftM castPtr      ({#get rd_kafka_topic_partition_t->opaque #} p)
        <*> liftM cIntToEnum   ({#get rd_kafka_topic_partition_t->err #} p)
    poke p x = do
        {#set rd_kafka_topic_partition_t.topic#}         p (id           $ topic'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.partition#}     p (fromIntegral $ partition'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.offset#}        p (fromIntegral $ offset'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.metadata#}      p (castPtr      $ metadata'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.metadata_size#} p (fromIntegral $ metadataSize'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.opaque#}        p (castPtr      $ opaque'RdKafkaTopicPartitionT x)
        {#set rd_kafka_topic_partition_t.err#}           p (enumToCInt   $ err'RdKafkaTopicPartitionT x)

{#pointer *rd_kafka_topic_partition_t as RdKafkaTopicPartitionTPtr foreign -> RdKafkaTopicPartitionT #}

data RdKafkaTopicPartitionListT = RdKafkaTopicPartitionListT
    { cnt'RdKafkaTopicPartitionListT   :: Int
    , size'RdKafkaTopicPartitionListT  :: Int
    , elems'RdKafkaTopicPartitionListT :: Ptr RdKafkaTopicPartitionT
    }
    deriving stock (Show, Eq)

{#pointer *rd_kafka_topic_partition_list_t as RdKafkaTopicPartitionListTPtr foreign -> RdKafkaTopicPartitionListT #}

instance Storable RdKafkaTopicPartitionListT where
  alignment _ = {#alignof rd_kafka_topic_partition_list_t#}
  sizeOf _    = {#sizeof  rd_kafka_topic_partition_list_t #}
  peek p = RdKafkaTopicPartitionListT
    <$> liftM fromIntegral ({#get rd_kafka_topic_partition_list_t->cnt #} p)
    <*> liftM fromIntegral ({#get rd_kafka_topic_partition_list_t->size #} p)
    <*> liftM castPtr      ({#get rd_kafka_topic_partition_list_t->elems #} p)
  poke p x = do
    {#set rd_kafka_topic_partition_list_t.cnt#}   p (fromIntegral $ cnt'RdKafkaTopicPartitionListT x)
    {#set rd_kafka_topic_partition_list_t.size#}  p (fromIntegral $ size'RdKafkaTopicPartitionListT x)
    {#set rd_kafka_topic_partition_list_t.elems#} p (castPtr      $ elems'RdKafkaTopicPartitionListT x)

data RdKafkaTopicT
{#pointer *rd_kafka_topic_t as RdKafkaTopicTPtr foreign -> RdKafkaTopicT #}

data RdKafkaMessageT = RdKafkaMessageT
    { err'RdKafkaMessageT :: RdKafkaRespErrT
    , topic'RdKafkaMessageT :: Ptr RdKafkaTopicT
    , partition'RdKafkaMessageT :: Int
    , len'RdKafkaMessageT :: Int
    , keyLen'RdKafkaMessageT :: Int
    , offset'RdKafkaMessageT :: Int64
    , payload'RdKafkaMessageT :: Word8Ptr
    , key'RdKafkaMessageT :: Word8Ptr
    , opaque'RdKafkaMessageT :: Ptr ()
    }
    deriving stock (Show, Eq)

instance Storable RdKafkaMessageT where
    alignment _ = {#alignof rd_kafka_message_t#}
    sizeOf _ = {#sizeof rd_kafka_message_t#}
    peek p = RdKafkaMessageT
        <$> liftM cIntToEnum    ({#get rd_kafka_message_t->err #} p)
        <*> liftM castPtr       ({#get rd_kafka_message_t->rkt #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_message_t->partition #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_message_t->len #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_message_t->key_len #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_message_t->offset #} p)
        <*> liftM castPtr       ({#get rd_kafka_message_t->payload #} p)
        <*> liftM castPtr       ({#get rd_kafka_message_t->key #} p)
        <*> liftM castPtr       ({#get rd_kafka_message_t->_private #} p)
    poke p x = do
      {#set rd_kafka_message_t.err#}        p (enumToCInt   $ err'RdKafkaMessageT x)
      {#set rd_kafka_message_t.rkt#}        p (castPtr      $ topic'RdKafkaMessageT x)
      {#set rd_kafka_message_t.partition#}  p (fromIntegral $ partition'RdKafkaMessageT x)
      {#set rd_kafka_message_t.len#}        p (fromIntegral $ len'RdKafkaMessageT x)
      {#set rd_kafka_message_t.key_len#}    p (fromIntegral $ keyLen'RdKafkaMessageT x)
      {#set rd_kafka_message_t.offset#}     p (fromIntegral $ offset'RdKafkaMessageT x)
      {#set rd_kafka_message_t.payload#}    p (castPtr      $ payload'RdKafkaMessageT x)
      {#set rd_kafka_message_t.key#}        p (castPtr      $ key'RdKafkaMessageT x)
      {#set rd_kafka_message_t._private#}   p (castPtr      $ opaque'RdKafkaMessageT x)

{#pointer *rd_kafka_message_t as RdKafkaMessageTPtr foreign -> RdKafkaMessageT #}

data RdKafkaMetadataBrokerT = RdKafkaMetadataBrokerT
  { id'RdKafkaMetadataBrokerT  :: Int
  , host'RdKafkaMetadataBrokerT :: CString
  , port'RdKafkaMetadataBrokerT :: Int
  }
  deriving stock (Show, Eq)

{#pointer *rd_kafka_metadata_broker_t as RdKafkaMetadataBrokerTPtr -> RdKafkaMetadataBrokerT #}


instance Storable RdKafkaMetadataBrokerT where
  alignment _ = {#alignof rd_kafka_metadata_broker_t#}
  sizeOf _ = {#sizeof rd_kafka_metadata_broker_t#}
  peek p = RdKafkaMetadataBrokerT
    <$> liftM fromIntegral ({#get rd_kafka_metadata_broker_t->id #} p)
    <*> liftM id ({#get rd_kafka_metadata_broker_t->host #} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_broker_t->port #} p)
  poke = undefined

data RdKafkaMetadataPartitionT = RdKafkaMetadataPartitionT
  { id'RdKafkaMetadataPartitionT :: Int
  , err'RdKafkaMetadataPartitionT :: RdKafkaRespErrT
  , leader'RdKafkaMetadataPartitionT :: Int
  , replicaCnt'RdKafkaMetadataPartitionT :: Int
  , replicas'RdKafkaMetadataPartitionT :: Ptr CInt32T
  , isrCnt'RdKafkaMetadataPartitionT :: Int
  , isrs'RdKafkaMetadataPartitionT :: Ptr CInt32T
  }
  deriving stock (Show, Eq)

instance Storable RdKafkaMetadataPartitionT where
  alignment _ = {#alignof rd_kafka_metadata_partition_t#}
  sizeOf _ = {#sizeof rd_kafka_metadata_partition_t#}
  peek p = RdKafkaMetadataPartitionT
    <$> liftM fromIntegral ({#get rd_kafka_metadata_partition_t->id#} p)
    <*> liftM cIntToEnum ({#get rd_kafka_metadata_partition_t->err#} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_partition_t->leader#} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_partition_t->replica_cnt#} p)
    <*> liftM castPtr ({#get rd_kafka_metadata_partition_t->replicas#} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_partition_t->isr_cnt#} p)
    <*> liftM castPtr ({#get rd_kafka_metadata_partition_t->isrs#} p)

  poke = undefined

{#pointer *rd_kafka_metadata_partition_t as RdKafkaMetadataPartitionTPtr -> RdKafkaMetadataPartitionT #}

data RdKafkaMetadataTopicT = RdKafkaMetadataTopicT
  { topic'RdKafkaMetadataTopicT :: CString
  , partitionCnt'RdKafkaMetadataTopicT :: Int
  , partitions'RdKafkaMetadataTopicT :: Ptr RdKafkaMetadataPartitionT
  , err'RdKafkaMetadataTopicT :: RdKafkaRespErrT
  }
  deriving stock (Show, Eq)

instance Storable RdKafkaMetadataTopicT where
  alignment _ = {#alignof rd_kafka_metadata_topic_t#}
  sizeOf _ = {#sizeof rd_kafka_metadata_topic_t #}
  peek p = RdKafkaMetadataTopicT
    <$> liftM id ({#get rd_kafka_metadata_topic_t->topic #} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_topic_t->partition_cnt #} p)
    <*> liftM castPtr ({#get rd_kafka_metadata_topic_t->partitions #} p)
    <*> liftM cIntToEnum ({#get rd_kafka_metadata_topic_t->err #} p)
  poke _ _ = undefined

{#pointer *rd_kafka_metadata_topic_t as RdKafkaMetadataTopicTPtr -> RdKafkaMetadataTopicT #}

data RdKafkaMetadataT = RdKafkaMetadataT
  { brokerCnt'RdKafkaMetadataT :: Int
  , brokers'RdKafkaMetadataT :: RdKafkaMetadataBrokerTPtr
  , topicCnt'RdKafkaMetadataT :: Int
  , topics'RdKafkaMetadataT :: RdKafkaMetadataTopicTPtr
  , origBrokerId'RdKafkaMetadataT :: CInt32T
  }
  deriving stock (Show, Eq)

instance Storable RdKafkaMetadataT where
  alignment _ = {#alignof rd_kafka_metadata_t#}
  sizeOf _ = {#sizeof rd_kafka_metadata_t#}
  peek p = RdKafkaMetadataT
    <$> liftM fromIntegral ({#get rd_kafka_metadata_t->broker_cnt #} p)
    <*> liftM castPtr ({#get rd_kafka_metadata_t->brokers #} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_t->topic_cnt #} p)
    <*> liftM castPtr ({#get rd_kafka_metadata_t->topics #} p)
    <*> liftM fromIntegral ({#get rd_kafka_metadata_t->orig_broker_id #} p)
  poke _ _ = undefined

{#pointer *rd_kafka_metadata_t as RdKafkaMetadataTPtr foreign -> RdKafkaMetadataT #}

-------------------------------------------------------------------------------------------------
---- Partitions
{#fun rd_kafka_topic_partition_list_new as ^
    {`Int'} -> `RdKafkaTopicPartitionListTPtr' #}


newRdKafkaTopicPartitionListT :: Int -> IO RdKafkaTopicPartitionListTPtr
newRdKafkaTopicPartitionListT size = mask_ $ do
    ret <- rdKafkaTopicPartitionListNew size
    managePartitionList (pure ()) ret

-- Lists returned by assignment can retain private partition references.
-- Releasing the last reference may log through a Haskell callback.
managePartitionList :: IO () -> RdKafkaTopicPartitionListTPtr -> IO RdKafkaTopicPartitionListTPtr
managePartitionList retainParent pointer = withForeignPtr pointer $ \raw -> do
    Concurrent.addForeignPtrFinalizer pointer $ do
      {# call rd_kafka_topic_partition_list_destroy #} raw
      retainParent
    pure pointer

{# fun rd_kafka_topic_partition_list_add as ^
    {`RdKafkaTopicPartitionListTPtr', `String', `Int'} -> `RdKafkaTopicPartitionTPtr' #}

{# fun rd_kafka_topic_partition_list_add_range as ^
    {`RdKafkaTopicPartitionListTPtr', `String', `Int', `Int'} -> `()' #}

{# fun rd_kafka_topic_partition_list_copy as ^
    {`RdKafkaTopicPartitionListTPtr'} -> `RdKafkaTopicPartitionListTPtr' #}

copyRdKafkaTopicPartitionList :: RdKafkaTopicPartitionListTPtr -> IO RdKafkaTopicPartitionListTPtr
copyRdKafkaTopicPartitionList pl = mask_ $ do
    cp <- rdKafkaTopicPartitionListCopy pl
    managePartitionList (touchForeignPtr pl) cp

{# fun rd_kafka_topic_partition_list_set_offset as ^
    {`RdKafkaTopicPartitionListTPtr', `String', `Int', `Int64'}
    -> `RdKafkaRespErrT' cIntToEnum #}

---- Rebalance Callback
type RdRebalanceCallback' = Ptr RdKafkaT -> CInt -> Ptr RdKafkaTopicPartitionListT -> Ptr Word8 -> IO ()
type RdRebalanceCallback = Ptr RdKafkaT -> RdKafkaRespErrT -> Ptr RdKafkaTopicPartitionListT -> IO ()

foreign import ccall safe "wrapper"
    mkRebalanceCallback :: RdRebalanceCallback' -> IO (FunPtr RdRebalanceCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_rebalance_cb"
     rdKafkaConfSetRebalanceCb' ::
       Ptr RdKafkaConfT
       -> FunPtr RdRebalanceCallback'
       -> IO ()

rdKafkaConfSetRebalanceCb :: CallbackOwner -> RdKafkaConfTPtr -> RdRebalanceCallback -> IO ()
rdKafkaConfSetRebalanceCb owner conf cb =
    installCallback owner (mkRebalanceCallback (\k e p _ -> containCallbackException (cb k (cIntToEnum e) p))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetRebalanceCb' c cb'

---- Delivery Callback
type DeliveryCallback' = Ptr RdKafkaT -> Ptr RdKafkaMessageT -> Word8Ptr -> IO ()
type DeliveryCallback = Ptr RdKafkaT -> Ptr RdKafkaMessageT -> IO ()

foreign import ccall safe "wrapper"
    mkDeliveryCallback :: DeliveryCallback' -> IO (FunPtr DeliveryCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_dr_msg_cb"
    rdKafkaConfSetDrMsgCb' :: Ptr RdKafkaConfT -> FunPtr DeliveryCallback' -> IO ()

rdKafkaConfSetDrMsgCb :: CallbackOwner -> RdKafkaConfTPtr -> DeliveryCallback -> IO ()
rdKafkaConfSetDrMsgCb owner conf cb =
    installCallback owner (mkDeliveryCallback (\k m _ -> cb k m)) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetDrMsgCb' c cb'

---- Consume Callback
type ConsumeCallback = Ptr RdKafkaMessageT -> Word8Ptr -> IO ()

foreign import ccall safe "wrapper"
    mkConsumeCallback :: ConsumeCallback -> IO (FunPtr ConsumeCallback)

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_consume_cb"
    rdKafkaConfSetConsumeCb' :: Ptr RdKafkaConfT -> FunPtr ConsumeCallback -> IO ()

rdKafkaConfSetConsumeCb :: CallbackOwner -> RdKafkaConfTPtr -> ConsumeCallback -> IO ()
rdKafkaConfSetConsumeCb owner conf cb =
    installCallback owner (mkConsumeCallback (\m opaque -> containCallbackException (cb m opaque))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetConsumeCb' c cb'

---- Offset Commit Callback
type OffsetCommitCallback' = Ptr RdKafkaT -> CInt -> Ptr RdKafkaTopicPartitionListT -> Word8Ptr -> IO ()
type OffsetCommitCallback  = Ptr RdKafkaT -> RdKafkaRespErrT -> Ptr RdKafkaTopicPartitionListT -> IO ()

foreign import ccall safe "wrapper"
    mkOffsetCommitCallback :: OffsetCommitCallback' -> IO (FunPtr OffsetCommitCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_offset_commit_cb"
    rdKafkaConfSetOffsetCommitCb' :: Ptr RdKafkaConfT -> FunPtr OffsetCommitCallback' -> IO ()

rdKafkaConfSetOffsetCommitCb :: CallbackOwner -> RdKafkaConfTPtr -> OffsetCommitCallback -> IO ()
rdKafkaConfSetOffsetCommitCb owner conf cb =
    installCallback owner (mkOffsetCommitCallback (\k e p _ -> containCallbackException (cb k (cIntToEnum e) p))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetOffsetCommitCb' c cb'


----- Error Callback
type ErrorCallback' = Ptr RdKafkaT -> CInt -> CString -> Word8Ptr -> IO ()
type ErrorCallback  = Ptr RdKafkaT -> RdKafkaRespErrT -> String -> IO ()

foreign import ccall safe "wrapper"
    mkErrorCallback :: ErrorCallback' -> IO (FunPtr ErrorCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_error_cb"
    rdKafkaConfSetErrorCb' :: Ptr RdKafkaConfT -> FunPtr ErrorCallback' -> IO ()

rdKafkaConfSetErrorCb :: CallbackOwner -> RdKafkaConfTPtr -> ErrorCallback -> IO ()
rdKafkaConfSetErrorCb owner conf cb =
    installCallback owner (mkErrorCallback (\k e r _ -> containCallbackException (peekCAString r >>= cb k (cIntToEnum e)))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetErrorCb' c cb'

---- Throttle Callback
type ThrottleCallback = Ptr RdKafkaT -> CString -> Int -> Int -> Word8Ptr -> IO ()

foreign import ccall safe "wrapper"
    mkThrottleCallback :: ThrottleCallback -> IO (FunPtr ThrottleCallback)

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_throttle_cb"
    rdKafkaConfSetThrottleCb' :: Ptr RdKafkaConfT -> FunPtr ThrottleCallback -> IO ()

rdKafkaConfSetThrottleCb :: CallbackOwner -> RdKafkaConfTPtr -> ThrottleCallback -> IO ()
rdKafkaConfSetThrottleCb owner conf cb =
    installCallback owner (mkThrottleCallback (\k name ident duration opaque -> containCallbackException (cb k name ident duration opaque))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetThrottleCb' c cb'

---- Log Callback
type LogCallback' = Ptr RdKafkaT -> CInt -> CString -> CString -> IO ()
type LogCallback = Ptr RdKafkaT -> Int -> String -> String -> IO ()

foreign import ccall safe "wrapper"
    mkLogCallback :: LogCallback' -> IO (FunPtr LogCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_log_cb"
    rdKafkaConfSetLogCb' :: Ptr RdKafkaConfT -> FunPtr LogCallback' -> IO ()

rdKafkaConfSetLogCb :: CallbackOwner -> RdKafkaConfTPtr -> LogCallback -> IO ()
rdKafkaConfSetLogCb owner conf cb =
    installCallback owner (mkLogCallback $ \k l f b -> containCallbackException $ do
        f' <- peekCAString f
        b' <- peekCAString b
        cb k (cIntConv l) f' b') $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetLogCb' c cb'

---- Stats Callback
type StatsCallback' = Ptr RdKafkaT -> CString -> CSize -> Word8Ptr -> IO CInt
type StatsCallback = Ptr RdKafkaT -> ByteString -> IO ()

foreign import ccall safe "wrapper"
    mkStatsCallback :: StatsCallback' -> IO (FunPtr StatsCallback')

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_stats_cb"
    rdKafkaConfSetStatsCb' :: Ptr RdKafkaConfT -> FunPtr StatsCallback' -> IO ()

rdKafkaConfSetStatsCb :: CallbackOwner -> RdKafkaConfTPtr -> StatsCallback -> IO ()
rdKafkaConfSetStatsCb owner conf cb =
    installCallback owner (mkStatsCallback $ \k j jl _ -> containCallbackException (BS.packCStringLen (j, cIntConv jl) >>= cb k) >> pure 0) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetStatsCb' c cb'

---- Socket Callback
type SocketCallback = Int -> Int -> Int -> Word8Ptr -> IO CInt

foreign import ccall safe "wrapper"
    mkSocketCallback :: SocketCallback -> IO (FunPtr SocketCallback)

foreign import ccall safe "rd_kafka.h rd_kafka_conf_set_socket_cb"
    rdKafkaConfSetSocketCb' :: Ptr RdKafkaConfT -> FunPtr SocketCallback -> IO ()

rdKafkaConfSetSocketCb :: CallbackOwner -> RdKafkaConfTPtr -> SocketCallback -> IO ()
rdKafkaConfSetSocketCb owner conf cb =
    installCallback owner (mkSocketCallback (\domain typ protocol opaque -> containCallbackResult (-1) (cb domain typ protocol opaque))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaConfSetSocketCb' c cb'

{#fun rd_kafka_conf_set_opaque as ^
    {`RdKafkaConfTPtr', castPtr `Word8Ptr'} -> `()' #}

{#fun rd_kafka_opaque as ^
    {`RdKafkaTPtr'} -> `Word8Ptr' castPtr #}

{#fun rd_kafka_conf_set_default_topic_conf as ^
   {`RdKafkaConfTPtr', `RdKafkaTopicConfTPtr'} -> `()' #}

---- Partitioner Callback
type PartitionerCallback =
    Ptr RdKafkaTopicTPtr
    -> Word8Ptr    -- keydata
    -> Int         -- keylen
    -> Int         -- partition_cnt
    -> Word8Ptr    -- topic_opaque
    -> Word8Ptr    -- msg_opaque
    -> IO Int

foreign import ccall safe "wrapper"
    mkPartitionerCallback :: PartitionerCallback -> IO (FunPtr PartitionerCallback)

foreign import ccall safe "rd_kafka.h rd_kafka_topic_conf_set_partitioner_cb"
    rdKafkaTopicConfSetPartitionerCb' :: Ptr RdKafkaTopicConfT -> FunPtr PartitionerCallback -> IO ()

rdKafkaTopicConfSetPartitionerCb :: CallbackOwner -> RdKafkaTopicConfTPtr -> PartitionerCallback -> IO ()
rdKafkaTopicConfSetPartitionerCb owner conf cb =
    installCallback owner (mkPartitionerCallback (\topic key keyLength partitionCount topicOpaque messageOpaque ->
      containCallbackResult (-1) (cb topic key keyLength partitionCount topicOpaque messageOpaque))) $ \cb' ->
      withForeignPtr conf $ \c -> rdKafkaTopicConfSetPartitionerCb' c cb'

---- Partition

{#fun rd_kafka_topic_partition_available as ^
    {`RdKafkaTopicTPtr', cIntConv `CInt32T'} -> `Int' #}

{#fun rd_kafka_msg_partitioner_random as ^
    { `RdKafkaTopicTPtr'
    , castPtr `Word8Ptr'
    , cIntConv `CSize'
    , cIntConv `CInt32T'
    , castPtr `Word8Ptr'
    , castPtr `Word8Ptr'}
    -> `CInt32T' cIntConv #}

{#fun rd_kafka_msg_partitioner_consistent as ^
    { `RdKafkaTopicTPtr'
    , castPtr `Word8Ptr'
    , cIntConv `CSize'
    , cIntConv `CInt32T'
    , castPtr `Word8Ptr'
    , castPtr `Word8Ptr'}
    -> `CInt32T' cIntConv #}

{#fun rd_kafka_msg_partitioner_consistent_random as ^
    { `RdKafkaTopicTPtr'
    , castPtr `Word8Ptr'
    , cIntConv `CSize'
    , cIntConv `CInt32T'
    , castPtr `Word8Ptr'
    , castPtr `Word8Ptr'}
    -> `CInt32T' cIntConv #}

---- Poll / Yield

{#fun rd_kafka_yield as ^
    {`RdKafkaTPtr'} -> `()' #}

---- Pause / Resume
{#fun rd_kafka_pause_partitions as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_resume_partitions as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

---- EVENT

data RdKafkaEventT
{#pointer *rd_kafka_event_t as RdKafkaEventTPtr foreign -> RdKafkaEventT #}

{#fun rd_kafka_event_destroy as ^
    {`RdKafkaEventTPtr'} -> `()'#}

{#fun rd_kafka_event_error as ^
    {`RdKafkaEventTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

---- QUEUE
data RdKafkaQueueT
{#pointer *rd_kafka_queue_t as RdKafkaQueueTPtr foreign -> RdKafkaQueueT #}

{#fun rd_kafka_queue_new as ^
    {`RdKafkaTPtr'} -> `RdKafkaQueueTPtr' #}

{#fun rd_kafka_queue_destroy as ^
    {`RdKafkaQueueTPtr'} -> `()'#}


-- | A new reference to the consumer queue; release it with
-- 'rdKafkaQueueDestroy'. NULL when the client has no consumer group.
{#fun rd_kafka_queue_get_consumer as ^
    {`RdKafkaTPtr'} -> `RdKafkaQueueTPtr' #}

-- | Write the payload to the descriptor when an op lands in the empty queue,
-- at most once until the queue is next served; fd -1 disables. librdkafka
-- copies the payload.
{#fun rd_kafka_queue_io_event_enable as ^
    {`RdKafkaQueueTPtr', `Int', castPtr `Ptr Word8', cIntConv `CSize'} -> `()' #}

-- | The callback runs on an internal librdkafka thread and must not call
-- librdkafka for the same handle. Not wrapped by the public API.
type QueueEventCallback = Ptr RdKafkaT -> Ptr () -> IO ()

{#fun rd_kafka_queue_cb_event_enable as ^
    {`RdKafkaQueueTPtr', castFunPtr `FunPtr QueueEventCallback', castPtr `Ptr ()'} -> `()' #}

newRdKafkaQueue :: RdKafkaTPtr -> IO RdKafkaQueueTPtr
newRdKafkaQueue k = mask_ $ do
    q <- rdKafkaQueueNew k
    manageQueue k q

manageQueue :: RdKafkaTPtr -> RdKafkaQueueTPtr -> IO RdKafkaQueueTPtr
manageQueue parent pointer = withForeignPtr pointer $ \raw -> do
    Concurrent.addForeignPtrFinalizer pointer $ do
      {# call rd_kafka_queue_destroy #} raw
      touchForeignPtr parent
    pure pointer

rdKafkaQueuePoll :: RdKafkaQueueTPtr -> Int -> IO (Maybe RdKafkaEventTPtr)
rdKafkaQueuePoll qPtr timeout = mask_ $
  withForeignPtr qPtr $ \qPtr' -> do
    res <- {#call rd_kafka_queue_poll#} qPtr' (fromIntegral timeout)
    if res == nullPtr
      then pure Nothing
      else do
        event <- newForeignPtr_ res
        Concurrent.addForeignPtrFinalizer event $ do
          {# call rd_kafka_event_destroy #} res
          touchForeignPtr qPtr
        pure (Just event)

{#fun rd_kafka_consume_queue as ^
    {`RdKafkaQueueTPtr', `Int'} -> `RdKafkaMessageTPtr' #}

{#fun rd_kafka_queue_forward as ^
    {`RdKafkaQueueTPtr', `RdKafkaQueueTPtr'} -> `()' #}

{#fun rd_kafka_queue_get_partition as rdKafkaQueueGetPartition'
    {`RdKafkaTPtr', `String', `Int'} -> `RdKafkaQueueTPtr' #}

rdKafkaQueueGetPartition :: RdKafkaTPtr -> String -> Int -> IO (Maybe RdKafkaQueueTPtr)
rdKafkaQueueGetPartition k t p = mask_ $ do
    ret <- rdKafkaQueueGetPartition' k t p
    withForeignPtr ret $ \realPtr ->
        if realPtr == nullPtr then return Nothing
        else do
            Just <$> manageQueue k ret

{#fun rd_kafka_consume_batch_queue as rdKafkaConsumeBatchQueue'
  {`RdKafkaQueueTPtr', `Int', castPtr `Ptr (Ptr RdKafkaMessageT)', cIntConv `CSize'}
  -> `Int' cIntConv #}

-- The caller masks acquisition and releases every returned member as one
-- scope. These ForeignPtrs deliberately have no individual finalizers.
rdKafkaConsumeBatchQueue :: RdKafkaQueueTPtr -> Int -> Int -> IO (Either RdKafkaRespErrT [RdKafkaMessageTPtr])
rdKafkaConsumeBatchQueue qptr timeout batchSize = do
  allocaArray batchSize $ \pArr -> do
    rSize <- rdKafkaConsumeBatchQueue' qptr timeout pArr (fromIntegral batchSize)
    if rSize < 0 then do
      (Errno errorNumber) <- getErrno
      pure (Left (rdKafkaErrno2err (fromIntegral errorNumber)))
    else Right <$> (peekArray rSize pArr >>= traverse newForeignPtr_)

-------------------------------------------------------------------------------------------------
---- High-level KafkaConsumer

{#fun rd_kafka_subscribe as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_unsubscribe as ^
    {`RdKafkaTPtr'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_subscription as rdKafkaSubscription'
    {`RdKafkaTPtr', alloca- `Ptr RdKafkaTopicPartitionListT' peekPtr*}
    -> `RdKafkaRespErrT' cIntToEnum #}

rdKafkaSubscription :: RdKafkaTPtr -> IO (Either RdKafkaRespErrT RdKafkaTopicPartitionListTPtr)
rdKafkaSubscription k = mask_ $ do
    (err, sub) <- rdKafkaSubscription' k
    case err of
        RdKafkaRespErrNoError ->
            newForeignPtr_ sub >>= fmap Right . managePartitionList (touchForeignPtr k)
        e -> return (Left e)

{#fun rd_kafka_consumer_poll as ^
    {`RdKafkaTPtr', `Int'} -> `RdKafkaMessageTPtr' #}

pollRdKafkaConsumer :: RdKafkaTPtr -> Int -> IO RdKafkaMessageTPtr
pollRdKafkaConsumer k t = do
    m <- rdKafkaConsumerPoll k t
    withForeignPtr m $ \raw -> Concurrent.addForeignPtrFinalizer m $ do
      {# call rd_kafka_message_destroy #} raw
      touchForeignPtr k
    pure m

{#fun rd_kafka_consumer_close as ^
    {`RdKafkaTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_poll_set_consumer as ^
    {`RdKafkaTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_assignment_lost as ^
    {`RdKafkaTPtr'} -> `Bool' #}

{#fun rd_kafka_consumer_closed as ^
    {`RdKafkaTPtr'} -> `Bool' #}

-- rd_kafka_assign
{#fun rd_kafka_assign as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_rebalance_protocol as ^
    {`RdKafkaTPtr'} -> `String' #}

{#fun rd_kafka_assignment as rdKafkaAssignment'
    {`RdKafkaTPtr', alloca- `Ptr RdKafkaTopicPartitionListT' peekPtr* }
    -> `RdKafkaRespErrT' cIntToEnum #}

rdKafkaAssignment :: RdKafkaTPtr -> IO (Either RdKafkaRespErrT RdKafkaTopicPartitionListTPtr)
rdKafkaAssignment k = mask_ $ do
    (err, ass) <- rdKafkaAssignment' k
    case err of
        RdKafkaRespErrNoError ->
            newForeignPtr_ ass >>= fmap Right . managePartitionList (touchForeignPtr k)
        e -> return (Left e)

{#fun rd_kafka_commit as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr', boolToCInt `Bool'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_commit_message as ^
    {`RdKafkaTPtr', `RdKafkaMessageTPtr', boolToCInt `Bool'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_committed as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr', `Int'}
    -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_position as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'}
    -> `RdKafkaRespErrT' cIntToEnum #}

-------------------------------------------------------------------------------------------------
---- Groups
data RdKafkaGroupMemberInfoT = RdKafkaGroupMemberInfoT
    { memberId'RdKafkaGroupMemberInfoT              :: CString
    , clientId'RdKafkaGroupMemberInfoT              :: CString
    , clientHost'RdKafkaGroupMemberInfoT            :: CString
    , memberMetadata'RdKafkaGroupMemberInfoT        :: Word8Ptr
    , memberMetadataSize'RdKafkaGroupMemberInfoT    :: Int
    , memberAssignment'RdKafkaGroupMemberInfoT      :: Word8Ptr
    , memberAssignmentSize'RdKafkaGroupMemberInfoT  :: Int }

instance Storable RdKafkaGroupMemberInfoT where
    alignment _ = {#alignof rd_kafka_group_member_info#}
    sizeOf _ = {#sizeof rd_kafka_group_member_info#}
    peek p = RdKafkaGroupMemberInfoT
        <$> liftM id            ({#get rd_kafka_group_member_info->member_id #} p)
        <*> liftM id            ({#get rd_kafka_group_member_info->client_id #} p)
        <*> liftM id            ({#get rd_kafka_group_member_info->client_host #} p)
        <*> liftM castPtr       ({#get rd_kafka_group_member_info->member_metadata #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_group_member_info->member_metadata_size #} p)
        <*> liftM castPtr       ({#get rd_kafka_group_member_info->member_assignment #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_group_member_info->member_assignment_size #} p)
    poke p x = do
      {#set rd_kafka_group_member_info.member_id#}              p (id           $ memberId'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.client_id#}              p (id           $ clientId'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.client_host#}            p (id           $ clientHost'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.member_metadata#}        p (castPtr      $ memberMetadata'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.member_metadata_size#}   p (fromIntegral $ memberMetadataSize'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.member_assignment#}      p (castPtr      $ memberAssignment'RdKafkaGroupMemberInfoT x)
      {#set rd_kafka_group_member_info.member_assignment_size#} p (fromIntegral $ memberAssignmentSize'RdKafkaGroupMemberInfoT x)

{#pointer *rd_kafka_group_member_info as RdKafkaGroupMemberInfoTPtr -> RdKafkaGroupMemberInfoT #}

data RdKafkaGroupInfoT = RdKafkaGroupInfoT
    { broker'RdKafkaGroupInfoT       :: RdKafkaMetadataBrokerTPtr
    , group'RdKafkaGroupInfoT        :: CString
    , err'RdKafkaGroupInfoT          :: RdKafkaRespErrT
    , state'RdKafkaGroupInfoT        :: CString
    , protocolType'RdKafkaGroupInfoT :: CString
    , protocol'RdKafkaGroupInfoT     :: CString
    , members'RdKafkaGroupInfoT      :: RdKafkaGroupMemberInfoTPtr
    , memberCnt'RdKafkaGroupInfoT    :: Int }

instance Storable RdKafkaGroupInfoT where
    alignment _ = {#alignof rd_kafka_group_info #}
    sizeOf _ = {#sizeof rd_kafka_group_info #}
    peek p = RdKafkaGroupInfoT
        <$> liftM castPtr       ({#get rd_kafka_group_info->broker #} p)
        <*> liftM id            ({#get rd_kafka_group_info->group #} p)
        <*> liftM cIntToEnum    ({#get rd_kafka_group_info->err #} p)
        <*> liftM id            ({#get rd_kafka_group_info->state #} p)
        <*> liftM id            ({#get rd_kafka_group_info->protocol_type #} p)
        <*> liftM id            ({#get rd_kafka_group_info->protocol #} p)
        <*> liftM castPtr       ({#get rd_kafka_group_info->members #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_group_info->member_cnt #} p)
    poke p x = do
      {#set rd_kafka_group_info.broker#}        p (castPtr      $ broker'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.group#}         p (id           $ group'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.err#}           p (enumToCInt   $ err'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.state#}         p (id           $ state'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.protocol_type#} p (id           $ protocolType'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.protocol#}      p (id           $ protocol'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.members#}       p (castPtr      $ members'RdKafkaGroupInfoT x)
      {#set rd_kafka_group_info.member_cnt#}    p (fromIntegral $ memberCnt'RdKafkaGroupInfoT x)

{#pointer *rd_kafka_group_info as RdKafkaGroupInfoTPtr foreign -> RdKafkaGroupInfoT #}

data RdKafkaGroupListT = RdKafkaGroupListT
    { groups'RdKafkaGroupListT   :: Ptr RdKafkaGroupInfoT
    , groupCnt'RdKafkaGroupListT :: Int }

instance Storable RdKafkaGroupListT where
    alignment _ = {#alignof rd_kafka_group_list #}
    sizeOf _ = {#sizeof rd_kafka_group_list #}
    peek p = RdKafkaGroupListT
        <$> liftM castPtr       ({#get rd_kafka_group_list->groups #} p)
        <*> liftM fromIntegral  ({#get rd_kafka_group_list->group_cnt #} p)
    poke p x = do
      {#set rd_kafka_group_list.groups#}        p (castPtr      $ groups'RdKafkaGroupListT x)
      {#set rd_kafka_group_list.group_cnt#}     p (fromIntegral $ groupCnt'RdKafkaGroupListT x)

{#pointer *rd_kafka_group_list as RdKafkaGroupListTPtr foreign -> RdKafkaGroupListT #}

{#fun rd_kafka_list_groups as rdKafkaListGroups'
    {`RdKafkaTPtr', `CString', alloca- `Ptr RdKafkaGroupListT' peek*, `Int'}
    -> `RdKafkaRespErrT' cIntToEnum #}

foreign import ccall "rdkafka.h &rd_kafka_group_list_destroy"
    rdKafkaGroupListDestroyF :: FinalizerPtr RdKafkaGroupListT

foreign import ccall "rdkafka.h &rd_kafka_group_list_destroy"
    rdKafkaGroupListDestroy :: FinalizerPtr RdKafkaGroupListT

rdKafkaListGroups :: RdKafkaTPtr -> Maybe String -> Int -> IO (Either RdKafkaRespErrT RdKafkaGroupListTPtr)
rdKafkaListGroups k g t = case g of
    Nothing -> listGroups nullPtr
    Just strGrp -> withCString strGrp listGroups
    where
        listGroups grp = do
            (err, res) <- rdKafkaListGroups' k grp t
            case err of
                RdKafkaRespErrNoError -> Right <$> newForeignPtr rdKafkaGroupListDestroy res
                e -> return $ Left e
-------------------------------------------------------------------------------------------------

-- rd_kafka_message

foreign import ccall unsafe "rdkafka.h rd_kafka_message_destroy"
    rdKafkaMessageDestroy :: Ptr RdKafkaMessageT -> IO ()

{#fun rd_kafka_query_watermark_offsets as rdKafkaQueryWatermarkOffsets'
    {`RdKafkaTPtr', `String', cIntConv `CInt32T',
      alloca- `Int64' peekInt64Conv*, alloca- `Int64' peekInt64Conv*,
      cIntConv `Int'
      } -> `RdKafkaRespErrT' cIntToEnum #}


rdKafkaQueryWatermarkOffsets :: RdKafkaTPtr -> String -> Int -> Int -> IO (Either RdKafkaRespErrT (Int64, Int64))
rdKafkaQueryWatermarkOffsets kafka topic partition timeout = do
    (err, l, h) <- rdKafkaQueryWatermarkOffsets' kafka topic (cIntConv partition) timeout
    return $ case err of
                RdKafkaRespErrNoError -> Right (cIntConv l, cIntConv h)
                e                     -> Left e

{#pointer *rd_kafka_timestamp_type_t as RdKafkaTimestampTypeTPtr foreign -> RdKafkaTimestampTypeT #}

instance Storable RdKafkaTimestampTypeT where
  sizeOf _    = {#sizeof rd_kafka_timestamp_type_t#}
  alignment _ = {#alignof rd_kafka_timestamp_type_t#}
  peek p      = cIntToEnum <$> peek (castPtr p)
  poke p x    = poke (castPtr p) (enumToCInt x)

{#fun rd_kafka_message_timestamp as rdKafkaReadTimestamp'
    {castPtr `Ptr RdKafkaMessageT', `RdKafkaTimestampTypeTPtr'} -> `CInt64T' cIntConv #}

-- This accessor reads only the borrowed message and writes the timestamp type.
-- It cannot block or call Haskell. Keep the owner alive through the copy.
{#fun unsafe rd_kafka_message_timestamp as ^
    {`RdKafkaMessageTPtr', `RdKafkaTimestampTypeTPtr'} -> `CInt64T' cIntConv #}

{#fun rd_kafka_offsets_for_times as rdKafkaOffsetsForTimes
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr', `Int'} -> `RdKafkaRespErrT' cIntToEnum #}

-- rd_kafka_conf
{#fun rd_kafka_conf_new as ^
    {} -> `RdKafkaConfTPtr' #}

foreign import ccall unsafe "rdkafka.h &rd_kafka_conf_destroy"
    rdKafkaConfDestroy :: FinalizerPtr RdKafkaConfT

{#fun rd_kafka_conf_dup as ^
    {`RdKafkaConfTPtr'} -> `RdKafkaConfTPtr' #}

{#fun rd_kafka_conf_set as ^
  {`RdKafkaConfTPtr', `String', `String', id `CCharBufPointer', cIntConv `CSize'}
  -> `RdKafkaConfResT' cIntToEnum #}

-- Borrowed, read-only configuration: the client owns it.
{#fun rd_kafka_conf as ^ {`RdKafkaTPtr'} -> `RdKafkaConfTPtr' #}

{#fun rd_kafka_conf_get as ^
  {`RdKafkaConfTPtr', `String', id `Ptr CChar', castPtr `Ptr CSize'}
  -> `RdKafkaConfResT' cIntToEnum #}

-- | Read the actual native request timeout, including defaults and overrides.
-- No configuration ownership is transferred by rd_kafka_conf().
rdKafkaSocketTimeout :: RdKafkaTPtr -> IO (Either String Int)
rdKafkaSocketTimeout kafka = withForeignPtr kafka $ \_ -> do
    conf <- rdKafkaConf kafka
    allocaBytes 32 $ \buffer -> alloca $ \size -> do
      poke size (32 :: CSize)
      result <- rdKafkaConfGet conf "socket.timeout.ms" buffer size
      required <- peek size
      if result /= RdKafkaConfOk || required > 32
        then pure (Left "could not read socket.timeout.ms from the native client")
        else do
          value <- peekCString buffer
          pure $ case (readMaybe value :: Maybe Integer) of
            Just milliseconds | milliseconds > 0 && milliseconds <= toInteger (maxBound :: CInt) -> Right (fromInteger milliseconds)
            _ -> Left "invalid socket.timeout.ms value from the native client"

newRdKafkaConfT :: IO RdKafkaConfTPtr
newRdKafkaConfT = mask_ $ do
    ret <- rdKafkaConfNew
    addForeignPtrFinalizer rdKafkaConfDestroy ret
    return ret

{#fun rd_kafka_conf_dump as ^
    {`RdKafkaConfTPtr', castPtr `CSizePtr'} -> `Ptr CString' id #}

{#fun rd_kafka_conf_dump_free as ^
    {id `Ptr CString', cIntConv `CSize'} -> `()' #}

{#fun rd_kafka_conf_properties_show as ^
    {`CFilePtr'} -> `()' #}

-- rd_kafka_topic_conf
{#fun rd_kafka_topic_conf_new as ^
    {} -> `RdKafkaTopicConfTPtr' #}

{#fun rd_kafka_topic_conf_dup as ^
    {`RdKafkaTopicConfTPtr'} -> `RdKafkaTopicConfTPtr' #}

foreign import ccall unsafe "rdkafka.h &rd_kafka_topic_conf_destroy"
    rdKafkaTopicConfDestroy :: FinalizerPtr RdKafkaTopicConfT

{#fun rd_kafka_topic_conf_set as ^
  {`RdKafkaTopicConfTPtr', `String', `String', id `CCharBufPointer', cIntConv `CSize'}
  -> `RdKafkaConfResT' cIntToEnum #}

newRdKafkaTopicConfT :: IO RdKafkaTopicConfTPtr
newRdKafkaTopicConfT = mask_ $ do
    ret <- rdKafkaTopicConfNew
    addForeignPtrFinalizer rdKafkaTopicConfDestroy ret
    return ret

{#fun rd_kafka_topic_conf_dump as ^
    {`RdKafkaTopicConfTPtr', castPtr `CSizePtr'} -> `Ptr CString' id #}

-- rd_kafka
{#fun rd_kafka_new as ^
    {enumToCInt `RdKafkaTypeT', `RdKafkaConfTPtr', id `CCharBufPointer', cIntConv `CSize'}
    -> `RdKafkaTPtr' #}

newRdKafkaT :: CallbackOwner -> RdKafkaTypeT -> RdKafkaConfTPtr -> IO (Either Text RdKafkaTPtr)
newRdKafkaT owner kafkaType confPtr = mask_ $
    allocaBytes nErrorBytes $ \charPtr -> do
        checkCallbackOwner owner
        duper <- rdKafkaConfDup confPtr
        ret <- rdKafkaNew kafkaType duper charPtr (fromIntegral nErrorBytes)
        withForeignPtr ret $ \realPtr ->
            if realPtr == nullPtr
              then do
                -- rd_kafka_new consumes its configuration only on success.
                withForeignPtr duper $ \duplicate -> {# call rd_kafka_conf_destroy #} duplicate
                releaseCallbackOwner owner
                Left <$> peekCText charPtr
              else do
                attachCallbackOwner owner
                -- Native shutdown may call Haskell. Keep every registration
                -- alive through its final callback, then release exactly once.
                Concurrent.addForeignPtrFinalizer ret $ mask_ $ do
                  {# call rd_kafka_destroy_flags #} realPtr 0x8
                  releaseCallbackOwner owner
                pure (Right ret)

{#fun rd_kafka_brokers_add as ^
    {`RdKafkaTPtr', `String'} -> `Int' #}

{#fun rd_kafka_set_log_level as ^
  {`RdKafkaTPtr', `Int'} -> `()' #}

-- | Query just the code on every consumer poll. On a healthy client
-- librdkafka only reads an atomic value. Leave the text for 'rdKafkaFatalError'.
rdKafkaFatalErrorCode :: RdKafkaTPtr -> IO RdKafkaRespErrT
rdKafkaFatalErrorCode k =
    withForeignPtr k $ \kPtr ->
        cIntToEnum <$> {# call rd_kafka_fatal_error as rdKafkaFatalErrorCodeRaw #} kPtr nullPtr 0

-- | Returns the error code and human readable description of the fatal error
-- that was previously raised on this client, or 'RdKafkaRespErrNoError' (and an
-- empty description) if no fatal error has been raised.
--
-- A fatal error permanently degrades the client and there is no recovery from
-- it other than destroying the instance. For the high-level consumer,
-- librdkafka additionally propagates the fact that a fatal error was raised as
-- a consumer error carrying the generic code @RD_KAFKA_RESP_ERR__FATAL@; this
-- call is how the /original/ cause behind that generic wrapper is recovered.
rdKafkaFatalError :: RdKafkaTPtr -> IO (RdKafkaRespErrT, Text)
rdKafkaFatalError k =
    allocaBytes nErrorBytes $ \charPtr -> do
        pokeByteOff charPtr 0 (0 :: CChar)
        code <- withForeignPtr k $ \kPtr ->
            {# call rd_kafka_fatal_error #} kPtr charPtr (fromIntegral nErrorBytes)
        description <- peekCText charPtr
        pure (cIntToEnum code, description)

-- rd_kafka consume

{#fun rd_kafka_consume_start as rdKafkaConsumeStartInternal
    {`RdKafkaTopicTPtr', cIntConv `CInt32T', cIntConv `CInt64T'} -> `Int' #}

rdKafkaConsumeStart :: RdKafkaTopicTPtr -> Int -> Int64 -> IO (Maybe String)
rdKafkaConsumeStart topicPtr partition offset = do
    i <- rdKafkaConsumeStartInternal topicPtr (fromIntegral partition) (fromIntegral offset)
    case i of
        -1 -> kafkaErrnoString >>= return . Just
        _ -> return Nothing
{#fun rd_kafka_consume_stop as rdKafkaConsumeStopInternal
    {`RdKafkaTopicTPtr', cIntConv `CInt32T'} -> `Int' #}

{#fun rd_kafka_seek as rdKafkaSeek
    {`RdKafkaTopicTPtr', `Int32', `Int64', `Int'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_consume as ^
  {`RdKafkaTopicTPtr', cIntConv `CInt32T', `Int'} -> `RdKafkaMessageTPtr' #}

{#fun rd_kafka_consume_batch as ^
  {`RdKafkaTopicTPtr', cIntConv `CInt32T', `Int', castPtr `Ptr (Ptr RdKafkaMessageT)', cIntConv `CSize'}
  -> `CSize' cIntConv #}

rdKafkaConsumeStop :: RdKafkaTopicTPtr -> Int -> IO (Maybe String)
rdKafkaConsumeStop topicPtr partition = do
    i <- rdKafkaConsumeStopInternal topicPtr (fromIntegral partition)
    case i of
        -1 -> kafkaErrnoString >>= return . Just
        _ -> return Nothing

{#fun rd_kafka_offset_store as rdKafkaOffsetStore
  {`RdKafkaTopicTPtr', cIntConv `CInt32T', cIntConv `CInt64T'}
  -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_offsets_store as rdKafkaOffsetsStore
  {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'}
  -> `RdKafkaRespErrT' cIntToEnum #}

-- rd_kafka produce

{#fun rd_kafka_produce as ^
    {`RdKafkaTopicTPtr', cIntConv `CInt32T', `Int', castPtr `Word8Ptr',
     cIntConv `CSize', castPtr `Word8Ptr', cIntConv `CSize', castPtr `Ptr ()'}
     -> `Int' #}

{#fun rd_kafka_produce_batch as ^
    {`RdKafkaTopicTPtr', cIntConv `CInt32T', `Int', `RdKafkaMessageTPtr', `Int'} -> `Int' #}

-- Serves delivery callbacks while it waits, so it must be a safe call.
{#fun rd_kafka_flush as ^
    {`RdKafkaTPtr', `Int'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_purge as ^
    {`RdKafkaTPtr', `Int'} -> `RdKafkaRespErrT' cIntToEnum #}

rdKafkaPurgeFQueue :: Int
rdKafkaPurgeFQueue = {#const RD_KAFKA_PURGE_F_QUEUE #}

rdKafkaPurgeFInflight :: Int
rdKafkaPurgeFInflight = {#const RD_KAFKA_PURGE_F_INFLIGHT #}

rdKafkaPurgeFNonBlocking :: Int
rdKafkaPurgeFNonBlocking = {#const RD_KAFKA_PURGE_F_NON_BLOCKING #}


-- rd_kafka_metadata

{#fun rd_kafka_metadata as rdKafkaMetadata'
   {`RdKafkaTPtr', boolToCInt `Bool', `RdKafkaTopicTPtr',
    alloca- `Ptr RdKafkaMetadataT' peekPtr*, `Int'}
   -> `RdKafkaRespErrT' cIntToEnum #}

foreign import ccall unsafe "rdkafka.h &rd_kafka_metadata_destroy"
    rdKafkaMetadataDestroy :: FinalizerPtr RdKafkaMetadataT

rdKafkaMetadata :: RdKafkaTPtr -> Bool -> Maybe RdKafkaTopicTPtr -> Int -> IO (Either RdKafkaRespErrT RdKafkaMetadataTPtr)
rdKafkaMetadata k allTopics mt timeout = do
    tptr <- maybe (newForeignPtr_ nullPtr) pure mt
    (err, res) <- rdKafkaMetadata' k allTopics tptr timeout
    case err of
        RdKafkaRespErrNoError -> Right <$> newForeignPtr rdKafkaMetadataDestroy res
        e -> return (Left e)

{#fun rd_kafka_poll as ^
    {`RdKafkaTPtr', `Int'} -> `Int' #}

{#fun rd_kafka_outq_len as ^
    {`RdKafkaTPtr'} -> `Int' #}

{#fun rd_kafka_dump as ^
    {`CFilePtr', `RdKafkaTPtr'} -> `()' #}

-- rd_kafka_topic
-- Copy the borrowed name before the message is released. Kafka topic names
-- are ASCII, so avoid building a String for every record. Keep the existing
-- foreign encoding for any other bytes supplied by a native client.
peekTopicName :: CString -> IO Text
peekTopicName ptr = do
    bytes <- BS.packCString ptr
    maybe (peekCText ptr) pure (Text.decodeASCII' bytes)

-- This accessor returns a field of the borrowed topic.
-- It cannot block or call Haskell. Keep the owner alive through the copy.
{#fun unsafe rd_kafka_topic_name as ^
    {`RdKafkaTopicTPtr'} -> `Text' peekTopicName* #}

{#fun rd_kafka_topic_new as ^
    {`RdKafkaTPtr', `String', `RdKafkaTopicConfTPtr'} -> `RdKafkaTopicTPtr' #}

{# fun rd_kafka_topic_destroy as ^
   {castPtr `Ptr RdKafkaTopicT'} -> `()' #}

destroyUnmanagedRdKafkaTopic :: RdKafkaTopicTPtr -> IO ()
destroyUnmanagedRdKafkaTopic ptr =
  withForeignPtr ptr rdKafkaTopicDestroy


newUnmanagedRdKafkaTopicT :: RdKafkaTPtr -> String -> Maybe RdKafkaTopicConfTPtr -> IO (Either String RdKafkaTopicTPtr)
newUnmanagedRdKafkaTopicT kafkaPtr topic topicConfPtr = mask_ $ do
    duper <- maybe (newForeignPtr_ nullPtr) rdKafkaTopicConfDup topicConfPtr
    ret <- rdKafkaTopicNew kafkaPtr topic duper
    withForeignPtr ret $ \realPtr ->
        if realPtr == nullPtr then kafkaErrnoString >>= return . Left
        else return $ Right ret

newRdKafkaTopicT :: RdKafkaTPtr -> String -> Maybe RdKafkaTopicConfTPtr -> IO (Either String RdKafkaTopicTPtr)
newRdKafkaTopicT kafkaPtr topic topicConfPtr = mask_ $ do
    res <- newUnmanagedRdKafkaTopicT kafkaPtr topic topicConfPtr
    _ <- traverse (\topicPtr -> withForeignPtr topicPtr $ \realPtr ->
      Concurrent.addForeignPtrFinalizer topicPtr $ do
        {# call rd_kafka_topic_destroy #} realPtr
        touchForeignPtr kafkaPtr) res
    return res

-------------------------------------------------------------------------------------------------
---- Errors

data RdKafkaErrorT
{#pointer *rd_kafka_error_t as RdKafkaErrorTPtr -> RdKafkaErrorT #}

{#fun rd_kafka_error_code as ^
    {`RdKafkaErrorTPtr'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_error_destroy as ^
    {`RdKafkaErrorTPtr'} -> `()' #}

-------------------------------------------------------------------------------------------------
---- Security

{#fun rd_kafka_sasl_set_credentials as rdKafkaSaslSetCredentials'
    {`RdKafkaTPtr', `String', `String'} -> `RdKafkaErrorTPtr' #}

-- | Replace the SASL username and password used for future authentications.
-- A NULL error object means success; a non-NULL one is destroyed after its
-- code is read.
rdKafkaSaslSetCredentials :: RdKafkaTPtr -> String -> String -> IO RdKafkaRespErrT
rdKafkaSaslSetCredentials k username password = mask_ $ do
    err <- rdKafkaSaslSetCredentials' k username password
    if err == nullPtr
        then pure RdKafkaRespErrNoError
        else rdKafkaErrorCode err `finally` rdKafkaErrorDestroy err
-------------------------------------------------------------------------------------------------
---- Headers

data RdKafkaHeadersT
{#pointer *rd_kafka_headers_t as RdKafkaHeadersTPtr -> RdKafkaHeadersT #}

{#fun rd_kafka_header_get_all as ^
    {`RdKafkaHeadersTPtr', cIntConv `CSize', castPtr `Ptr CString', castPtr `Ptr Word8Ptr', castPtr `CSizePtr'} -> `RdKafkaRespErrT' cIntToEnum #}

{#fun rd_kafka_message_headers as ^
    {castPtr `Ptr RdKafkaMessageT', alloca- `RdKafkaHeadersTPtr' peekPtr*} -> `RdKafkaRespErrT' cIntToEnum #}

--- Produceva api

{#enum rd_kafka_vtype_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaVtypeT
deriving stock instance Eq RdKafkaVtypeT

data RdKafkaVuT
    = Topic'RdKafkaVu CString
    | TopicHandle'RdKafkaVu (Ptr RdKafkaTopicT)
    | Partition'RdKafkaVu CInt32T
    | Value'RdKafkaVu Word8Ptr CSize
    | Key'RdKafkaVu Word8Ptr CSize
    | MsgFlags'RdKafkaVu CInt
    | Timestamp'RdKafkaVu CInt64T
    | Opaque'RdKafkaVu (Ptr ())
    | Header'RdKafkaVu CString Word8Ptr CSize
    | Headers'RdKafkaVu (Ptr RdKafkaHeadersT) -- The message object will assume ownership of the headers (unless produceva() fails)
    | End'RdKafkaVu

{#pointer *rd_kafka_vu_t as RdKafkaVuTPtr foreign -> RdKafkaVuT #}

instance Storable RdKafkaVuT where
    alignment _ = {#alignof rd_kafka_vu_t #}
    sizeOf _ = {#sizeof rd_kafka_vu_t #}
    peek p = {#get rd_kafka_vu_t->vtype #} p >>= \a -> case cIntToEnum a of
        RdKafkaVtypeEnd -> return End'RdKafkaVu
        RdKafkaVtypeTopic ->     Topic'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.cstr #} p)
        RdKafkaVtypeMsgflags ->  MsgFlags'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.i #} p)
        RdKafkaVtypeTimestamp -> Timestamp'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.i64 #} p)
        RdKafkaVtypePartition -> Partition'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.i32 #} p)
        RdKafkaVtypeHeaders ->   Headers'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.headers #} p)
        RdKafkaVtypeValue   -> do
            nm <- liftM castPtr ({#get rd_kafka_vu_t->u.mem.ptr #} p)
            sz <- ({#get rd_kafka_vu_t->u.mem.size #} p)
            return $ Value'RdKafkaVu nm (cIntConv sz)
        RdKafkaVtypeKey   -> do
            nm <- liftM castPtr ({#get rd_kafka_vu_t->u.mem.ptr #} p)
            sz <- ({#get rd_kafka_vu_t->u.mem.size #} p)
            return $ Key'RdKafkaVu nm (cIntConv sz)
        RdKafkaVtypeRkt   -> TopicHandle'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.rkt #} p)
        RdKafkaVtypeOpaque -> Opaque'RdKafkaVu <$> ({#get rd_kafka_vu_t->u.ptr #} p)
        RdKafkaVtypeHeader -> do
            nm <- ({#get rd_kafka_vu_t->u.header.name #} p)
            val' <- liftM castPtr ({#get rd_kafka_vu_t->u.header.val #} p)
            sz <- ({#get rd_kafka_vu_t->u.header.size #} p)
            return $ Header'RdKafkaVu nm val' (cIntConv sz)
    poke p End'RdKafkaVu =
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeEnd)
    poke p (Topic'RdKafkaVu str) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeTopic)
        {#set rd_kafka_vu_t.u.cstr #} p str
    poke p (Timestamp'RdKafkaVu tms) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeTimestamp)
        {#set rd_kafka_vu_t.u.i64 #} p tms
    poke p (Partition'RdKafkaVu prt) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypePartition)
        {#set rd_kafka_vu_t.u.i32 #} p prt
    poke p (MsgFlags'RdKafkaVu flags) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeMsgflags)
        {#set rd_kafka_vu_t.u.i #} p flags
    poke p (Headers'RdKafkaVu headers) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeHeaders)
        {#set rd_kafka_vu_t.u.headers #} p headers
    poke p (TopicHandle'RdKafkaVu tphandle) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeRkt)
        {#set rd_kafka_vu_t.u.rkt #} p tphandle
    poke p (Value'RdKafkaVu pl sz) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeValue)
        {#set rd_kafka_vu_t.u.mem.size #} p (cIntConv sz)
        {#set rd_kafka_vu_t.u.mem.ptr #} p (castPtr pl)
    poke p (Key'RdKafkaVu pl sz) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeKey)
        {#set rd_kafka_vu_t.u.mem.size #} p (cIntConv sz)
        {#set rd_kafka_vu_t.u.mem.ptr #} p (castPtr pl)
    poke p (Opaque'RdKafkaVu ptr') = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeOpaque)
        {#set rd_kafka_vu_t.u.ptr #} p ptr'
    poke p (Header'RdKafkaVu nm val' sz) = do
        {#set rd_kafka_vu_t.vtype #} p (enumToCInt RdKafkaVtypeHeader)
        {#set rd_kafka_vu_t.u.header.size #} p (cIntConv sz)
        {#set rd_kafka_vu_t.u.header.name #} p nm
        {#set rd_kafka_vu_t.u.header.val #} p (castPtr val')

{#fun rd_kafka_produceva as rdKafkaMessageProduceVa'
    {`RdKafkaTPtr', `RdKafkaVuTPtr', `CLong'} -> `RdKafkaErrorTPtr' #}

rdKafkaMessageProduceVa :: RdKafkaTPtr -> [RdKafkaVuT] -> IO RdKafkaErrorTPtr
rdKafkaMessageProduceVa kafkaPtr vts = withArrayLen vts $ \i arrPtr -> do
    fptr <- newForeignPtr_ arrPtr
    rdKafkaMessageProduceVa' kafkaPtr fptr (cIntConv i)

--- Transactional api

{#fun rd_kafka_init_transactions as rdKafkaInitTransactions
    {`RdKafkaTPtr', `Int'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_begin_transaction as rdKafkaBeginTransaction
    {`RdKafkaTPtr'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_send_offsets_to_transaction as rdKafkaSendOffsetsToTransaction'
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr', `Ptr ()', `Int' } -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_commit_transaction as rdKafkaCommitTransaction
    {`RdKafkaTPtr', `Int'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_abort_transaction as rdKafkaAbortTransaction
    {`RdKafkaTPtr', `Int'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_incremental_assign as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_incremental_unassign as ^
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr'}
    -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_consumer_group_metadata as rdKafkaConsumerGroupMetadata
    {`RdKafkaTPtr'} -> `Ptr ()' #}

{#fun rd_kafka_consumer_group_metadata_destroy as rdKafkaConsumerGroupMetadataDestroy
    {`Ptr ()'} -> `()' #}

{#fun rd_kafka_seek_partitions as rdKafkaSeekPartitions
    {`RdKafkaTPtr', `RdKafkaTopicPartitionListTPtr', `Int'} -> `RdKafkaErrorTPtr' #}

{#fun rd_kafka_consumer_group_metadata_group_id as metadataGroup
    {`Ptr ()'} -> `CString' id #}

{#fun rd_kafka_consumer_group_metadata_member_id as metadataMember
    {`Ptr ()'} -> `CString' id #}

{#fun rd_kafka_consumer_group_metadata_group_instance_id as metadataInstance
    {`Ptr ()'} -> `CString' id #}

{#fun rd_kafka_consumer_group_metadata_generation_id as metadataGeneration
    {`Ptr ()'} -> `Int32' cIntConv #}

{#fun rd_kafka_consumer_group_metadata_new_with_genid as newGroupMetadata
    {`CString', cIntConv `Int32', `CString', `CString'} -> `Ptr ()' #}

-- Keep the exact bytes, including non-ASCII group IDs, independently of
-- native lifetime and locale. The native serialization reader rejects them.
data GroupMetadata = GroupMetadata !ByteString !Int32 !ByteString !(Maybe ByteString)

withGroupMetadata :: IO (Ptr ()) -> a -> (Ptr () -> IO a) -> IO a
withGroupMetadata acquire missing use =
    bracket acquire release $ \ptr -> if ptr == nullPtr then pure missing else use ptr
  where
    release ptr | ptr == nullPtr = pure ()
                | otherwise = rdKafkaConsumerGroupMetadataDestroy ptr

captureGroupMetadata :: RdKafkaTPtr -> IO (Maybe GroupMetadata)
captureGroupMetadata client =
    withGroupMetadata (rdKafkaConsumerGroupMetadata client) Nothing $ \ptr -> do
        group <- metadataGroup ptr >>= copy
        member <- metadataMember ptr >>= copy
        instanceId <- metadataInstance ptr >>= copy
        generation <- metadataGeneration ptr
        pure $ case (group, member) of
            (Just g, Just m) | generation > 0 && not (BS.null g || BS.null m) ->
                Just (GroupMetadata g generation m instanceId)
            _ -> Nothing
  where
    copy str | str == nullPtr = pure Nothing
             | otherwise = Just <$> BS.packCString str

restoreGroupMetadata :: GroupMetadata -> IO (Ptr ())
restoreGroupMetadata (GroupMetadata group generation member instanceId) =
    BS.useAsCString group $ \g -> BS.useAsCString member $ \m ->
        maybe ($ nullPtr) BS.useAsCString instanceId (newGroupMetadata g generation m)

{#fun rd_kafka_error_is_fatal as rdKafkaErrorIsFatal'
    {`RdKafkaErrorTPtr'} -> `CInt' #}

{#fun rd_kafka_error_is_retriable as rdKafkaErrorIsRetriable'
    {`RdKafkaErrorTPtr'} -> `CInt' #}

{#fun rd_kafka_error_txn_requires_abort as rdKafkaErrorTxnRequiresAbort'
    {`RdKafkaErrorTPtr'} -> `CInt' #}

rdKafkaErrorIsFatal :: RdKafkaErrorTPtr -> IO Bool
rdKafkaErrorIsFatal ptr = boolFromCInt <$> rdKafkaErrorIsFatal' ptr

rdKafkaErrorIsRetriable :: RdKafkaErrorTPtr -> IO Bool
rdKafkaErrorIsRetriable ptr = boolFromCInt <$> rdKafkaErrorIsRetriable' ptr

rdKafkaErrorTxnRequiresAbort :: RdKafkaErrorTPtr -> IO Bool
rdKafkaErrorTxnRequiresAbort ptr = boolFromCInt <$> rdKafkaErrorTxnRequiresAbort' ptr

-- Topics
{#enum rd_kafka_admin_op_t as ^ {underscoreToCase} #}
deriving stock instance Show RdKafkaAdminOpT
deriving stock instance Eq RdKafkaAdminOpT

data RdKafkaTopicResultT
{#pointer *rd_kafka_topic_result_t as RdKafkaTopicResultTPtr foreign -> RdKafkaTopicResultT#}

data RdKafkaAdminOptionsT
{#pointer *rd_kafka_AdminOptions_t as RdKafkaAdminOptionsTPtr foreign -> RdKafkaAdminOptionsT #}

{#fun rd_kafka_AdminOptions_new as ^
    {`RdKafkaTPtr', enumToCInt `RdKafkaAdminOpT'} -> `RdKafkaAdminOptionsTPtr' #}

data RdKafkaNewTopicT
{#pointer *rd_kafka_NewTopic_t as RdKafkaNewTopicTPtr foreign -> RdKafkaNewTopicT #}

{#fun rd_kafka_NewTopic_new as ^ {`String', `Int', `Int', id `Ptr CChar', cIntConv `CSize'} -> `RdKafkaNewTopicTPtr' #}

foreign import ccall unsafe "rdkafka.h &rd_kafka_AdminOptions_destroy" -- prevent memory leak
    finalRdKafkaAdminOptionsDestroy :: FinalizerPtr RdKafkaAdminOptionsT

{#fun rd_kafka_NewTopic_set_config as ^
  {`RdKafkaNewTopicTPtr', `String', `String'} -> `Either RdKafkaRespErrT ()' cIntToRespEither #}

newRdKAdminOptions :: RdKafkaTPtr -> RdKafkaAdminOpT -> IO RdKafkaAdminOptionsTPtr
newRdKAdminOptions kafkaPtr opt = do
  res <- rdKafkaAdminOptionsNew kafkaPtr opt
  addForeignPtrFinalizer finalRdKafkaAdminOptionsDestroy res
  pure res

rdKafkaNewTopicDestroy :: RdKafkaNewTopicTPtr -> IO () -- prevent memory leak
rdKafkaNewTopicDestroy tPtr = do
  withForeignPtr tPtr {#call rd_kafka_NewTopic_destroy#}

foreign import ccall "&rd_kafka_NewTopic_destroy"
  rdKafkaNewTopicDestroyFinalizer :: FinalizerPtr RdKafkaNewTopicT

data RdKafkaCreateTopicsResultT
{#pointer *rd_kafka_CreateTopics_result_t as RdKafkaCreateTopicsResultTPtr foreign -> RdKafkaCreateTopicsResultT #}

newRdKafkaNewTopic :: String -> Int -> Int -> IO (Either String RdKafkaNewTopicTPtr)
newRdKafkaNewTopic topicName topicPartitions topicReplicationFactor = do
  allocaBytes nErrorBytes $ \ptr -> do
    res <- rdKafkaNewTopicNew topicName topicPartitions topicReplicationFactor ptr (fromIntegral nErrorBytes)
    withForeignPtr res $ \realPtr -> do
      if realPtr == nullPtr
        then peekCString ptr >>= pure . Left
        else addForeignPtrFinalizer rdKafkaNewTopicDestroyFinalizer res >> pure (Right res)

newRdKafkaNewTopicUnsafe :: String -> Int -> Int -> IO (Either String RdKafkaNewTopicTPtr)
newRdKafkaNewTopicUnsafe topicName topicPartition topicReplicationFactor = do
  allocaBytes nErrorBytes $ \ptr -> do
    res <- rdKafkaNewTopicNew topicName topicPartition topicReplicationFactor ptr (fromIntegral nErrorBytes)
    withForeignPtr res $ \realPtr -> do
      if realPtr == nullPtr
        then peekCString ptr >>= pure . Left
        else pure (Right res)

rdKafkaEventCreateTopicsResult :: RdKafkaEventTPtr -> IO (Maybe RdKafkaCreateTopicsResultTPtr)
rdKafkaEventCreateTopicsResult evtPtr =
  withForeignPtr evtPtr $ \evtPtr' -> do
    res <- {#call rd_kafka_event_CreateTopics_result#} (castPtr evtPtr')
    if (res == nullPtr)
      then pure Nothing
      else Just <$> newForeignPtr_ (castPtr res)

rdKafkaCreateTopicsResultTopics :: RdKafkaCreateTopicsResultTPtr
                                -> IO [Either (String, RdKafkaRespErrT, String) String]
rdKafkaCreateTopicsResultTopics tRes =
  withForeignPtr tRes $ \tRes' ->
    alloca $ \sPtr -> do
      res <- {#call rd_kafka_CreateTopics_result_topics#} (castPtr tRes') sPtr
      size <- peekIntConv sPtr
      arr <- peekArray size res
      traverse unpackRdKafkaTopicResult arr

-- | Unpacks raw result into
-- 'Either (topicName, errorType, errorMsg) topicName'
unpackRdKafkaTopicResult :: Ptr RdKafkaTopicResultT
                         -> IO (Either (String, RdKafkaRespErrT, String) String)
unpackRdKafkaTopicResult resPtr = do
  name <- {#call rd_kafka_topic_result_name#} resPtr >>= peekCString
  err <- {#call rd_kafka_topic_result_error#} resPtr
  case cIntToEnum err of
    RdKafkaRespErrNoError -> pure $ Right name
    respErr -> do
      errMsg <- {#call rd_kafka_topic_result_error_string#} resPtr >>= peekCString
      pure $ Left (name, respErr, errMsg)

--- Create topic
rdKafkaCreateTopic :: RdKafkaTPtr
                    -> RdKafkaNewTopicTPtr
                    -> RdKafkaAdminOptionsTPtr
                    -> RdKafkaQueueTPtr
                    -> IO ()
rdKafkaCreateTopic kafkaPtr topic opts queue = do
  let topics = [topic]
  withForeignPtrs kafkaPtr opts queue $ \kPtr oPtr qPtr ->
    withForeignPtrsArrayLen topics $ \tLen tPtr -> do
      {#call rd_kafka_CreateTopics#} kPtr tPtr (fromIntegral tLen) oPtr qPtr

--- Delete topic
foreign import ccall unsafe "rdkafka.h &rd_kafka_DeleteTopic_destroy"
    rdKafkaDeleteTopicDestroy :: FinalizerPtr RdKafkaDeleteTopicT

data RdKafkaDeleteTopicT
{#pointer *rd_kafka_DeleteTopic_t as RdKafkaDeleteTopicTPtr foreign -> RdKafkaDeleteTopicT #}

data RdKafkaDeleteTopicsResultT
{#pointer *rd_kafka_DeleteTopics_result_t as RdKafkaDeleteTopicsResultTPtr foreign -> RdKafkaDeleteTopicsResultT #}

newRdKafkaDeleteTopic :: String -> IO (Either String RdKafkaDeleteTopicTPtr)
newRdKafkaDeleteTopic topicNameStr =
  withCString topicNameStr $ \topicNameStrPtr -> do
    res <- {#call rd_kafka_DeleteTopic_new#} topicNameStrPtr
    if (res == nullPtr)
      then return $ Left $ "Something went wrong while deleting topic " ++ topicNameStr
      else Right <$> newForeignPtr rdKafkaDeleteTopicDestroy res

rdKafkaEventDeleteTopicsResult :: RdKafkaEventTPtr -> IO (Maybe RdKafkaDeleteTopicsResultTPtr)
rdKafkaEventDeleteTopicsResult evtPtr =
  withForeignPtr evtPtr $ \evtPtr' -> do
    res <- {#call rd_kafka_event_DeleteTopics_result#} (castPtr evtPtr')
    if (res == nullPtr)
      then pure Nothing
      else Just <$> newForeignPtr_ (castPtr res)

rdKafkaDeleteTopics :: RdKafkaTPtr
                    -> [RdKafkaDeleteTopicTPtr]
                    -> RdKafkaAdminOptionsTPtr
                    -> RdKafkaQueueTPtr
                    -> IO ()
rdKafkaDeleteTopics kafkaPtr topics opts queue = do
  withForeignPtrs kafkaPtr opts queue $ \kPtr oPtr qPtr ->
    withForeignPtrsArrayLen topics $ \tLen tPtr -> do
      {#call rd_kafka_DeleteTopics#} kPtr tPtr (fromIntegral tLen) oPtr qPtr

rdKafkaDeleteTopicsResultTopics :: RdKafkaDeleteTopicsResultTPtr
                                -> IO [Either (String, RdKafkaRespErrT, String) String]
rdKafkaDeleteTopicsResultTopics tRes =
  withForeignPtr tRes $ \tRes' ->
    alloca $ \sPtr -> do
      res <- {#call rd_kafka_DeleteTopics_result_topics#} (castPtr tRes') sPtr
      size <- peekIntConv sPtr
      arr <- peekArray size res
      traverse unpackRdKafkaTopicResult arr

-- Marshall / Unmarshall
enumToCInt :: Enum a => a -> CInt
enumToCInt = fromIntegral . fromEnum
{-# INLINE enumToCInt #-}

cIntToEnum :: Enum a => CInt -> a
cIntToEnum = toEnum . fromIntegral
{-# INLINE cIntToEnum #-}

cIntConv :: (Integral a, Num b) =>  a -> b
cIntConv = fromIntegral
{-# INLINE cIntConv #-}

cIntToRespEither :: CInt -> Either RdKafkaRespErrT ()
cIntToRespEither err =
  case cIntToEnum err of
    RdKafkaRespErrNoError -> Right ()
    respErr -> Left respErr
{-# INLINE cIntToRespEither #-}

boolToCInt :: Bool -> CInt
boolToCInt True = CInt 1
boolToCInt False = CInt 0
{-# INLINE boolToCInt #-}

boolFromCInt :: CInt -> Bool
boolFromCInt (CInt 0) = False
boolFromCInt (CInt _) = True
{-# INLINE boolFromCInt #-}

peekIntConv :: (Storable a, Integral a, Integral b) => Ptr a -> IO b
peekIntConv = liftM fromIntegral . peek

peekInt64Conv :: (Storable a, Integral a) =>  Ptr a -> IO Int64
peekInt64Conv  = liftM cIntConv . peek
{-# INLINE peekInt64Conv #-}

peekPtr :: Ptr a -> IO (Ptr b)
peekPtr = peek . castPtr
{-# INLINE peekPtr #-}

-- Borrow the caller's handle through an owned duplicate. fdopen takes the
-- duplicate descriptor only on success; fclose flushes and releases it.
foreign import ccall safe "fdopen" fdopen :: Fd -> CString -> IO (Ptr CFile)
foreign import ccall safe "fclose" fclose :: Ptr CFile -> IO CInt

withCFile :: Handle -> String -> (CFilePtr -> IO a) -> IO a
withCFile handle mode = bracket acquire (throwErrnoIfMinus1_ "fclose" . fclose)
  where
    acquire = bracketOnError (hDuplicate handle) hClose $ \duplicate ->
      bracketOnError (handleToFd duplicate) closeFd $ \fd ->
        withCString mode $ \modeString -> throwErrnoIfNull "fdopen" (fdopen fd modeString)


withForeignPtrs :: ForeignPtr kafkaPtr
                -> ForeignPtr optPtr
                -> ForeignPtr queuePtr
                -> (Ptr kafkaPtr -> Ptr optPtr -> Ptr queuePtr -> IO x)
                -> IO x
withForeignPtrs kafkaPtr optPtr queuePtr f =
  withForeignPtr kafkaPtr $ \kafkaPtr' ->
    withForeignPtr optPtr $ \optPtr' ->
      withForeignPtr queuePtr $ \queuePtr' -> f kafkaPtr' optPtr' queuePtr'

withForeignPtrsArrayLen :: [ForeignPtr a] 
                        -> (Int -> Ptr (Ptr a) -> IO b)
                        -> IO b
withForeignPtrsArrayLen as f =
  let withForeignPtrsList [] g = g []
      withForeignPtrsList (x:xs) g =
        withForeignPtr x $ \x' ->
          withForeignPtrsList xs $ \xs' ->
            g (x' : xs')
  in withForeignPtrsList as $ \ptrs ->
       withArrayLen ptrs $ \llen pptrs -> f llen pptrs
