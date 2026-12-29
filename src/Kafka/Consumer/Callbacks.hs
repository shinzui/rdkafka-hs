{-# LANGUAGE BangPatterns #-}

module Kafka.Consumer.Callbacks
  ( rebalanceCallback,
    offsetCommitCallback,
    forwardPartitionsToMessageQueue,
    module X,
  )
where

import Control.Arrow ((&&&))
import Control.Exception (SomeException, bracket, mask_, throwIO, try)
import Control.Monad (filterM, forM_, unless, void)
import Foreign.ForeignPtr (finalizeForeignPtr, newForeignPtr_, withForeignPtr)
import Foreign.Ptr (nullPtr)
import Kafka.Callbacks as X
import Kafka.Consumer.Convert (fromNativeTopicPartitionList', fromNativeTopicPartitionList'')
import Kafka.Consumer.Types (KafkaConsumer (..), RebalanceEvent (..), TopicPartition (..))
import Kafka.Internal.CallbackOwner (containCallbackException)
import Kafka.Internal.Membership qualified as Membership
import Kafka.Internal.RdKafka
import Kafka.Internal.Setup (Callback (..), HasKafka (..), HasKafkaConf (..), Kafka (..), KafkaConf (..), forgetPendingPartitions, getRdMsgQueue, resetPendingMessages)
import Kafka.Internal.Shared (rdKafkaErrorToEither)
import Kafka.Types (KafkaError (..), PartitionId (..), TopicName (..))

import Data.Set qualified as Set
import Data.Text qualified as Text

-- | Observe assignment and revocation before and after the native action.
-- If async queue routing fails, native assignment may still have succeeded.
-- The callback boundary reports the exception without a 'RebalanceAssign'
-- event. Delivery is then unsafe. Retire the consumer outside the callback.
-- Never destroy a consumer from within a callback.
rebalanceCallback :: (KafkaConsumer -> RebalanceEvent -> IO ()) -> Callback
rebalanceCallback callback =
  Callback $ \kc@KafkaConf {kcfgKafkaConfPtr = con} -> rdKafkaConfSetRebalanceCb (kcfgCallbackOwner kc) con (realCb kc)
  where
    realCb kc k err pl = do
      k' <- newForeignPtr_ k
      pls <- newForeignPtr_ pl
      setRebalanceCallback callback (KafkaConsumer (Kafka k') kc) (KafkaResponseError err) pls

-- | Sets a callback that is called when rebalance is needed.
--
-- The results of automatic or manual offset commits will be scheduled
-- for this callback and is served by 'Kafka.Consumer.pollMessage'.
--
-- If no partitions had valid offsets to commit this callback will be called
-- with 'KafkaResponseError' 'RdKafkaRespErrNoOffset' which is not to be considered
-- an error.
offsetCommitCallback :: (KafkaConsumer -> KafkaError -> [TopicPartition] -> IO ()) -> Callback
offsetCommitCallback callback =
  Callback $ \kc@KafkaConf {kcfgKafkaConfPtr = conf} -> rdKafkaConfSetOffsetCommitCb (kcfgCallbackOwner kc) conf (realCb kc)
  where
    realCb kc k err pl = do
      k' <- newForeignPtr_ k
      pls <- fromNativeTopicPartitionList' pl
      callback (KafkaConsumer (Kafka k') kc) (KafkaResponseError err) pls

-------------------------------------------------------------------------------

-- | In 'Kafka.Consumer.ConsumerProperties.CallbackPollModeAsync', forward each
-- partition's queue to the consumer's message queue, which 'Kafka.Consumer.pollMessage'
-- reads; without this, records stay on librdkafka's consumer queue, where the
-- background callback-poll loop discards them. Does nothing in sync mode.
--
-- The forwarding outlives the partition-queue reference, which is released
-- here rather than left to the garbage collector. Manual assignment tolerates
-- unavailable queues and repeats the forward after outstanding fetch stops.
forwardPartitionsToMessageQueue :: KafkaConsumer -> [(TopicName, PartitionId)] -> IO ()
forwardPartitionsToMessageQueue k = void . routePartitions k

-- A missing queue must not prevent attempts for the remaining partitions.
routePartitions :: KafkaConsumer -> [(TopicName, PartitionId)] -> IO [(TopicName, PartitionId)]
routePartitions k ps =
  getRdMsgQueue k >>= \case
    Nothing -> pure []
    Just queue -> filterM (\(t, p) -> not <$> redirectPartitionQueue (getKafka k) t p queue) ps

redirectPartitionQueue :: Kafka -> TopicName -> PartitionId -> RdKafkaQueueTPtr -> IO Bool
redirectPartitionQueue (Kafka k) (TopicName t) (PartitionId p) q = withForeignPtr k $ \_ -> do
  bracket (rdKafkaQueueGetPartition k (Text.unpack t) p) (mapM_ finalizeForeignPtr) $ \case
    Nothing -> pure False
    Just pq -> rdKafkaQueueForward pq q >> pure True

setRebalanceCallback ::
  (KafkaConsumer -> RebalanceEvent -> IO ()) ->
  KafkaConsumer ->
  KafkaError ->
  RdKafkaTopicPartitionListTPtr ->
  IO ()
setRebalanceCallback f k e pls = do
  let reader = kcfgReader (getKafkaConf k)
  ticket <- Membership.beginChange reader (e == KafkaResponseError RdKafkaRespErrAssignPartitions)
  ps <- fromNativeTopicPartitionList'' pls
  let assignment = (tpTopicName &&& tpPartition) <$> ps
  let (Kafka kptr) = getKafka k

  case e of
    KafkaResponseError RdKafkaRespErrAssignPartitions -> do
      containCallbackException $ f k (RebalanceBeforeAssign assignment)
      protocol <- rdKafkaRebalanceProtocol kptr
      mask_ $ do
        -- Route before fetch start. An application pause/resume can race
        -- librdkafka's versioned fetch operations and leave a partition idle.
        -- Even on routing failure the group requires the original assignment
        -- (including an empty cooperative addition). Native errors take priority.
        routing <- try @SomeException (routePartitions k assignment)
        if protocol == "COOPERATIVE"
          then checkRebalanceError (rdKafkaIncrementalAssign kptr pls) >> forgetPendingPartitions (getKafkaConf k) (Set.fromList assignment)
          else checkRebalanceCode (rdKafkaAssign kptr pls) >> resetPendingMessages (getKafkaConf k)
        missing <- either throwIO pure routing
        unless (null missing) (throwIO (KafkaResponseError RdKafkaRespErrState))

      forM_ ticket $ \number -> captureGroupMetadata kptr >>= Membership.publish reader number
      containCallbackException $ f k (RebalanceAssign assignment)
    KafkaResponseError RdKafkaRespErrRevokePartitions -> do
      containCallbackException $ f k (RebalanceBeforeRevoke assignment)
      protocol <- rdKafkaRebalanceProtocol kptr
      mask_ $
        if protocol == "COOPERATIVE"
          then checkRebalanceError (rdKafkaIncrementalUnassign kptr pls) >> forgetPendingPartitions (getKafkaConf k) (Set.fromList assignment)
          else checkRebalanceCode (newForeignPtr_ nullPtr >>= rdKafkaAssign kptr) >> resetPendingMessages (getKafkaConf k)
      containCallbackException $ f k (RebalanceRevoke assignment)
    x -> mask_ $ do
      -- Native arbitrary rebalance failures require an explicit unassignment.
      -- Publish no success event and preserve state if the reset itself fails.
      checkRebalanceCode (newForeignPtr_ nullPtr >>= rdKafkaAssign kptr)
      resetPendingMessages (getKafkaConf k)
      throwIO x

-- The outer native callback boundary contains and reports these exceptions.
-- Do not publish an after-assignment/revocation event when the native action
-- failed, and do not let an owned error escape its decoding scope.
checkRebalanceError :: IO RdKafkaErrorTPtr -> IO ()
checkRebalanceError acquire = bracket acquire rdKafkaErrorDestroy $ \pointer ->
  checkRebalanceCode (rdKafkaErrorCode pointer)

checkRebalanceCode :: IO RdKafkaRespErrT -> IO ()
checkRebalanceCode action = action >>= either throwIO pure . rdKafkaErrorToEither
