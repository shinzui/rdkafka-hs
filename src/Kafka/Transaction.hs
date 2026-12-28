-- |
-- Kafka transactional producers and assignment-aware offset sends.
module Kafka.Transaction
  ( initTransactions,
    beginTransaction,
    commitTransaction,
    abortTransaction,
    commitOffsetMessageTransaction,
    TransactionRecord,
    pollTransactionBatch,
    transactionRecord,
    commitTransactionRecordOffset,
    TxError,
    getKafkaError,
    kafkaErrorIsFatal,
    kafkaErrorIsRetriable,
    kafkaErrorTxnRequiresAbort,
  )
where

import Control.Exception (bracket, evaluate)
import Control.Monad.IO.Class (MonadIO (liftIO))
import Data.IORef (readIORef)
import Foreign.ForeignPtr (finalizeForeignPtr)
import Kafka.Consumer
import Kafka.Consumer.Convert (toNativeTopicPartitionList, topicPartitionFromMessageForCommit)
import Kafka.Internal.ConsumerBatch (Batch (Transactional), TransactionRecord (..), pollBatch, transactionRecord)
import Kafka.Internal.Membership (Authorization (..), Evidence (..), Origin (..), authorize, current)
import Kafka.Internal.RdKafka (RdKafkaErrorTPtr, rdKafkaAbortTransaction, rdKafkaBeginTransaction, rdKafkaCommitTransaction, rdKafkaConsumerGroupMetadata, rdKafkaErrorCode, rdKafkaErrorDestroy, rdKafkaErrorIsFatal, rdKafkaErrorIsRetriable, rdKafkaErrorTxnRequiresAbort, rdKafkaInitTransactions, rdKafkaSendOffsetsToTransaction', restoreGroupMetadata, withGroupMetadata)
import Kafka.Internal.Setup (getKafkaConf, getRdKafka, kcfgReader)
import Kafka.Producer
import Kafka.Producer.Convert (handleProduceErrT)

-------------------------------------------------------------------------------------
-- Tx API

data TxError = TxError
  { txErrorKafka :: !KafkaError,
    txErrorFatal :: !Bool,
    txErrorRetriable :: !Bool,
    txErrorTxnReqAbort :: !Bool
  }

-- | Initialises Kafka for transactions
initTransactions ::
  (MonadIO m) =>
  KafkaProducer ->
  Timeout ->
  m (Maybe KafkaError)
initTransactions p (Timeout to) =
  liftIO $ bracket (rdKafkaInitTransactions (getRdKafka p) to) rdKafkaErrorDestroy decodeError

-- | Begins a new transaction
beginTransaction ::
  (MonadIO m) =>
  KafkaProducer ->
  m (Maybe KafkaError)
beginTransaction p =
  liftIO $ bracket (rdKafkaBeginTransaction (getRdKafka p)) rdKafkaErrorDestroy decodeError

-- | Commits an existing transaction
-- Pre-condition: there exists an open transaction, created with beginTransaction
commitTransaction ::
  (MonadIO m) =>
  KafkaProducer ->
  Timeout ->
  m (Maybe TxError)
commitTransaction p (Timeout to) = liftIO $ bracket (rdKafkaCommitTransaction (getRdKafka p) to) rdKafkaErrorDestroy toTxError

-- | Aborts an existing transaction
-- Pre-condition: there exists an open transaction, created with beginTransaction
abortTransaction ::
  (MonadIO m) =>
  KafkaProducer ->
  Timeout ->
  m (Maybe KafkaError)
abortTransaction p (Timeout to) =
  liftIO $ bracket (rdKafkaAbortTransaction (getRdKafka p) to) rdKafkaErrorDestroy decodeError

-- | Stage the next offset for this record's partition in an open transaction.
-- Always pass the original reading consumer. A plain record cannot prove its
-- origin. An async subscriber that has delivered records cannot safely stage
-- plain offsets after a rebalance, even after fresh polls. Abort, discard
-- buffered work and recreate the consumer in the same group to resume.
-- For manual or synchronous consumers serialize polls and sends, and discard
-- revoked work. Serialize teardown with sends in every mode.
commitOffsetMessageTransaction ::
  (MonadIO m) => KafkaProducer -> KafkaConsumer -> ConsumerRecord k v -> Timeout -> m (Maybe TxError)
commitOffsetMessageTransaction p c = sendOffset p c Plain

-- | Like 'pollMessageBatch', for an asynchronous group subscription only.
-- Each record shares the assignment's copied membership. An idle poll is
-- interruptible by 'destroyConsumer'. Serialize graceful close with polling.
pollTransactionBatch :: (MonadIO m) => KafkaConsumer -> Timeout -> BatchSize -> m [Either KafkaError TransactionRecord]
pollTransactionBatch c = pollBatch Transactional c (pollConsumerEvents c Nothing)

-- | Stage this partition's next offset using the original read membership.
-- Pass the reading consumer and serialize sends with teardown. Retry only
-- retriable errors with the same record. On a local fence, abort the open
-- transaction, discard buffered work and 'rewindConsumer' under stable
-- assignment with a positive timeout before processing fresh records.
-- A successful send only stages offsets. Broker-side membership validation
-- requires TxnOffsetCommit version 3 or later.
commitTransactionRecordOffset :: (MonadIO m) => KafkaProducer -> KafkaConsumer -> TransactionRecord -> Timeout -> m (Maybe TxError)
commitTransactionRecordOffset p c (TransactionRecord evidence record) = sendOffset p c (Wrapped evidence) record

sendOffset :: (MonadIO m) => KafkaProducer -> KafkaConsumer -> Origin -> ConsumerRecord k v -> Timeout -> m (Maybe TxError)
sendOffset p c origin record (Timeout to) = liftIO $ do
  state <- readIORef reader
  case authorize state origin of
    Reject -> pure stale
    Live -> send (rdKafkaConsumerGroupMetadata (getRdKafka c))
    Saved evidence@(Evidence _ _ metadata) -> do
      result <- send (restoreGroupMetadata metadata)
      case result of
        Just _ -> pure result
        Nothing -> do
          after <- readIORef reader
          pure (if current after evidence then Nothing else stale)
  where
    reader = kcfgReader (getKafkaConf c)
    stale = Just (TxError (KafkaBadSpecification "Missing or stale read membership. Abort the transaction, discard buffered work and rewind. Recreate the consumer for further plain offset sends.") False False True)
    send acquire =
      bracket (toNativeTopicPartitionList [topicPartitionFromMessageForCommit record]) finalizeForeignPtr $ \tps ->
        withGroupMetadata acquire stale $ \metadata ->
          bracket (rdKafkaSendOffsetsToTransaction' (getRdKafka p) tps metadata to) rdKafkaErrorDestroy toTxError

getKafkaError :: TxError -> KafkaError
getKafkaError = txErrorKafka

kafkaErrorIsFatal :: TxError -> Bool
kafkaErrorIsFatal = txErrorFatal

kafkaErrorIsRetriable :: TxError -> Bool
kafkaErrorIsRetriable = txErrorRetriable

kafkaErrorTxnRequiresAbort :: TxError -> Bool
kafkaErrorTxnRequiresAbort = txErrorTxnReqAbort

----------------------------------------------------------------------------------------------------
-- Implementation detail, used internally
decodeError :: RdKafkaErrorTPtr -> IO (Maybe KafkaError)
decodeError pointer = rdKafkaErrorCode pointer >>= handleProduceErrT

-- The caller scopes ownership around acquisition and all decoding. Strict
-- fields are evaluated before release, so no conversion escapes that scope.
toTxError :: RdKafkaErrorTPtr -> IO (Maybe TxError)
toTxError errPtr = do
  ret <- rdKafkaErrorCode errPtr >>= handleProduceErrT
  case ret of
    Nothing -> pure Nothing
    Just ke -> do
      fatal <- rdKafkaErrorIsFatal errPtr
      retriable <- rdKafkaErrorIsRetriable errPtr
      reqAbort <- rdKafkaErrorTxnRequiresAbort errPtr
      Just
        <$> evaluate
          ( TxError
              { txErrorKafka = ke,
                txErrorFatal = fatal,
                txErrorRetriable = retriable,
                txErrorTxnReqAbort = reqAbort
              }
          )
