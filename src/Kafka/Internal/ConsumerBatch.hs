{-# LANGUAGE GADTs #-}

module Kafka.Internal.ConsumerBatch
  ( Batch (..),
    pollBatch,
    shutdownError,
    waitForRecords,
    pollFatalError,
    TransactionRecord (..),
    transactionRecord,
  )
where

import Control.Concurrent (withMVar)
import Control.Exception (bracket)
import Control.Monad.IO.Class (MonadIO (liftIO))
import Data.ByteString (ByteString)
import Data.Either (isRight)
import Data.IORef (readIORef)
import Foreign (Ptr, nullPtr, sizeOf, withForeignPtr)
import GHC.Clock (getMonotonicTimeNSec)
import Kafka.Consumer.Convert (copyMessagePtr)
import Kafka.Consumer.Types (ConsumerRecord, KafkaConsumer)
import Kafka.Internal.Membership (Evidence, recordDelivery, subscribed)
import Kafka.Internal.RdKafka (RdKafkaRespErrT (..), rdKafkaConsumeBatchQueue, rdKafkaFatalErrorCode, rdKafkaMessageDestroy)
import Kafka.Internal.Setup (KafkaConf (..), getKafkaConf, getRdKafka, getRdMsgQueue, pollsStopping, withRecordPoll)
import Kafka.Types (BatchSize (..), KafkaError (..), Timeout (..))

type Record = ConsumerRecord (Maybe ByteString) (Maybe ByteString)

-- | A copied record with evidence of its reading consumer and assignment.
-- Retaining this value does not keep the native consumer alive.
data TransactionRecord = TransactionRecord !(Maybe Evidence) !Record

-- | Extract the ordinary record for processing. Keep the wrapper for staging
-- offsets. The plain record cannot prove its origin.
transactionRecord :: TransactionRecord -> ConsumerRecord (Maybe ByteString) (Maybe ByteString)
transactionRecord (TransactionRecord _ record) = record

data Batch a where
  Ordinary :: Batch Record
  Transactional :: Batch TransactionRecord

project :: Batch a -> Maybe Evidence -> [Either KafkaError Record] -> [Either KafkaError a]
project Ordinary _ = id
project Transactional evidence = map (fmap (TransactionRecord evidence))

pollBatch :: (MonadIO m) => Batch a -> KafkaConsumer -> IO () -> Timeout -> BatchSize -> m [Either KafkaError a]
pollBatch kind c serveEvents timeout (BatchSize b) =
  liftIO $ withRecordPoll (getKafkaConf c) [Left shutdownError] $ withForeignPtr (getRdKafka c) $ \_ ->
    pollFatalError c >>= \case
      Just err -> pure [Left err]
      Nothing -> do
        mbq <- getRdMsgQueue c
        case mbq of
          Nothing -> case kind of
            Ordinary -> pure [Left (KafkaBadSpecification "Calling pollMessageBatch while CallbackPollMode is set to CallbackPollModeSync.")]
            Transactional -> pure requiresSubscription
          Just q -> do
            state <- readIORef reader
            case kind of
              Transactional | not (subscribed state) -> pure requiresSubscription
              _ -> readBatch q
  where
    requiresSubscription = [Left (KafkaBadSpecification "pollTransactionBatch requires an asynchronous subscription.")]
    reader = kcfgReader (getKafkaConf c)
    readBatch q
      | b < 0 || b > maxBound `div` sizeOf (nullPtr :: Ptr ()) =
          pure [Left (KafkaBadSpecification "Batch size must be nonnegative and fit a native pointer array.")]
      | b == 0 = pure []
      | otherwise = do
          serveEvents
          waitForRecords c timeout (whileNoCallbackRunning c) [Left shutdownError] [] $ \ms -> do
            before <- readIORef reader
            bracket (rdKafkaConsumeBatchQueue q ms b) releaseBatch $ \case
              Left code -> pure (Just [Left (KafkaResponseError code)])
              Right [] -> pure Nothing
              Right messages -> do
                results <- traverse copyMessagePtr messages
                evidence <- if any isRight results then recordDelivery reader before else pure Nothing
                pure (Just (project kind evidence results))

    releaseBatch (Left _) = pure ()
    releaseBatch (Right messages) = mapM_ (\message -> withForeignPtr message rdKafkaMessageDestroy) messages

whileNoCallbackRunning :: KafkaConsumer -> IO a -> IO a
whileNoCallbackRunning k f = do
  let statusVar = kcfgCallbackPollStatus (getKafkaConf k)
  withMVar statusVar $ \_ -> f

shutdownError :: KafkaError
shutdownError = KafkaResponseError RdKafkaRespErrState

data PollWait = FirstRead | Indefinite | Until !Integer

-- Start the budget inside the first lock acquisition. Subsequent lock waits
-- count against it. Only an empty slice retries, outside both lock and bracket.
waitForRecords :: KafkaConsumer -> Timeout -> (IO (Either PollWait a) -> IO (Either PollWait a)) -> a -> a -> (Int -> IO (Maybe a)) -> IO a
waitForRecords c (Timeout ms) withLock stopped empty readSlice = go FirstRead
  where
    stopping = pollsStopping (getKafkaConf c)
    now = toInteger <$> getMonotonicTimeNSec
    go budget =
      withLock (step budget) >>= \case
        Right result -> pure result
        Left next -> do
          stop <- stopping
          if stop
            then pure stopped
            else case next of
              FirstRead -> pure empty -- nonblocking attempt
              Indefinite -> go next
              Until end -> now >>= \t -> if t >= end then pure empty else go next
    step budget = do
      stop <- stopping
      if stop
        then pure (Right stopped)
        else case budget of
          FirstRead
            | ms == 0 -> attempt FirstRead 0
            | ms < 0 -> attempt Indefinite 50
            | otherwise -> do
                start <- now
                attempt (Until (start + toInteger ms * 1000000)) (min 50 ms)
          Indefinite -> attempt Indefinite 50
          Until end -> do
            remaining <- (end -) <$> now
            if remaining <= 0
              then pure (Right empty)
              else attempt budget (fromInteger (min 50 ((remaining + 999999) `div` 1000000)))
    attempt next wait = maybe (Left next) Right <$> readSlice wait

-- | The in-band error a poll must report because a fatal error has been raised
-- on this client, or 'Nothing' when the client is healthy.
--
-- Reports the generic 'RdKafkaRespErrFatal' rather than the underlying cause so
-- that both callback poll modes deliver an identical value: in
-- 'CallbackPollModeSync' librdkafka itself hands exactly this code to the
-- application as a consumer error, and callers should not have to discriminate
-- by poll mode when classifying an error as fatal. 'consumerFatalError' recovers
-- the cause when it is wanted.
pollFatalError :: KafkaConsumer -> IO (Maybe KafkaError)
pollFatalError c = do
  cause <- rdKafkaFatalErrorCode (getRdKafka c)
  pure $ case cause of
    RdKafkaRespErrNoError -> Nothing
    _ -> Just (KafkaResponseError RdKafkaRespErrFatal)
