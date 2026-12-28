-- | Assignment evidence has no native owners or references back to a client.
-- Callbacks can change it without acquiring the lock that invoked them.
module Kafka.Internal.Membership
  ( ReaderState,
    Evidence (..),
    Origin (..),
    Authorization (..),
    initialState,
    subscribeReader,
    subscribed,
    beginChange,
    publish,
    shutdown,
    recordDelivery,
    authorize,
    current,
  )
where

import Data.IORef
import Data.Unique (Unique, newUnique)
import Kafka.Internal.RdKafka (GroupMetadata)

data ReaderState
  = Legacy -- synchronous or exclusively manually assigned
  | Subscriber !Unique !Integer !Phase !History
  | Stopped

data Phase = Unassigned | Routing | Assigned !(Maybe GroupMetadata)

data History = None | Delivered !Integer | Ambiguous

data Evidence = Evidence !Unique !Integer !GroupMetadata

data Origin = Plain | Wrapped !(Maybe Evidence)

data Authorization = Live | Saved !Evidence | Reject

initialState :: ReaderState
initialState = Legacy

subscribeReader :: IORef ReaderState -> IO ()
subscribeReader ref = do
  reader <- newUnique
  writeIORef ref (Subscriber reader 0 Unassigned None)

subscribed :: ReaderState -> Bool
subscribed Legacy = False
subscribed _ = True

-- Invalidate before even decoding the event. The returned number allows
-- publication only if no other change (including shutdown) superseded it.
beginChange :: IORef ReaderState -> Bool -> IO (Maybe Integer)
beginChange ref assigning = atomicModifyIORef' ref $ \case
  Subscriber reader n _ history ->
    let next = n + 1
        phase = if assigning then Routing else Unassigned
        history' = case history of None -> None; _ -> Ambiguous
     in (Subscriber reader next phase history', if assigning then Just next else Nothing)
  state -> (state, Nothing)

publish :: IORef ReaderState -> Integer -> Maybe GroupMetadata -> IO ()
publish ref ticket metadata = atomicModifyIORef' ref $ \case
  Subscriber reader n Routing history
    | ticket == n ->
        (Subscriber reader n (Assigned metadata) history, ())
  state -> (state, ())

shutdown :: IORef ReaderState -> IO ()
shutdown ref = atomicWriteIORef ref Stopped

-- A single read can start before the first assignment, or return while
-- routing is still in progress. Only that first transition is unambiguous.
-- Batches run under the callback lock and take one snapshot for all records.
recordDelivery :: IORef ReaderState -> ReaderState -> IO (Maybe Evidence)
recordDelivery _ Legacy = pure Nothing
recordDelivery ref before = atomicModifyIORef' ref $ \case
  Subscriber reader n phase history ->
    let same = case before of
          Subscriber _ start _ _ -> start == n || (start == 0 && n == 1)
          _ -> False
        valid = same && case phase of Unassigned -> False; _ -> True
        next = case history of
          None | valid -> Delivered n
          Delivered old | valid && old == n -> history
          _ -> Ambiguous
        evidence = case phase of
          Assigned (Just metadata) | same -> Just (Evidence reader n metadata)
          _ -> Nothing
     in (Subscriber reader n phase next, evidence)
  state -> (state, Nothing)

authorize :: ReaderState -> Origin -> Authorization
authorize Legacy Plain = Live
authorize (Subscriber reader n (Assigned (Just metadata)) (Delivered old)) Plain
  | old == n = Saved (Evidence reader n metadata)
authorize state (Wrapped (Just evidence)) | current state evidence = Saved evidence
authorize _ _ = Reject

current :: ReaderState -> Evidence -> Bool
current (Subscriber reader n (Assigned (Just _)) _) (Evidence owner number _) =
  reader == owner && n == number
current _ _ = False
