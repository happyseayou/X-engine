use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum QueueError<T> {
    #[error("bounded pipeline queue is full")]
    Full(T),
    #[error("pipeline queue is disconnected")]
    Disconnected(T),
}

pub struct BoundedStage<T> {
    sender: Sender<T>,
    receiver: Receiver<T>,
}

impl<T> BoundedStage<T> {
    pub fn new(capacity: usize) -> Self {
        let (sender, receiver) = bounded(capacity);
        Self { sender, receiver }
    }
    pub fn sender(&self) -> Sender<T> {
        self.sender.clone()
    }
    pub fn receiver(&self) -> Receiver<T> {
        self.receiver.clone()
    }
    pub fn try_send(&self, value: T) -> Result<(), QueueError<T>> {
        self.sender.try_send(value).map_err(|e| match e {
            TrySendError::Full(v) => QueueError::Full(v),
            TrySendError::Disconnected(v) => QueueError::Disconnected(v),
        })
    }
    pub fn len(&self) -> usize {
        self.sender.len()
    }
    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
    }
    pub fn capacity(&self) -> Option<usize> {
        self.sender.capacity()
    }
}
