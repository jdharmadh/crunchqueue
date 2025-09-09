pub mod queue;

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct QueueMessage {
    pub id: u64,
    pub payload: String,
}

impl QueueMessage {
    pub fn new(id: u64, payload: String) -> Self {
        Self { id, payload }
    }
}

pub struct QueueConsumer {
    id: u64,
}

impl QueueConsumer {
    pub fn new(id: u64) -> Self {
        Self { id }
    }
}

pub struct QueueProducer {
    id: u64,
}

impl QueueProducer {
    pub fn new(id: u64) -> Self {
        Self { id }
    }
}
