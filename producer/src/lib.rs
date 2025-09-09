pub struct ProducerConfig {
    pub destination_url: String,
}

pub struct QueueProducer {
    id: u64,
    config: ProducerConfig,
}

impl QueueProducer {
    pub fn new(id: u64, config: ProducerConfig) -> Self {
        Self { id, config }
    }
    pub fn id(&self) -> u64 {
        self.id
    }
}

impl ProducerConfig {
    pub fn new(destination_url: String) -> Self {
        Self { destination_url }
    }
}

impl QueueProducer {
    pub fn enqueue_message(&self, message: String) {
        let client = reqwest::blocking::Client::new();
        let payload = serde_json::json!({ "payload": message });

        // TODO: Handle errors and retries appropriately.
        if let Err(e) = client
            .post(&format!("{}/enqueue", self.config.destination_url))
            .json(&payload)
            .send()
        {
            eprintln!(
                "Failed to send message to {}: {}",
                self.config.destination_url, e
            );
        }
    }
}
