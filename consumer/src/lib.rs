use reqwest::{self, Error};
use serde_json;

pub struct ConsumerConfig {
    pub destination_url: String,
}

pub struct QueueConsumer {
    id: u64,
    config: ConsumerConfig,
}

impl QueueConsumer {
    pub fn new(id: u64, config: ConsumerConfig) -> Self {
        Self { id, config }
    }
    pub fn id(&self) -> u64 {
        self.id
    }
}

impl ConsumerConfig {
    pub fn new(destination_url: String) -> Self {
        Self { destination_url }
    }
}

impl QueueConsumer {
    pub fn dequeue_message(&self) -> Result<Option<String>, Error> {
        let client = reqwest::blocking::Client::new();
        let payload = serde_json::json!({ "consumer_id": self.id });

        // TODO: Handle errors and retries appropriately.
        let resp = client
            .post(&format!("{}/dequeue", self.config.destination_url))
            .json(&payload)
            .send();
        if let Ok(response) = resp {
            if response.status().is_success() {
                let json: serde_json::Value = response.json()?;
                if let Some(obj) = json["message"].as_object() {
                    if let Some(payload) = obj.get("payload").and_then(|v| v.as_str()) {
                        return Ok(Some(payload.to_string()));
                    }
                }
            }
        }
        Ok(None)
    }
}
