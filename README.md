## CrunchQueue (WIP)

A message queue system.

### Usage
Starting the server:
`./server --address 127.0.0.1 --port 3000`

Using the producer:
```rust
use producer::{ProducerConfig, QueueProducer};

let config = ProducerConfig::new("http://127.0.0.1:3000".to_string());
let producer = QueueProducer::new(1, config);
producer.enqueue_message("Hello, world!".to_string());
```

Using the consumer:
```rust
use consumer::{ConsumerConfig, QueueConsumer};

let config = ConsumerConfig::new("http://127.0.0.1:3000".to_string());
let consumer = QueueConsumer::new(1, config);

match consumer.dequeue_message() {
    Ok(Some(message)) => println!("Received message: {}", message),
    Ok(None) => println!("No messages available"),
    Err(e) => eprintln!("Error: {}", e),
}
```