use crate::{QueueConsumer, QueueMessage, QueueProducer};
use rusqlite::{params, Connection, Result};

pub struct Queue {
    conn: Connection,
}

impl Queue {
    pub fn new() -> Result<Self> {
        let conn = Connection::open_in_memory()?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS queue (
                id INTEGER PRIMARY KEY,
                payload BLOB NOT NULL,
                producer INTEGER NOT NULL,
                consumer INTEGER DEFAULT 0
            )",
            [],
        )?;

        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_consumer ON queue (consumer)",
            [],
        )?;

        Ok(Self { conn })
    }

    pub fn enqueue(&self, producer: &QueueProducer, message: QueueMessage) -> Result<()> {
        let mut stmt = self
            .conn
            .prepare_cached("INSERT INTO queue (id, payload, producer) VALUES (?1, ?2, ?3)")?;
        stmt.execute(params![message.id, message.payload, producer.id])?;
        Ok(())
    }

    pub fn dequeue(&self, consumer: &QueueConsumer) -> Result<Option<QueueMessage>> {
        let mut stmt = self.conn.prepare_cached(
            "UPDATE queue
         SET consumer = ?1
         WHERE id = (
             SELECT id FROM queue WHERE consumer = 0 LIMIT 1
         )
         RETURNING id, payload",
        )?;

        let mut rows = stmt.query(params![consumer.id])?;

        if let Some(row) = rows.next()? {
            let message = QueueMessage::new(row.get(0)?, row.get(1)?);
            Ok(Some(message))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn test_enqueue_then_dequeue() {
        let q = Queue::new().unwrap();
        let producer = QueueProducer::new(1);

        let enqueue_start = Instant::now();
        for i in 0..100000 {
            let payload = String::from_utf8(vec![i as u8; 10]).unwrap();
            let msg = QueueMessage::new(i, payload);
            q.enqueue(&producer, msg).unwrap();
        }
        let enqueue_duration = enqueue_start.elapsed();
        println!("Enqueue time: {:?}", enqueue_duration);

        let consumer = QueueConsumer::new(1);

        let dequeue_start = Instant::now();
        for i in 0..100000 {
            let msg = q.dequeue(&consumer).unwrap().unwrap();
            assert_eq!(msg.id, i);
            assert_eq!(msg.payload, String::from_utf8(vec![i as u8; 10]).unwrap());
        }
        let dequeue_duration = dequeue_start.elapsed();
        println!("Dequeue time: {:?}", dequeue_duration);

        assert!(q.dequeue(&consumer).unwrap().is_none());
    }

    #[test]
    fn test_interleaved_enqueue_dequeue() {
        let q = Queue::new().unwrap();
        let producer = QueueProducer::new(1);
        let consumer = QueueConsumer::new(1);
        let total_messages = 100000;
        let mut enqueued = 0;
        let mut dequeued = 0;
        let mut next_id = 0;
        while dequeued < total_messages {
            if enqueued < total_messages {
                let payload = String::from_utf8(vec![next_id as u8; 10]).unwrap();
                let msg = QueueMessage::new(next_id, payload);
                q.enqueue(&producer, msg).unwrap();
                enqueued += 1;
                next_id += 1;
            }

            if let Some(msg) = q.dequeue(&consumer).unwrap() {
                assert_eq!(msg.id, dequeued);
                assert_eq!(
                    msg.payload,
                    String::from_utf8(vec![dequeued as u8; 10]).unwrap()
                );
                dequeued += 1;
            }
        }
        assert_eq!(enqueued, dequeued);

        assert!(q.dequeue(&consumer).unwrap().is_none());
    }
}
