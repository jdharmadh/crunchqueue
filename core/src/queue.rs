use crate::{QueueMessage, QueueConsumer};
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
                most_recent_consumer INTEGER DEFAULT 0
            )",
            [],
        )?;

        Ok(Self { conn })
    }

    pub fn enqueue(&self, message: QueueMessage) -> Result<()> {
        self.conn.execute(
            "INSERT INTO queue (id, payload) VALUES (?1, ?2)",
            params![message.id, message.payload],
        )?;
        Ok(())
    }

    pub fn dequeue(&self, consumer: &QueueConsumer) -> Result<Option<QueueMessage>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, payload FROM queue WHERE most_recent_consumer = 0 LIMIT 1",
        )?;
        let mut rows = stmt.query([])?;

        if let Some(row) = rows.next()? {
            let message = QueueMessage::new(row.get(0)?, row.get(1)?);

            self.conn.execute(
                "UPDATE queue SET most_recent_consumer = ?1 WHERE id = ?2",
                params![consumer.id, message.id],
            )?;

            Ok(Some(message))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_enqueue() {
        let q = Queue::new().unwrap();
        q.enqueue(QueueMessage { id: 1, payload: vec![1, 2, 3] }).unwrap();
        let consumer = QueueConsumer { id: 1 };
        let result = q.dequeue(&consumer).unwrap();
        assert_eq!(result, Some(QueueMessage { id: 1, payload: vec![1, 2, 3] }));
    }
}
