use axum::{
    extract::Path, http::StatusCode, response::Json, routing::post, serve, Extension, Router,
};
use core::{queue::Queue, QueueConsumer, QueueMessage, QueueProducer};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tower_http::cors::CorsLayer;

#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueRequest {
    id: u64,
    payload: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueResponse {
    success: bool,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DequeueResponse {
    success: bool,
    message: Option<QueueMessageDto>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct QueueMessageDto {
    id: u64,
    payload: String,
}

impl From<QueueMessage> for QueueMessageDto {
    fn from(msg: QueueMessage) -> Self {
        Self {
            id: msg.id,
            payload: msg.payload,
        }
    }
}

type SharedQueue = Arc<Mutex<Queue>>;

async fn enqueue(
    Path(producer_id): Path<u64>,
    Extension(queue): Extension<SharedQueue>,
    Json(request): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, StatusCode> {
    let queue = queue
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let producer = QueueProducer::new(producer_id);
    let message = QueueMessage::new(request.id, request.payload);

    match queue.enqueue(&producer, message) {
        Ok(_) => Ok(Json(EnqueueResponse {
            success: true,
            message: format!("Message {} enqueued successfully", request.id),
        })),
        Err(e) => {
            eprintln!("Failed to enqueue message: {}", e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn dequeue(
    Path(consumer_id): Path<u64>,
    Extension(queue): Extension<SharedQueue>,
) -> Result<Json<DequeueResponse>, StatusCode> {
    let queue = queue
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let consumer = QueueConsumer::new(consumer_id);

    match queue.dequeue(&consumer) {
        Ok(Some(message)) => Ok(Json(DequeueResponse {
            success: true,
            message: Some(message.into()),
        })),
        Ok(None) => Ok(Json(DequeueResponse {
            success: true,
            message: None,
        })),
        Err(e) => {
            eprintln!("Failed to dequeue message: {}", e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue = Arc::new(Mutex::new(Queue::new()?));

    let app = Router::new()
        .route("/enqueue/:producer_id", post(enqueue))
        .route("/dequeue/:consumer_id", post(dequeue))
        .layer(CorsLayer::permissive())
        .layer(Extension(queue));

    println!("CrunchQueue server running on http://127.0.0.1:3000");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    serve(listener, app).await?;

    Ok(())
}
