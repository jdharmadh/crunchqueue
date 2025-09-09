use axum::{http::StatusCode, response::Json, routing::post, serve, Extension, Router};
use clap::Parser;
use core::{queue::Queue, QueueConsumer, QueueMessage, QueueProducer};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tower_http::cors::CorsLayer;

#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueRequest {
    producer_id: u64,
    payload: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EnqueueResponse {
    success: bool,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DequeueRequest {
    consumer_id: u64,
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
    Extension(queue): Extension<SharedQueue>,
    Json(request): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, StatusCode> {
    let queue = queue
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let producer = QueueProducer::new(request.producer_id);
    let message = QueueMessage::new(request.producer_id, request.payload);

    match queue.enqueue(&producer, message) {
        Ok(_) => Ok(Json(EnqueueResponse {
            success: true,
            message: format!("Message {} enqueued successfully", request.producer_id),
        })),
        Err(e) => {
            eprintln!("Failed to enqueue message: {}", e);
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

async fn dequeue(
    Extension(queue): Extension<SharedQueue>,
    Json(request): Json<DequeueRequest>,
) -> Result<Json<DequeueResponse>, StatusCode> {
    let queue = queue
        .lock()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let consumer = QueueConsumer::new(request.consumer_id);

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

#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {
    /// Address to bind the server to
    #[arg(short, long)]
    address: String,

    /// Port to bind the server to
    #[arg(short, long)]
    port: u16,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let bind_address = format!("{}:{}", args.address, args.port);

    let queue = Arc::new(Mutex::new(Queue::new()?));

    let app = Router::new()
        .route("/enqueue", post(enqueue))
        .route("/dequeue", post(dequeue))
        .layer(CorsLayer::permissive())
        .layer(Extension(queue));

    println!("CrunchQueue server running on http://{}", bind_address);

    let listener = tokio::net::TcpListener::bind(&bind_address).await?;
    serve(listener, app).await?;

    Ok(())
}
