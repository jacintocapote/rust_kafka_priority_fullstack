use axum::{routing::post, Json, Router};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, time::Duration};
use uuid::Uuid;
use tokio::task;

#[derive(Deserialize)]
struct EventPayload {
    event_type: String,
    message: String,
    priority: u8,
}

#[derive(Serialize)]
struct ApiResponse {
    status: String,
    id: String,
}

async fn send_event(Json(payload): Json<EventPayload>) -> Json<ApiResponse> {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "kafka:9092")
        .create()
        .expect("Producer creation error");

    let id = Uuid::new_v4().to_string();
    let topic = match payload.priority {
        0..=3 => "events_low",
        4..=7 => "events_medium",
        _ => "events_high",
    };

    let message = serde_json::to_string(&payload).unwrap();

    producer
        .send(
            FutureRecord::to(topic).payload(&message).key(&id),
            Duration::from_secs(0),
        )
        .await
        .expect("Failed to enqueue message");

    Json(ApiResponse {
        status: "queued".into(),
        id,
    })
}

async fn consume_events(topic: &str) {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "kafka:9092")
        .set("group.id", &format!("consumer-{}", topic))
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true")
        .create()
        .expect("Consumer creation failed");

    consumer.subscribe(&[topic]).expect("Can't subscribe to topic");

    while let Some(result) = consumer.recv().await {
        match result {
            Ok(m) => {
                if let Some(payload) = m.payload_view::<str>().ok().flatten() {
                    println!("Consumed from {}: {}", topic, payload);
                }
            }
            Err(e) => println!("Kafka error: {}", e),
        }
    }
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    // Spawn consumers for each priority topic
    for topic in ["events_low", "events_medium", "events_high"] {
        let t = topic.to_string();
        task::spawn(async move {
            consume_events(&t).await;
        });
    }

    let app = Router::new().route("/send", post(send_event));
    let addr = SocketAddr::from(([0, 0, 0, 0], 3001));
    println!("API running at http://{}", addr);
    axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await
        .unwrap();
}