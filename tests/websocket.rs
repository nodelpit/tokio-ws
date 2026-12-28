use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{
    connect_async,
    tungstenite::Message,
    {MaybeTlsStream, WebSocketStream},
};

use tokio_util::bytes::Bytes;
use tokio_ws::{Config, run};

async fn spawn_server() -> String {
    let config = Config::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        run(listener, config).await;
    });

    format!("ws://{}", addr)
}

async fn send_json(message: &str, ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) {
    ws.send(Message::Text(message.into())).await.unwrap()
}

async fn receive_json(ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> serde_json::Value {
    let message = match ws.next().await.unwrap() {
        Ok(Message::Text(msg)) => msg,
        _ => panic!("Expected a text message"),
    };

    serde_json::from_str(&message).unwrap()
}

async fn join_room_and_verify_join(
    room: &str,
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
) {
    let message = serde_json::json!({
        "type": "join",
        "room": room,
    });

    send_json(&message.to_string(), ws).await;

    let response = receive_json(ws).await;

    assert_eq!(
        response,
        serde_json::json!({
            "type": "joined",
            "room": room,
        })
    );
}

#[tokio::test]
async fn parallel_connections() {
    let url = spawn_server().await;

    let (mut _ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url).await.unwrap();

    let json_join_room = r#"{"type":"join","room":"rust"}"#;
    send_json(json_join_room, &mut ws_b).await;

    let response = receive_json(&mut ws_b).await;

    assert_eq!(
        response,
        serde_json::json!({
            "type": "joined",
            "room": "rust",
        })
    );
}

#[tokio::test]
async fn diffuse_broadcast_message_in_same_room() {
    let url = spawn_server().await;

    let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws_a).await;
    join_room_and_verify_join("rust", &mut ws_b).await;

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws_a).await;
    let new_response_a = receive_json(&mut ws_a).await;
    let new_response_b = receive_json(&mut ws_b).await;

    assert_eq!(
        new_response_a,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust",
        })
    );

    assert_eq!(
        new_response_b,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust",
        })
    );
}

#[tokio::test]
async fn diffuse_broadcast_message_in_different_room() {
    let url = spawn_server().await;

    let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws_a).await;

    join_room_and_verify_join("axum", &mut ws_b).await;

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws_a).await;
    let new_response_a = receive_json(&mut ws_a).await;

    assert_eq!(
        new_response_a,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust",
        })
    );

    let result = timeout(Duration::from_millis(100), receive_json(&mut ws_b)).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn send_invalid_json_return_error() {
    let url = spawn_server().await;

    let (mut ws, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws).await;

    let json_error_send_message = r#"{"type":,"room":"rust","text":"hi rust"}"#;
    send_json(json_error_send_message, &mut ws).await;
    let new_response = receive_json(&mut ws).await;

    assert_eq!(new_response["type"], "error");

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws).await;
    let new_response = receive_json(&mut ws).await;

    assert_eq!(
        new_response,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust",
        })
    );
}

#[tokio::test]
async fn client_publish_in_unsubscribed_room() {
    let url = spawn_server().await;

    let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws_a).await;

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws_b).await;
    let response_b = receive_json(&mut ws_b).await;

    assert_eq!(response_b["type"], "error");

    let result = timeout(Duration::from_millis(100), receive_json(&mut ws_a)).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn client_leave_room() {
    let url = spawn_server().await;

    let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws_a).await;

    join_room_and_verify_join("rust", &mut ws_b).await;

    let json_leave_room = r#"{"type":"leave","room":"rust"}"#;
    send_json(json_leave_room, &mut ws_b).await;
    let response_b = receive_json(&mut ws_b).await;

    assert_eq!(
        response_b,
        serde_json::json!({
            "type": "left",
            "room": "rust",
        })
    );

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws_a).await;
    let response_a = receive_json(&mut ws_a).await;

    assert_eq!(
        response_a,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust"
        })
    );

    let result = timeout(Duration::from_millis(100), receive_json(&mut ws_b)).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn client_join_room_twice() {
    let url = spawn_server().await;

    let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
    let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws_a).await;

    join_room_and_verify_join("rust", &mut ws_a).await;

    join_room_and_verify_join("rust", &mut ws_b).await;

    let json_send_message = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message, &mut ws_b).await;
    let response_b = receive_json(&mut ws_b).await;

    let new_response_a = receive_json(&mut ws_a).await;

    assert_eq!(
        response_b,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust"
        })
    );

    assert_eq!(
        new_response_a,
        serde_json::json!({
            "type": "message",
            "room": "rust",
            "text": "hi rust"
        })
    );

    let result = timeout(Duration::from_millis(100), receive_json(&mut ws_a)).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn preserves_message_order() {
    let url = spawn_server().await;

    let (mut ws, _) = connect_async(url).await.unwrap();

    join_room_and_verify_join("rust", &mut ws).await;

    let json_send_message_1 = r#"{"type":"send_message","room":"rust","text":"hi rust"}"#;
    send_json(json_send_message_1, &mut ws).await;

    let json_send_message_2 = r#"{"type":"send_message","room":"rust","text":"hi async"}"#;
    send_json(json_send_message_2, &mut ws).await;

    let json_send_message_3 = r#"{"type":"send_message","room":"rust","text":"hi websocket"}"#;
    send_json(json_send_message_3, &mut ws).await;

    let response_1 = receive_json(&mut ws).await;
    let response_2 = receive_json(&mut ws).await;
    let response_3 = receive_json(&mut ws).await;

    assert_eq!(response_1["text"], "hi rust");
    assert_eq!(response_2["text"], "hi async");
    assert_eq!(response_3["text"], "hi websocket");
}

#[tokio::test]
async fn close_cleanly() {
    let url = spawn_server().await;

    let (mut ws, _) = connect_async(url).await.unwrap();

    ws.send(Message::Close(None)).await.unwrap();

    let result = ws.next().await;
    assert!(result.is_none() || matches!(result, Some(Ok(Message::Close(_)))));
}

#[tokio::test]
async fn send_ping_receive_pong() {
    let url = spawn_server().await;

    let (mut ws, _) = connect_async(url.clone()).await.unwrap();

    join_room_and_verify_join("rust", &mut ws).await;

    let payload = Bytes::from_static(b"hello");
    ws.send(Message::Ping(payload.clone())).await.unwrap();

    timeout(Duration::from_secs(1), async {
        while let Some(message) = ws.next().await {
            match message {
                Ok(Message::Ping(_)) => {}
                Ok(Message::Pong(received_payload)) => {
                    assert_eq!(received_payload, payload);
                    return;
                }
                Ok(_) => {}
                Err(err) => panic!("WebSocket error: {err}"),
            }
        }

        panic!("WebSocket stream closed before receiving Pong");
    })
    .await
    .expect("Timed out waiting for Pong");
}
