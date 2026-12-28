use crate::rooms::Registry;
use tokio::net::TcpListener;

mod protocol;
mod rooms;

mod session;

mod config;
pub use config::Config;

pub async fn run(listener: TcpListener, config: Config) {
    let new_registry = Registry::new();

    serve(listener, new_registry, config).await;
}

async fn serve(listener: TcpListener, registry: Registry, config: Config) {
    loop {
        let (stream, _addr) = match listener.accept().await {
            Ok(stream) => stream,
            Err(err) => {
                println!("failed to accept connection: {err}");
                continue;
            }
        };

        let registry_clone = registry.clone();

        tokio::spawn(async move {
            session::run(stream, registry_clone, config).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Duration;

    use futures_util::{Sink, SinkExt, Stream, StreamExt};

    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{Error, Message},
    };

    pub(crate) async fn send_json<W>(message: &str, ws: &mut W)
    where
        W: Sink<Message> + Unpin,
        W::Error: std::fmt::Debug,
    {
        ws.send(Message::Text(message.into())).await.unwrap();
    }

    pub(crate) async fn receive_json<S>(ws: &mut S) -> serde_json::Value
    where
        S: Stream<Item = Result<Message, Error>> + Unpin,
    {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(msg))) => {
                    return serde_json::from_str(&msg).unwrap();
                }
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {
                    continue;
                }
                Some(Ok(Message::Close(_))) => {
                    panic!("WebSocket closed before receiving JSON");
                }
                Some(Ok(_)) => continue,
                Some(Err(err)) => panic!("WebSocket error: {err}"),
                None => panic!("WebSocket stream ended"),
            }
        }
    }

    #[tokio::test]
    async fn cleanup_after_client_disconnected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let config = Config::default();
        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone, config).await;
        });

        let (mut ws, _) = connect_async(url.clone()).await.unwrap();

        let join_room_1 = r#"{"type":"join","room":"rust"}"#;
        send_json(join_room_1, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "rust",
            })
        );

        let join_room_2 = r#"{"type":"join","room":"axum"}"#;
        send_json(join_room_2, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "axum",
            })
        );

        assert_eq!(registry.room_count(), 2);

        ws.send(Message::Close(None)).await.unwrap();
        let close = ws.next().await.unwrap().unwrap();

        assert!(matches!(close, Message::Close(_)));

        timeout(Duration::from_secs(1), async {
            while registry.room_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Rooms were not cleaned up within one second");

        assert_eq!(registry.room_count(), 0);
    }

    #[tokio::test]
    async fn brutal_client_disconnection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let config = Config::default();
        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone, config).await;
        });

        let (mut ws, _) = connect_async(url.clone()).await.unwrap();

        let join_room_1 = r#"{"type":"join","room":"rust"}"#;
        send_json(join_room_1, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "rust",
            })
        );

        let join_room_2 = r#"{"type":"join","room":"axum"}"#;
        send_json(join_room_2, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "axum",
            })
        );

        assert_eq!(registry.room_count(), 2);

        drop(ws);

        timeout(Duration::from_secs(1), async {
            while registry.room_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Rooms were not cleaned up within one second");

        assert_eq!(registry.room_count(), 0);

        let (mut ws, _) = connect_async(url.clone()).await.unwrap();

        let join_room_1 = r#"{"type":"join","room":"rust"}"#;
        send_json(join_room_1, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "rust",
            })
        );
    }

    #[tokio::test]
    async fn slow_client_disconnected_after_timout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let config = Config {
            write_timeout: Duration::from_millis(200),
            max_lost_messages: 70,
            ..Config::default()
        };
        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone, config).await;
        });

        let (mut ws_a, _) = connect_async(url.clone()).await.unwrap();
        let (mut ws_b, _) = connect_async(url.clone()).await.unwrap();

        let a_join_room_rust = r#"{"type":"join","room":"rust"}"#;
        send_json(a_join_room_rust, &mut ws_a).await;
        let response = receive_json(&mut ws_a).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "rust",
            })
        );

        let a_join_room_solo = r#"{"type":"join","room":"solo"}"#;
        send_json(a_join_room_solo, &mut ws_a).await;
        let response = receive_json(&mut ws_a).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "solo",
            })
        );

        let b_join_room_rust = r#"{"type":"join","room":"rust"}"#;
        send_json(b_join_room_rust, &mut ws_b).await;
        let response = receive_json(&mut ws_b).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "rust",
            })
        );

        let (mut b_write, mut b_read) = ws_b.split();
        const MESSAGE_COUNT: usize = 101;

        let reader = tokio::spawn(async move {
            let mut received_messages = 0;

            while received_messages < MESSAGE_COUNT {
                let response = receive_json(&mut b_read).await;

                assert_eq!(response["type"], "message");
                received_messages += 1;
            }
            received_messages
        });

        for _ in 0..MESSAGE_COUNT {
            let text = "x".repeat(64 * 1024);

            let b_send_json_message = serde_json::json!({
                "type": "send_message",
                "room": "rust",
                "text": text
            });
            send_json(&b_send_json_message.to_string(), &mut b_write).await;
        }

        let received_messages = timeout(Duration::from_secs(5), reader)
            .await
            .expect("Reader timed out")
            .unwrap();

        timeout(Duration::from_secs(1), async {
            while registry.room_count() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Slow client was not disconnected");
        assert_eq!(registry.room_count(), 1);

        assert_eq!(received_messages, MESSAGE_COUNT);
    }
}
