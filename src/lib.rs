use crate::rooms::Registry;
use tokio::net::TcpListener;

mod protocol;
mod rooms;

mod session;

pub async fn run(listener: TcpListener) {
    let new_registry = Registry::new();

    serve(listener, new_registry).await;
}

async fn serve(listener: TcpListener, registry: Registry) {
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
            session::run(stream, registry_clone).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};

    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

    async fn send_json(message: &str, ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) {
        ws.send(Message::Text(message.into())).await.unwrap()
    }

    async fn receive_json(
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    ) -> serde_json::Value {
        let message = match ws.next().await.unwrap() {
            Ok(Message::Text(msg)) => msg,
            _ => panic!("Expected a text message"),
        };

        serde_json::from_str(&message).unwrap()
    }

    #[tokio::test]
    async fn cleanup_after_client_disconnected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone).await;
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
}
