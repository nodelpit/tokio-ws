use futures_util::{Sink, SinkExt, StreamExt};
use std::collections::{HashMap, hash_map::Entry};
use std::pin::Pin;
use tokio::net::TcpStream;
use tokio::sync::{broadcast::error::RecvError, mpsc};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, Sleep, interval_at, sleep, timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use crate::config::Config;
use crate::protocol::{ClientMessage, ServerMessage};
use crate::rooms::{PublishError, Registry, RoomGuard};

async fn send_server_message<W>(
    write: &mut W,
    response: ServerMessage,
    config: Config,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    W: Sink<Message> + Unpin,
    W::Error: std::error::Error + Send + Sync + 'static,
{
    let serialized = serde_json::to_string(&response)?;

    let tram_ws_message = Message::Text(serialized.into());

    send_ws_frame(write, tram_ws_message, config).await?;

    Ok(())
}

async fn send_ws_frame<W>(
    write: &mut W,
    response: Message,
    config: Config,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    W: Sink<Message> + Unpin,
    W::Error: std::error::Error + Send + Sync + 'static,
{
    timeout(config.write_timeout, write.send(response))
        .await
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)??;

    Ok(())
}

#[derive(Debug, PartialEq)]
enum RelayOutcome {
    Completed,
    Lagged(usize),
}

async fn relay(
    mut room_guard: RoomGuard,
    tx: mpsc::Sender<ServerMessage>,
    max_lost_messages: usize,
) -> RelayOutcome {
    let mut total_lost_messages: usize = 0;
    loop {
        match room_guard.recv().await {
            Ok(message) => {
                if tx.send(message).await.is_err() {
                    return RelayOutcome::Completed;
                }
            }
            Err(RecvError::Lagged(n)) => {
                total_lost_messages += n as usize;

                if total_lost_messages >= max_lost_messages {
                    return RelayOutcome::Lagged(total_lost_messages);
                }

                let lagged_mesage_to_client = ServerMessage::Lagged {
                    room: room_guard.room.to_string(),
                    missed: n as usize,
                };
                if tx.send(lagged_mesage_to_client).await.is_err() {
                    return RelayOutcome::Completed;
                }

                println!("Delay in receiving messages, {n} missed messages");
            }
            Err(RecvError::Closed) => {
                println!("Connexion closed");
                return RelayOutcome::Completed;
            }
        }
    }
}

async fn handle_client_message<W>(
    write: &mut W,
    registry: &Registry,
    config: Config,
    set: &mut JoinSet<(String, RelayOutcome)>,
    subscribers_table: &mut HashMap<String, AbortHandle>,
    tx: &mpsc::Sender<ServerMessage>,
    client_message: ClientMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    W: Sink<Message> + Unpin,
    W::Error: std::error::Error + Send + Sync + 'static,
{
    match client_message {
        ClientMessage::Join { room } => {
            println!("Welcome to the {room} room");

            match subscribers_table.entry(room.clone()) {
                Entry::Occupied(_) => {}

                Entry::Vacant(entry) => {
                    let room_guard = registry.join(&room, config);
                    let clone_tx = tx.clone();
                    let room_clone = room.clone();

                    let abort_handle = set.spawn(async move {
                        let outcome = relay(room_guard, clone_tx, config.max_lost_messages).await;

                        (room_clone, outcome)
                    });

                    entry.insert(abort_handle);
                }
            }

            let response = ServerMessage::Joined { room };

            send_server_message(write, response, config).await?;
            Ok(())
        }

        ClientMessage::Leave { room } => {
            let response = if let Some(abort_handle) = subscribers_table.remove(&room) {
                abort_handle.abort();
                ServerMessage::Left { room }
            } else {
                ServerMessage::Error {
                    message: "You are not a member of this room".to_string(),
                }
            };

            send_server_message(write, response, config).await?;
            Ok(())
        }

        ClientMessage::SendMessage { room, text } => {
            if subscribers_table.contains_key(&room) {
                let server_message = ServerMessage::Message {
                    room: room.clone(),
                    text: text.clone(),
                };

                match registry.publish(&room, server_message) {
                    Ok(()) => {
                        println!("Room: {room}, Message sent: {text}");
                        Ok(())
                    }

                    Err(e) => match e {
                        PublishError::NoSubscribers => {
                            println!(
                                "No subscribers are currently receiving messages from this room."
                            );
                            Ok(())
                        }
                        PublishError::RoomNotFound => {
                            println!("The requested room does not exist.");
                            Ok(())
                        }
                    },
                }
            } else {
                let response = ServerMessage::Error {
                    message: format!("You are not a member of the {room} room"),
                };

                send_server_message(write, response, config).await?;
                Ok(())
            }
        }
    }
}

fn reset_idle_timeout(config: Config, sleep: Pin<&mut Sleep>) {
    sleep.reset(Instant::now() + config.idle_timeout);
}

pub async fn run(stream: TcpStream, registry: Registry, config: Config) {
    let ws_stream = match accept_async(stream).await {
        Ok(ws) => {
            println!("Connected to WebSocket");
            ws
        }
        Err(err) => {
            println!("failed to join websocket: {err}");
            return;
        }
    };

    let (mut write, mut read) = ws_stream.split();

    let mut subscribers_table: HashMap<String, AbortHandle> = HashMap::new();
    let mut set = JoinSet::new();

    let (tx, mut rx) = mpsc::channel::<ServerMessage>(config.outbound_capacity);

    let sleep = sleep(config.idle_timeout);
    tokio::pin!(sleep);

    let start = Instant::now() + config.ping_interval;
    let mut interval = interval_at(start, config.ping_interval);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            client_message_to_server = read.next() => {
                match client_message_to_server {
                    Some(Ok(message)) => {
                        if !matches!(message, Message::Close(_)) {
                            reset_idle_timeout(config, sleep.as_mut());
                        }
                        match message {
                            Message::Text(ref text) => {
                                match serde_json::from_str::<ClientMessage>(text) {
                                    Ok(client_message) => {
                                        if let Err(e) = handle_client_message(
                                            &mut write, &registry, config, &mut set, &mut subscribers_table, &tx, client_message,
                                        ).await {
                                            println!("Error while handling client message: {e}");
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        let response = ServerMessage::Error {
                                            message: format!("Deserialization error: {e}"),
                                        };
                                        if let Err(e) = send_server_message(&mut write, response, config).await {
                                            println!("Error while sending server message: {e}");
                                            break;
                                        }
                                    }
                                }
                            }
                            Message::Binary(_) => { }
                            Message::Ping(_) => { reset_idle_timeout(config, sleep.as_mut()); }
                            Message::Pong(_) => { reset_idle_timeout(config, sleep.as_mut()); }

                            Message::Close(_) => {
                            match timeout(config.write_timeout, write.close()).await {
                                Ok(Ok(())) => {
                                    println!("connection closed");
                                    break;
                                }
                                Ok(Err(e)) => {
                                    println!("Error during closing websocket: {e}");
                                    break;
                                }
                                Err(_) => {
                                    println!("Expired timeout, closing connexion");
                                    break;
                                }
                            }
                        }
                        _ => {
                                println!("message not conform");
                            }
                        }
                    }
                    Some(Err(err)) => {
                        println!("failed to read message: {err}");
                        break;
                    }
                    None => {
                        println!("connection closed");
                        break;
                    }
                }
            }

            received_message = rx.recv() => {
                if let Some(message) = received_message
                    && let Err(e) = send_server_message(&mut write, message, config).await {
                        println!("Error while sending server message: {e}");
                        break;
                }
            }

            join_set_result = set.join_next(), if !set.is_empty() => {
                match join_set_result {
                    Some(Ok((room, outcome))) => {
                        match outcome {
                            RelayOutcome::Completed => {
                                subscribers_table.remove(&room);
                            }
                            RelayOutcome::Lagged(n) => {
                                let error_message = ServerMessage::Lagged {
                                    room,
                                    missed: n,
                                };

                                if let Err(e) = send_server_message(&mut write, error_message, config).await {
                                    println!("Error sending disconnect message: {e}");
                                    break;
                                }

                                match timeout(config.write_timeout, write.close()).await {
                                    Ok(Ok(())) => println!("Connection closed"),
                                    Ok(Err(e)) => println!("Error during closing websocket: {e}"),
                                    Err(_) => println!("Timeout while closing connection"),
                                }

                                break;
                            }
                        }
                    }
                    Some(Err(e)) if !e.is_cancelled() => {
                        println!("Relay task ended unexpectedly: {e}");
                    }
                    Some(Err(_)) => {}
                    None => {}
                }
            }

            _wait_sleep_reset = &mut sleep => {
                println!("Client idle timeout expired");
                break;
            }

            _wait_tick = interval.tick() => {
                let ping_frame = Message::Ping("PING".into());

                if let Err(e) = send_ws_frame(&mut write, ping_frame, config).await {
                    println!("Error while sending Ping: {e}");
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;
    use tokio::time::{Duration, sleep};

    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::net::TcpListener;
    use tokio_tungstenite::connect_async;

    use crate::serve;
    use crate::tests::{receive_json, send_json};

    use super::*;

    #[tokio::test]
    async fn return_lagged_if_max_lost_messages_is_reached() {
        let registry = Registry::new();

        let config = Config {
            write_timeout: Duration::from_millis(200),
            broadcast_capacity: 8,
            outbound_capacity: 64,
            max_lost_messages: 2,
            ..Default::default()
        };

        let room_guard = registry.join("rust", config);

        let mess = ServerMessage::Message {
            room: "rust".to_string(),
            text: "hi rust".to_string(),
        };
        for _ in 0..10 {
            let _ = registry.publish("rust", mess.clone());
        }

        let (tx, mut _rx) = mpsc::channel::<ServerMessage>(config.outbound_capacity);

        let result = timeout(
            Duration::from_secs(1),
            relay(room_guard, tx, config.max_lost_messages),
        )
        .await
        .expect("Relay did not stop after reaching the lag threshold");

        assert_eq!(result, RelayOutcome::Lagged(2));
    }

    #[tokio::test]
    async fn notify_client_when_lagged_below_threshold() {
        let registry = Registry::new();

        let config = Config {
            broadcast_capacity: 8,
            max_lost_messages: 3,
            ..Config::default()
        };

        let room_guard = registry.join("rust", config);

        let mess = ServerMessage::Message {
            room: "rust".to_string(),
            text: "hi rust".to_string(),
        };
        for _ in 0..10 {
            let _ = registry.publish("rust", mess.clone());
        }

        let (tx, mut rx) = mpsc::channel::<ServerMessage>(config.outbound_capacity);

        let relay_task =
            tokio::spawn(async move { relay(room_guard, tx, config.max_lost_messages).await });

        let notify_client = timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("No lag notification received")
            .expect("MPSC channel closed");

        assert_eq!(
            notify_client,
            ServerMessage::Lagged {
                room: "rust".to_string(),
                missed: 2,
            }
        );

        for _ in 0..8 {
            let receive = timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("Relay did not forward buffered messages")
                .expect("MPSC channel closed");

            assert_eq!(receive, mess);
        }

        let new_message = ServerMessage::Message {
            room: "rust".to_string(),
            text: "after-lag".to_string(),
        };

        registry.publish("rust", new_message.clone()).unwrap();

        let after_lag_message = timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("Relay did not forward the new message")
            .expect("MPSC channel closed");

        assert_eq!(after_lag_message, new_message);

        relay_task.abort();
    }

    #[tokio::test]
    async fn dead_client_detected() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let config = Config {
            write_timeout: Duration::from_millis(200),
            broadcast_capacity: 8,
            outbound_capacity: 64,
            max_lost_messages: 2,
            ping_interval: Duration::from_millis(50),
            idle_timeout: Duration::from_millis(200),
        };

        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone, config).await;
        });

        let (mut ws, _) = connect_async(url.clone()).await.unwrap();

        let join_room_solo = r#"{"type":"join","room":"solo"}"#;
        send_json(join_room_solo, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "solo",
            })
        );

        timeout(Duration::from_secs(1), async {
            while registry.room_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Dead client was not disconnected");

        assert_eq!(registry.room_count(), 0);
    }

    #[tokio::test]
    async fn conserve_silent_alive_client() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let url = format!("ws://{}", addr);

        let registry = Registry::new();
        let config = Config {
            write_timeout: Duration::from_millis(200),
            broadcast_capacity: 8,
            outbound_capacity: 64,
            max_lost_messages: 2,
            ping_interval: Duration::from_millis(50),
            idle_timeout: Duration::from_millis(200),
        };

        let registry_clone = registry.clone();

        tokio::spawn(async move {
            serve(listener, registry_clone, config).await;
        });

        let (mut ws, _) = connect_async(url.clone()).await.unwrap();

        let join_room_solo = r#"{"type":"join","room":"solo"}"#;
        send_json(join_room_solo, &mut ws).await;
        let response = receive_json(&mut ws).await;

        assert_eq!(
            response,
            serde_json::json!({
                "type": "joined",
                "room": "solo",
            })
        );

        let ping_count = Arc::new(AtomicUsize::new(0));
        let ping_count_clone = Arc::clone(&ping_count);

        let reader = tokio::spawn(async move {
            while let Some(message) = ws.next().await {
                match message {
                    Ok(Message::Ping(_)) => {
                        ping_count_clone.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(Message::Close(_)) => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        });

        sleep(config.idle_timeout * 3).await;

        assert_eq!(registry.room_count(), 1);
        assert!(ping_count.load(Ordering::Relaxed) >= 2);

        reader.abort();
        let _ = reader.await;
    }
}
