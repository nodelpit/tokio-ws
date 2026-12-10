use futures_util::{Sink, SinkExt, StreamExt};
use std::collections::{HashMap, hash_map::Entry};
use std::ops::ControlFlow;
use tokio::net::TcpStream;
use tokio::sync::{broadcast::error::RecvError, mpsc};
use tokio::task::{AbortHandle, JoinSet};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use crate::protocol::{ClientMessage, ServerMessage};
use crate::rooms::{PublishError, Registry, RoomGuard};

async fn send_server_message<W>(
    write: &mut W,
    response: ServerMessage,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    W: Sink<Message> + Unpin,
    W::Error: std::error::Error + Send + Sync + 'static,
{
    let serialized = serde_json::to_string(&response)?;
    write.send(Message::Text(serialized.into())).await?;

    Ok(())
}

async fn relay(mut room_guard: RoomGuard, tx: mpsc::Sender<ServerMessage>) {
    loop {
        match room_guard.recv().await {
            Ok(message) => {
                if tx.send(message).await.is_err() {
                    break;
                }
            }
            Err(RecvError::Lagged(n)) => {
                println!("Delay in receiving messages, {n} missed messages")
            }
            Err(RecvError::Closed) => {
                println!("Connexion closed");
                break;
            }
        }
    }
}

async fn handle_client_message<W>(
    write: &mut W,
    registry: &Registry,
    set: &mut JoinSet<String>,
    subscribers_table: &mut HashMap<String, AbortHandle>,
    tx: &mpsc::Sender<ServerMessage>,
    client_message: ClientMessage,
) -> ControlFlow<()>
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
                    let room_guard = registry.join(&room);
                    let clone_tx = tx.clone();
                    let room_clone = room.clone();

                    let abort_handle = set.spawn(async move {
                        relay(room_guard, clone_tx).await;

                        room_clone
                    });

                    entry.insert(abort_handle);
                }
            }

            let response = ServerMessage::Joined { room };

            if let Err(e) = send_server_message(write, response).await {
                println!("Error while sending Joined response: {e}");
                return ControlFlow::Break(());
            }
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

            if let Err(e) = send_server_message(write, response).await {
                println!("Error while sending server message: {e}");
                return ControlFlow::Break(());
            }
        }

        ClientMessage::SendMessage { room, text } => {
            if subscribers_table.contains_key(&room) {
                let server_message = ServerMessage::Message {
                    room: room.clone(),
                    text: text.clone(),
                };

                match registry.publish(&room, server_message) {
                    Ok(()) => println!("Room: {room}, Message sent: {text}"),

                    Err(e) => match e {
                        PublishError::NoSubscribers => {
                            println!(
                                "No subscribers are currently receiving messages from this room."
                            );
                        }
                        PublishError::RoomNotFound => {
                            println!("The requested room does not exist.");
                        }
                    },
                }
            } else {
                let response = ServerMessage::Error {
                    message: format!("You are not a member of the {room} room"),
                };

                if let Err(e) = send_server_message(write, response).await {
                    println!("Error while sending server message: {e}");
                    return ControlFlow::Break(());
                }
            }
        }
    }

    ControlFlow::Continue(())
}

pub async fn run(stream: TcpStream, registry: Registry) {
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

    let (tx, mut rx) = mpsc::channel::<ServerMessage>(100);

    loop {
        tokio::select! {
            client_message_to_server = read.next() => {
                match client_message_to_server {
                    Some(Ok(message)) => match message {
                        Message::Text(ref text) => {
                            match serde_json::from_str::<ClientMessage>(text) {
                                Ok(client_message) => {
                                    if let ControlFlow::Break(()) = handle_client_message(
                                        &mut write,
                                        &registry,
                                        &mut set,
                                        &mut subscribers_table,
                                        &tx,
                                        client_message,
                                    ).await {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    let response = ServerMessage::Error {
                                        message: format!("Deserialization error: {e}"),
                                    };

                                    if let Err(e) = send_server_message(&mut write, response).await {
                                        println!("Error while sending server message: {e}");
                                        break;
                                    }
                                }
                            }
                        }
                        Message::Close(_) => {
                            match write.close().await {
                                Ok(()) => {
                                    println!("connection closed");
                                    break;
                                }
                                Err(e) => {
                                    println!("Error during closing websocket: {e}");
                                    break;
                                }
                            }
                        }
                        _ => {
                            println!("message not conform");
                        }
                    },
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
                    && let Err(e) = send_server_message(&mut write, message).await {
                        println!("Error while sending server message: {e}");
                        break;
                }
            }

            join_set_result = set.join_next(), if !set.is_empty() => {
                match join_set_result {
                    Some(Ok(room)) => {
                        subscribers_table.remove(&room);
                    }
                    Some(Err(e)) => {
                        if e.is_cancelled() {
                        } else {
                            println!("Relay task failed: {e}");
                        }
                    }
                    None => {}
                }
            }
        }
    }
}
