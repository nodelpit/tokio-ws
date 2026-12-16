use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::broadcast::{self, Receiver, Sender};

use crate::Config;
use crate::protocol::ServerMessage;

#[derive(Clone)]
struct SharedTable {
    shared_table: Arc<Mutex<HashMap<String, Sender<ServerMessage>>>>,
}

impl SharedTable {
    fn new() -> Self {
        Self {
            shared_table: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    pub fn remove_if_no_receivers(&self, room: &str) {
        let mut lock_st = match self.shared_table.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };

        let receiver_count = match lock_st.get(room) {
            Some(s) => s.receiver_count(),

            None => 0,
        };

        if receiver_count == 0 {
            lock_st.remove(room);
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Sender<ServerMessage>>> {
        self.shared_table.lock().unwrap()
    }
}

#[derive(Clone)]
pub struct Registry {
    shared_table: SharedTable,
}

pub struct RoomGuard {
    shared_table: SharedTable,
    receiver: Option<Receiver<ServerMessage>>,
    pub room: String,
}

#[derive(Debug)]
pub enum PublishError {
    RoomNotFound,
    NoSubscribers,
}

impl Drop for RoomGuard {
    fn drop(&mut self) {
        drop(self.receiver.take());
        self.shared_table.remove_if_no_receivers(&self.room);
    }
}

impl RoomGuard {
    pub async fn recv(&mut self) -> Result<ServerMessage, broadcast::error::RecvError> {
        self.receiver
            .as_mut()
            .expect("RoomGuard receiver missing")
            .recv()
            .await
    }

    #[cfg(test)]
    fn try_recv(&mut self) -> Result<ServerMessage, broadcast::error::TryRecvError> {
        self.receiver
            .as_mut()
            .expect("RoomGuard receiver failed")
            .try_recv()
    }
}

impl Registry {
    pub fn new() -> Self {
        Registry {
            shared_table: SharedTable::new(),
        }
    }

    pub fn join(&self, room: &str, config: Config) -> RoomGuard {
        let mut lock_st = self.shared_table.lock();

        let room_connect = lock_st.entry(room.to_string()).or_insert_with(|| {
            let (tx, _rx) = broadcast::channel::<ServerMessage>(config.broadcast_capacity);
            tx
        });

        RoomGuard {
            shared_table: self.shared_table.clone(),
            receiver: Some(room_connect.subscribe()),
            room: room.to_string(),
        }
    }

    pub fn publish(&self, room: &str, mess: ServerMessage) -> Result<(), PublishError> {
        let lock_st = self.shared_table.lock();

        match lock_st.get(room) {
            Some(s) => {
                let clone_sender = s.clone();

                drop(lock_st);

                clone_sender
                    .send(mess)
                    .map(|_| ())
                    .map_err(|_| PublishError::NoSubscribers)
            }
            None => Err(PublishError::RoomNotFound),
        }
    }

    #[cfg(test)]
    pub(crate) fn room_count(&self) -> usize {
        let lock_st = self.shared_table.lock();

        lock_st.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Barrier;

    #[test]
    fn join_non_existant_room_creates_one() {
        let registry = Registry::new();
        let config = Config::default();

        let _recv1 = registry.join("room1", config);

        let room_count = registry.room_count();

        assert_eq!(room_count, 1);

        let _recv2 = registry.join("room1", config);

        let room_count = registry.room_count();

        assert_eq!(room_count, 1);
    }

    #[tokio::test]
    async fn two_subscriber_recv_same_mess() {
        let registry = Registry::new();
        let config = Config::default();

        let mut recv1 = registry.join("room1", config);
        let mut recv2 = registry.join("room1", config);

        let mess = ServerMessage::Message {
            room: "room1".into(),
            text: "hi room1".into(),
        };

        registry.publish("room1", mess.clone()).unwrap();

        let recv_mess1 = recv1.recv().await.unwrap();
        let recv_mess2 = recv2.recv().await.unwrap();

        assert_eq!(recv_mess1, mess);
        assert_eq!(recv_mess2, mess);
    }

    #[tokio::test]
    async fn room2_member_shouldnt_recv_room1_mess() {
        let registry = Registry::new();
        let config = Config::default();

        let mut recv1 = registry.join("room1", config);
        let mut recv2 = registry.join("room2", config);

        let mess = ServerMessage::Message {
            room: "room1".into(),
            text: "hi room1".into(),
        };

        registry.publish("room1", mess.clone()).unwrap();

        let recv_mess1 = recv1.recv().await.unwrap();
        let recv_mess2 = recv2.try_recv();

        assert_eq!(recv_mess1, mess);

        assert!(matches!(
            recv_mess2,
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn member_leave_room_shouldnt_delete_it() {
        let registry = Registry::new();
        let config = Config::default();

        let recv1 = registry.join("room1", config);
        let _recv2 = registry.join("room1", config);

        drop(recv1);

        let room_count = registry.room_count();

        assert_eq!(room_count, 1);
    }

    #[test]
    fn last_member_leave_delete_room() {
        let registry = Registry::new();
        let config = Config::default();

        let recv1 = registry.join("room1", config);

        drop(recv1);

        let room_count = registry.room_count();

        assert_eq!(room_count, 0);
    }

    #[test]
    fn join_room_after_delete_recreate_it() {
        let registry = Registry::new();
        let config = Config::default();

        let recv1 = registry.join("room1", config);

        drop(recv1);

        let room_count = registry.room_count();

        assert_eq!(room_count, 0);

        let _recv2 = registry.join("room1", config);

        let room_count = registry.room_count();

        assert_eq!(room_count, 1);
    }

    #[test]
    fn publish_in_non_existant_room_return_err() {
        let registry = Registry::new();

        let mess = ServerMessage::Message {
            room: "room1".into(),
            text: "hi room1".into(),
        };

        let result = registry.publish("room1", mess);

        assert!(matches!(result, Err(PublishError::RoomNotFound)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_join_leave() {
        const N: usize = 100;

        let registry = Registry::new();
        let config = Config::default();

        let mut task_list = Vec::new();

        let barrier1 = Arc::new(Barrier::new(N + 1));
        let barrier2 = Arc::new(Barrier::new(N + 1));

        for _ in 0..N {
            let registry_clone = registry.clone();
            let barrier1_clone = Arc::clone(&barrier1);
            let barrier2_clone = Arc::clone(&barrier2);

            let t = tokio::spawn(async move {
                let _recv1 = registry_clone.join("room1", config);

                barrier1_clone.wait().await;
                barrier2_clone.wait().await;
            });
            task_list.push(t);
        }

        barrier1.wait().await;
        assert_eq!(registry.room_count(), 1);

        barrier2.wait().await;

        for task in task_list {
            task.await.unwrap();
        }
        assert_eq!(registry.room_count(), 0);
    }
}
