use std::time::Duration;

#[derive(Debug, Copy, Clone)]
pub struct Config {
    pub write_timeout: Duration,
    pub broadcast_capacity: usize,
    pub outbound_capacity: usize,
    pub max_lost_messages: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            write_timeout: Duration::from_secs(3),
            broadcast_capacity: 256,
            outbound_capacity: 64,
            max_lost_messages: 70,
        }
    }
}
