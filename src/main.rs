use tokio::net::TcpListener;
use tokio_ws::{Config, run};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let listener = TcpListener::bind("127.0.0.1:3000").await?;

    run(listener, config).await;

    Ok(())
}
