//! Menura relay entry point.

use menura_server::{run, Config};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let config = Config::from_env()
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    let listener = TcpListener::bind(&config.listen).await?;
    println!("menura-server listening on {}", listener.local_addr()?);
    if config.password.is_none() {
        eprintln!("menura-server has no credentials configured");
    }
    run(listener, config).await
}
