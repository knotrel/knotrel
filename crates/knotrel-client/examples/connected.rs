//! Asks a running Knotrel server whether two nodes are connected.
//!
//! ```text
//! cargo run -p knotrel-client --example connected
//! KNOTREL_URL=http://127.0.0.1:9000 cargo run -p knotrel-client --example connected
//! ```
//!
//! It links nodes 1 and 2 in the server's default graph, then asks whether
//! they are connected, and prints the answer.

use knotrel_client::Client;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), knotrel_client::Error> {
    let url = std::env::var("KNOTREL_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned());
    let client = Client::new(&url)?;
    let graph = client.default_graph();
    graph.link(1, 2).await?;
    let connected = graph.connected(1, 2).await?;
    println!("1 and 2 connected: {connected}");
    Ok(())
}
