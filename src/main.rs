use andruha_websocket_gateway::{ServiceError, run};

#[tokio::main]
async fn main() -> Result<(), ServiceError> {
    run().await
}
