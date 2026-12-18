#[tokio::main]
async fn main() -> anyhow::Result<()> {
    locktender_cli::run().await
}
