//! Status uses the read-only status port. Auth operations require a local OS identity.
use anyhow::Result;

#[cfg(unix)]
mod auth;

#[cfg(unix)]
mod clients;
#[cfg(unix)]
mod retained;
#[cfg(unix)]
mod subscriptions;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [cmd] if cmd == "status" => {
            let snapshot = motemq_core::StatusClient::from_env()?.overview().await?;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
        }
        #[cfg(unix)]
        [cmd, rest @ ..] if cmd == "auth" => auth::run(rest).await?,
        #[cfg(unix)]
        [cmd, rest @ ..] if cmd == "clients" => clients::run(rest).await?,
        #[cfg(unix)]
        [cmd, rest @ ..] if cmd == "subscriptions" => subscriptions::run(rest).await?,
        #[cfg(unix)]
        [cmd, rest @ ..] if cmd == "retained" => retained::run(rest).await?,
        _ => anyhow::bail!(
            "usage: motemqctl status | clients ... | subscriptions ... | retained ... | auth ..."
        ),
    }
    Ok(())
}
