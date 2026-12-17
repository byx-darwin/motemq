//! Offline conversion tool. Only this opt-in binary opens the legacy SQLite file.
use anyhow::{Context, Result, ensure};
use mqtt_router::import_sessions;
use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};
use std::path::PathBuf;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let root = std::env::var_os("MOTEMQ_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| ".local/broker".into());
    ensure!(
        !root.join("sessions.rocksdb").try_exists()?,
        "RocksDB sessions detected alongside SQLite; verify the newer data and run 'make migrate-rocksdb'"
    );
    let source = root.join("sessions.sqlite3");
    let options = SqliteConnectOptions::new()
        .filename(&source)
        .read_only(true);
    let mut conn = SqliteConnection::connect_with(&options)
        .await
        .with_context(|| format!("open {} read-only", source.display()))?;
    // Hold a consistent read transaction through the destination commit.
    let mut tx = conn.begin().await?;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&mut *tx)
        .await?;
    ensure!(
        (1..=2).contains(&version),
        "unsupported SQLite version {version}"
    );
    let last_active = if version == 2 {
        sqlx::query_scalar::<_, i64>("SELECT last_ms FROM broker_clock WHERE singleton=1")
            .fetch_optional(&mut *tx)
            .await?
            .map(u64::try_from)
            .transpose()?
    } else {
        None
    };
    let records = sqlx::query_as("SELECT client, body FROM sessions")
        .fetch_all(&mut *tx)
        .await?;
    let count = records.len();
    ensure!(
        version == 1 || count == 0 || last_active.is_some(),
        "missing SQLite broker clock"
    );
    import_sessions(&root, records, last_active).await?;
    tx.commit().await?;
    println!("Imported {count} MQTT sessions into Fjall. SQLite source unchanged.");
    Ok(())
}
