//! Owner-only control channel. The status port remains strictly read-only.
use super::Command;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    fs, io,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

fn socket_path(root: &Path) -> PathBuf {
    let root = std::env::current_dir()
        .ok()
        .and_then(|cwd| root.strip_prefix(cwd).ok())
        .unwrap_or(root);
    root.join("auth.sock")
}

/// Called only after the broker has acquired the exclusive database lock.
pub fn bind(root: &Path) -> Result<UnixListener> {
    let path = socket_path(root);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            ensure!(meta.file_type().is_socket(), "auth.sock is not a socket");
            fs::remove_file(&path)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let listener = UnixListener::bind(&path).context("bind local MQTT auth socket")?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

fn check_owner(stream: &UnixStream) -> Result<()> {
    ensure!(
        stream.peer_cred()?.uid() == rustix::process::geteuid().as_raw(),
        "auth control requires the broker's OS user"
    );
    Ok(())
}

async fn read(stream: &mut UnixStream, limit: usize) -> Result<Vec<u8>> {
    let len = stream.read_u32().await? as usize;
    ensure!(len <= limit, "auth frame too large");
    let mut bytes = vec![0; len];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn write(stream: &mut UnixStream, bytes: &[u8]) -> Result<()> {
    stream.write_u32(bytes.len().try_into()?).await?;
    stream.write_all(bytes).await?;
    Ok(())
}

// Console changes carry the version seen by the operator. CLI commands
// retain their original wire representation.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckedChange {
    pub expected_version: u64,
    pub change: Command,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
pub enum Request<T> {
    Policy(Command),
    Checked(CheckedChange),
    Console { console: T },
    Clients(T),
}

pub async fn receive<T: serde::de::DeserializeOwned>(
    stream: &mut UnixStream,
) -> Result<Request<T>> {
    check_owner(stream)?;
    let bytes = timeout(Duration::from_secs(3), read(stream, 128 * 1024)).await??;
    serde_json::from_slice(&bytes).map_err(|_| anyhow::anyhow!("invalid MQTT control request"))
}

pub async fn reply(stream: &mut UnixStream, result: Result<Value>) -> Result<()> {
    let reply = result.map_err(|e| e.to_string());
    let bytes = serde_json::to_vec(&reply)?;
    timeout(Duration::from_secs(3), write(stream, &bytes)).await?
}

pub async fn request(root: &Path, command: &impl serde::Serialize) -> Result<Value> {
    timeout(Duration::from_secs(10), async {
        let mut stream = UnixStream::connect(socket_path(root))
            .await
            .context("check MOTEMQ_DATA_DIR and start the broker first")?;
        check_owner(&stream)?;
        write(&mut stream, &serde_json::to_vec(command)?).await?;
        let reply: Result<Value, String> =
            serde_json::from_slice(&read(&mut stream, 1024 * 1024).await?)?;
        reply.map_err(anyhow::Error::msg)
    })
    .await
    .context("control request timed out; check the current state before retrying")?
}
