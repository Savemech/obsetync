mod admin;
mod admin_access;
mod api;
mod backup_check;
mod blocking_io;
mod box_key;
mod bridge;
mod build_identity;
mod bulk;
mod config;
mod crdt;
mod devices;
mod enrollment;
mod enrollment_qr;
mod eph_rotation;
mod error;
mod guard;
mod ignore_match;
mod kem;
mod pack_store;
mod perf;
mod root_head;
mod root_outcome;
mod secure;
mod seq_tracker;
mod state;
mod storage;
mod storage_writer;
mod transport_memory;
mod ws;
mod ws_data;
mod ws_ticket;

use clap::{Parser, Subcommand};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "obsetync-server", about = "ObsetyNC sync server", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print immutable build and wire-protocol provenance as canonical JSON.
    BuildIdentity,
    /// Initialize a new server data directory. Creates the X25519 "box"
    /// keypair clients use for encrypted transport + the directory layout.
    Init {
        /// Path to the data directory.
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Inspect an isolated, stopped backup without modifying its files.
    InspectBackup {
        /// Read-only isolated copy of the complete data directory.
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Permanently clear all vault data, preserving identity and enrolled devices.
    /// Stop the server first; `just clean-server` handles the offline sequence.
    ClearVaultData {
        #[arg(long)]
        data_dir: PathBuf,
        /// Separate, stopped and tested copy of the complete data directory.
        #[arg(long)]
        backup_dir: PathBuf,
        /// Repeat the absolute data directory to confirm permanent removal.
        #[arg(long)]
        confirm_clear: PathBuf,
    },
    /// Print the server's X25519 public key (base64). Useful for ops /
    /// verifying what clients will see during enrollment.
    ShowBoxPub {
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// Run the sync server.
    Run {
        /// Path to the data directory.
        #[arg(long)]
        data_dir: PathBuf,
        /// Bind the sync listener to this address.
        #[arg(long, default_value = "0.0.0.0")]
        bind_address: IpAddr,
        /// Admin bind address (loopback by default).
        #[arg(long, default_value = "127.0.0.1")]
        admin_bind_address: IpAddr,
        /// Permit non-loopback admin with an explicit browser origin.
        #[arg(long)]
        allow_remote_admin: bool,
        /// Exact browser origin for authenticated admin access.
        #[arg(long)]
        admin_origin: Option<String>,
        /// Sync API port (default: 27182).
        #[arg(long, default_value = "27182")]
        sync_port: u16,
        /// Admin GUI port (default: 27183).
        #[arg(long, default_value = "27183")]
        admin_port: u16,
    },
    /// Probe /health of a running server and exit 0/1. Intended for
    /// container HEALTHCHECKs — the hardened runtime image has no curl.
    Healthcheck {
        /// URL to probe.
        #[arg(long, default_value = "http://127.0.0.1:27182/health")]
        url: String,
    },
}

#[tokio::main]
async fn main() {
    // Log level via RUST_LOG (standard tracing env). Defaults to `info` for
    // the server's own spans and `warn` for everything else, so the container
    // output is readable without being noisy. Examples:
    //   RUST_LOG=sync_server=debug      → per-request details
    //   RUST_LOG=sync_server=trace      → includes plaintext body sizes etc.
    //   RUST_LOG=warn                   → quiet; only problems
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("sync_server=info,warn"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let cli = Cli::parse();

    match cli.command {
        Command::BuildIdentity => println!("{}", build_identity::canonical_json()),
        Command::Init { data_dir } => {
            if let Err(e) = cmd_init(&data_dir) {
                tracing::error!("init failed: {}", e);
                std::process::exit(1);
            }
        }
        Command::InspectBackup { data_dir } => {
            if let Err(e) = backup_check::inspect(&data_dir, &mut std::io::stdout()).await {
                eprintln!("backup inspection incomplete: {e}");
                std::process::exit(1);
            }
        }
        Command::ClearVaultData {
            data_dir,
            backup_dir,
            confirm_clear,
        } => {
            if let Err(e) = cmd_clear_vault_data(&data_dir, &backup_dir, &confirm_clear).await {
                tracing::error!("vault cleanup failed; keep the server stopped: {}", e);
                std::process::exit(1);
            }
        }
        Command::ShowBoxPub { data_dir } => {
            if let Err(e) = cmd_show_box_pub(&data_dir) {
                tracing::error!("show-box-pub failed: {}", e);
                std::process::exit(1);
            }
        }
        Command::Run {
            data_dir,
            bind_address,
            admin_bind_address,
            allow_remote_admin,
            admin_origin,
            sync_port,
            admin_port,
        } => {
            if let Err(e) = cmd_run(
                &data_dir,
                bind_address,
                admin_bind_address,
                allow_remote_admin,
                admin_origin,
                sync_port,
                admin_port,
            )
            .await
            {
                tracing::error!("server failed: {}", e);
                std::process::exit(1);
            }
        }
        Command::Healthcheck { url } => match cmd_healthcheck(&url).await {
            Ok(()) => {}
            Err(e) => {
                eprintln!("healthcheck failed: {}", e);
                std::process::exit(1);
            }
        },
    }
}

async fn cmd_healthcheck(url: &str) -> Result<(), Box<dyn std::error::Error>> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let rest = url
        .strip_prefix("http://")
        .ok_or("healthcheck expects an http:// URL")?;
    if rest.bytes().any(|b| b.is_ascii_control() || b == b' ') {
        return Err("invalid healthcheck URL".into());
    }
    let (host_port, path) = match rest.split_once('/') {
        Some((hp, p)) => (hp, format!("/{}", p)),
        None => (rest, "/health".to_string()),
    };

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut stream = tokio::net::TcpStream::connect(host_port).await?;
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await?;

        let mut line = Vec::new();
        BufReader::new(stream.take(4096))
            .read_until(b'\n', &mut line)
            .await?;
        if !line.ends_with(b"\r\n")
            || !(line.starts_with(b"HTTP/1.1 200 ") || line.starts_with(b"HTTP/1.0 200 "))
        {
            return Err("unexpected HTTP healthcheck status line".into());
        }
        Ok(())
    })
    .await?
}

/// Hold through every write. Concurrent older binaries still require an operator stop.
fn writer_lock(data_dir: &Path) -> Result<std::fs::File, Box<dyn std::error::Error>> {
    #[cfg(unix)]
    let owner = std::fs::File::open(data_dir)?;
    #[cfg(not(unix))]
    let owner = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(data_dir.join(".writer.lock"))?;
    owner.try_lock().map_err(|_| {
        "cannot lock the data directory; stop other writers and check filesystem locking"
    })?;
    Ok(owner)
}

fn cmd_init(data_dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::create_dir_all(data_dir)?;
    let _writer = writer_lock(data_dir)?;
    let layout = storage::StorageLayout::new(data_dir);
    layout.init_directories()?;

    let (_priv, pub_key) = box_key::init_box_keypair(&layout)?;
    let config = config::ServerConfig::new(data_dir.to_path_buf());
    config.save()?;

    use base64::prelude::*;
    let pub_b64 = BASE64_STANDARD.encode(pub_key.as_bytes());

    println!("Server initialized at {}", data_dir.display());
    println!();
    println!("  Box public key: {}", pub_b64);
    println!("  Compare this public key with 'Verify the server key' in the plugin before starting sync.");
    println!("  To see the key again, use sync-server show-box-pub --data-dir <DATA_DIR>");
    println!();
    println!("Start the server with");
    println!("  sync-server run --data-dir <DATA_DIR>");
    Ok(())
}

fn cmd_show_box_pub(data_dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let layout = storage::StorageLayout::new(data_dir);
    let pub_b64 = box_key::load_box_pub_base64(&layout)?;
    println!("{}", pub_b64);
    Ok(())
}

async fn cmd_clear_vault_data(
    data_dir: &Path,
    backup_dir: &Path,
    confirm_clear: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if !data_dir.is_absolute() || data_dir.as_os_str() != confirm_clear.as_os_str() {
        return Err("confirm the exact absolute data directory".into());
    }
    let _writer = writer_lock(data_dir)?;
    let layout = storage::StorageLayout::new(data_dir);
    backup_check::check_for_clear(data_dir, backup_dir).await?;
    layout.clear_vault_data()?;
    println!("Vault data cleared; server identity and enrolled devices preserved.");
    Ok(())
}

async fn cmd_run(
    data_dir: &Path,
    bind_address: IpAddr,
    admin_bind_address: IpAddr,
    allow_remote_admin: bool,
    admin_origin: Option<String>,
    sync_port: u16,
    admin_port: u16,
) -> Result<(), Box<dyn std::error::Error>> {
    let _writer = writer_lock(data_dir)?;
    let config = config::ServerConfig::load(data_dir)?;
    storage::StorageLayout::new(&config.data_dir).protect_credential_directories()?;
    let access = admin_access::AdminAccess::new(
        admin_bind_address,
        allow_remote_admin,
        admin_origin,
        std::env::var("OBSETYNC_ADMIN_LAN_IP")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| s.parse())
            .transpose()?,
        std::env::var("OBSETYNC_ADMIN_PASSWORDLESS_CIDR")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| s.parse())
            .transpose()?,
        &config.data_dir,
    )?;
    let state = Arc::new(state::AppState::new(config));
    eph_rotation::spawn_rotation_task(state.eph.clone());

    let sync_app = api::sync_router(state.clone());

    let admin_addr = SocketAddr::new(admin_bind_address, admin_port);
    let admin_listener = tokio::net::TcpListener::bind(&admin_addr).await?;
    let admin_addr = admin_listener.local_addr()?;

    let sync_addr = SocketAddr::new(bind_address, sync_port);
    let sync_listener = tokio::net::TcpListener::bind(&sync_addr).await?;
    let sync_addr = sync_listener.local_addr()?;
    let sync_hint = admin::SyncUrlHint(access.suggested_sync_url(sync_addr).unwrap_or_default());
    let admin_app = admin::admin_router(state.clone())
        .layer(axum::Extension(sync_hint))
        .layer(axum::middleware::from_fn_with_state(
            access,
            admin_access::protect,
        ));

    println!("Sync API:  http://{} (AEAD-encrypted payloads)", sync_addr);
    println!("Admin GUI: http://{}", admin_addr);

    tracing::info!(
        sync = %sync_addr,
        admin = %admin_addr,
        data_dir = %data_dir.display(),
        "server listening (HTTP + WS: X25519 + ML-KEM-768 + HKDF-SHA256 + AES-256-GCM)"
    );

    // Coalesce request-hot last_seen atomics into durable metadata at a fixed
    // cadence. This uses reserved control capacity, never the bulk read pool.
    {
        let state = state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                let registry = state.devices.clone();
                match state
                    .control_io
                    .run(move || registry.flush_last_seen(false))
                    .await
                {
                    Ok(Ok(flushed)) if flushed > 0 => {
                        tracing::debug!(flushed, "devices: persisted last_seen batch");
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "devices: last_seen flush failed");
                    }
                    Err(error) => {
                        tracing::warn!(%error, "devices: last_seen flush unavailable");
                    }
                }
            }
        });
    }

    // Background: rotate revoked devices out completely after the TTL (default
    // 30 days; OBSETYNC_REVOKED_TTL_DAYS to tune). Runs on startup, then hourly.
    {
        let state = state.clone();
        let ttl_secs = std::env::var("OBSETYNC_REVOKED_TTL_DAYS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(30)
            .saturating_mul(86_400);
        tokio::spawn(async move {
            loop {
                let registry = state.devices.clone();
                match state
                    .control_io
                    .run(move || registry.purge_expired_revoked(ttl_secs))
                    .await
                {
                    Ok(Ok(removed)) if removed > 0 => {
                        tracing::info!(removed, "devices: rotated out expired revoked devices");
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "devices: revoked-device purge failed");
                    }
                    Err(error) => {
                        tracing::warn!(%error, "devices: revoked-device purge unavailable");
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
            }
        });
    }

    tokio::select! {
        r = axum::serve(sync_listener, sync_app) => {
            r.map_err(|e| std::io::Error::new(e.kind(), format!("sync server: {e}")))?;
        }
        r = axum::serve(admin_listener, admin_app.into_make_service_with_connect_info::<SocketAddr>()) => {
            r.map_err(|e| std::io::Error::new(e.kind(), format!("admin server: {e}")))?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[tokio::test]
    async fn healthcheck_uses_the_http_status_before_connection_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (status, healthy) in [
            ("HTTP/1.1 200 OK", true),
            ("HTTP/1.0 200 ", true),
            ("HTTP/1.1 503 expected 200 here", false),
            ("garbage 200 OK", false),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = async {
                let (mut peer, _) = listener.accept().await.unwrap();
                let request = b"GET /health HTTP/1.1\r\n";
                let mut received = vec![0; request.len()];
                peer.read_exact(&mut received).await.unwrap();
                assert_eq!(received, request);
                peer.write_all(format!("{status}\r\n").as_bytes())
                    .await
                    .unwrap();
                peer
            };
            let (_, result) = tokio::join!(server, cmd_healthcheck(&url));
            assert_eq!(result.is_ok(), healthy, "{status}");
        }
    }

    #[tokio::test]
    async fn clear_vault_data_rejects_an_uninitialized_directory() {
        let dir = tempfile::tempdir().unwrap();
        let content = dir.path().join("content");
        std::fs::create_dir(&content).unwrap();
        std::fs::write(content.join("keep"), b"unrelated data").unwrap();
        let backup = tempfile::tempdir().unwrap();
        cmd_init(backup.path()).unwrap();
        assert!(cmd_clear_vault_data(dir.path(), backup.path(), dir.path())
            .await
            .is_err());
        assert_eq!(
            std::fs::read(content.join("keep")).unwrap(),
            b"unrelated data"
        );
    }

    #[test]
    fn bind_address_defaults_keep_admin_local() {
        let cli = Cli::try_parse_from(["obsetync-server", "run", "--data-dir", "/fixture"])
            .expect("default run options");
        let Command::Run {
            bind_address,
            admin_bind_address,
            allow_remote_admin,
            sync_port,
            admin_port,
            ..
        } = cli.command
        else {
            panic!("expected run command");
        };
        assert_eq!(bind_address, "0.0.0.0".parse::<IpAddr>().unwrap());
        assert_eq!(admin_bind_address, "127.0.0.1".parse::<IpAddr>().unwrap());
        assert!(!allow_remote_admin);
        assert_eq!((sync_port, admin_port), (27182, 27183));
    }

    #[test]
    fn bind_address_accepts_loopback_and_ephemeral_ports() {
        for address in ["127.0.0.1", "::1"] {
            let cli = Cli::try_parse_from([
                "obsetync-server",
                "run",
                "--data-dir",
                "/fixture",
                "--bind-address",
                address,
                "--sync-port",
                "0",
                "--admin-port",
                "0",
            ])
            .expect("explicit loopback run options");
            let Command::Run {
                bind_address,
                sync_port,
                admin_port,
                ..
            } = cli.command
            else {
                panic!("expected run command");
            };
            assert_eq!(bind_address, address.parse::<IpAddr>().unwrap());
            assert_eq!((sync_port, admin_port), (0, 0));
        }
    }

    #[test]
    fn bind_address_rejects_hostnames_and_malformed_addresses() {
        for address in ["localhost", "127.0.0.1:27182", "999.1.1.1"] {
            assert!(Cli::try_parse_from([
                "obsetync-server",
                "run",
                "--data-dir",
                "/fixture",
                "--bind-address",
                address,
            ])
            .is_err());
        }
    }
}
