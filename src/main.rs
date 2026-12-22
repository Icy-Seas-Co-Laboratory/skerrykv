use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use skerrykv::{
    config::Config,
    engine::Store,
    server::{self, Frame},
};
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    net::IpAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{filter::filter_fn, prelude::*};

#[derive(Parser)]
#[command(
    name = "skerry",
    version,
    about = "Durable content-addressed object storage"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create a configuration and initialize a storage directory.
    Init {
        #[arg(long, default_value = ".")]
        path: PathBuf,
    },
    /// Run the SkerryKV HTTP service.
    Serve {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(long)]
        tui: bool,
    },
    /// Attach the terminal dashboard to a running service.
    Tui {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Probe service health; exits unsuccessfully when the service is unhealthy.
    Health {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Probe whether storage is ready to serve requests.
    Ready {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// List persisted index generations.
    Indexes {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Show the health and measured counters of a running service.
    Status {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
        #[arg(long)]
        json: bool,
    },
    /// Request a graceful shutdown of a running service.
    Stop {
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Delete an object using the service administrator credential.
    Delete {
        hash: String,
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Delete multiple objects using the service administrator credential.
    BatchDelete {
        /// One or more 64-character BLAKE3 hex digests.
        #[arg(required = true)]
        hashes: Vec<String>,
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Run one online garbage collection pass with the service administrator credential.
    Gc {
        #[arg(long)]
        force: bool,
        /// Estimate the work and potential disk savings without collecting.
        #[arg(long, visible_alias = "dry-run")]
        estimate: bool,
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Upgrade an offline store to the current mutation format.
    Upgrade {
        #[arg(long, default_value = "./data")]
        path: PathBuf,
    },
    /// Rewrite an offline store to reclaim obsolete data.
    Vacuum {
        #[arg(long, default_value = "./data")]
        path: PathBuf,
        #[arg(long)]
        dry_run: bool,
    },
    /// Verify segment integrity offline.
    Verify {
        #[arg(long, default_value = "./data")]
        path: PathBuf,
    },
    /// Rebuild the hash index from stored segments.
    RebuildIndex {
        #[arg(long, default_value = "./data")]
        path: PathBuf,
        #[arg(long)]
        salvage: bool,
    },
    /// Import supported segment data into this store.
    ImportSegments {
        #[arg(long)]
        source: PathBuf,
        #[arg(long, default_value = "./data")]
        path: PathBuf,
    },
    /// Run an in-process storage workload benchmark.
    Bench {
        #[arg(long, default_value = "./skerry-bench-data")]
        path: PathBuf,
        #[arg(long, default_value_t = 16)]
        objects: usize,
        #[arg(long, default_value_t = 20 * 1024)]
        bytes: usize,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long)]
        mixed: bool,
        #[arg(long)]
        suite: bool,
    },
    /// Show live cache counters.
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
        #[arg(
            long = "connect",
            alias = "url",
            default_value = "http://127.0.0.1:7788"
        )]
        connect: String,
    },
    /// Connect MCP clients to a running SkerryKV service.
    Mcp {
        #[command(subcommand)]
        command: McpCommand,
    },
}
#[derive(Subcommand)]
enum McpCommand {
    /// Bridge MCP stdio to the service's Streamable HTTP MCP endpoint.
    Stdio {
        #[arg(long = "connect", default_value = "http://127.0.0.1:7788")]
        connect: String,
        #[arg(long = "http-path", default_value = "/mcp")]
        http_path: String,
    },
    /// Show measured MCP service counters.
    Status {
        #[arg(long = "connect", default_value = "http://127.0.0.1:7788")]
        connect: String,
    },
}
#[derive(Subcommand)]
enum CacheCommand {
    Stats,
    Clear,
}

fn safe_diagnostic(metadata: &tracing::Metadata<'_>) -> bool {
    ![
        "rmcp",
        "reqwest",
        "hyper",
        "h2",
        "tower_http",
        "fjall",
        "lsm_tree",
        "lsm-tree",
    ]
    .iter()
    .any(|prefix| metadata.target().starts_with(prefix))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let (configured_level, log_file) = logging_setup(&cli.command)?;
    let filter = if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
    } else {
        tracing_subscriber::EnvFilter::try_new(configured_level)
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
    };
    // Payload-bearing dependency logs are forbidden even when a more specific
    // RUST_LOG directive asks for them. This layer cannot be overridden by it.
    match log_file {
        Some(writer) => tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_target(false)
                    .with_ansi(false)
                    .with_writer(writer)
                    .with_filter(filter_fn(safe_diagnostic)),
            )
            .init(),
        None if matches!(
            &cli.command,
            Command::Mcp {
                command: McpCommand::Stdio { .. }
            }
        ) =>
        {
            tracing_subscriber::registry()
                .with(filter)
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_target(false)
                        .with_writer(io::stderr)
                        .with_filter(filter_fn(safe_diagnostic)),
                )
                .init()
        }
        None => tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .with_target(false)
                    .with_filter(filter_fn(safe_diagnostic)),
            )
            .init(),
    }
    match cli.command {
        Command::Init { path } => init(path).await?,
        Command::Serve { config, tui } => serve(config, tui).await?,
        Command::Tui { connect, config } => {
            skerrykv::tui::run_with_config(&connect, token(), None, config.as_deref()).await?
        }
        Command::Health { connect } => {
            let v = request_json(&connect, "/v1/health", reqwest::Method::GET).await?;
            output_json(v, false);
        }
        Command::Ready { connect } => {
            let v = request_json(&connect, "/v1/ready", reqwest::Method::GET).await?;
            output_json(v, false);
        }
        Command::Indexes { connect } => {
            let v = request_json(&connect, "/v1/indexes", reqwest::Method::GET).await?;
            output_json(v, true);
        }
        Command::Status { connect, json } => {
            let v = request_json(&connect, "/v1/status", reqwest::Method::GET).await?;
            output_json(v, json);
        }
        Command::Stop { connect } => {
            let v = request_json(&connect, "/v1/admin/shutdown", reqwest::Method::POST).await?;
            println!("{}", v);
        }
        Command::Delete { hash, connect } => {
            let mut digest = [0u8; 32];
            if hash.len() != 64 || hex::decode_to_slice(&hash, &mut digest).is_err() {
                bail!("expected a 64-character BLAKE3 hex digest");
            }
            request_json(
                &connect,
                &format!("/v1/objects/{}", hex::encode(digest)),
                reqwest::Method::DELETE,
            )
            .await?;
            println!("Delete acknowledged");
        }
        Command::BatchDelete { hashes, connect } => batch_delete(&connect, &hashes).await?,
        Command::Gc {
            force,
            estimate,
            connect,
        } => {
            let path = format!("/v1/admin/gc?force={force}");
            let result = if estimate {
                request_json_with_timeout(
                    &connect,
                    &path,
                    reqwest::Method::GET,
                    token(),
                    Duration::from_secs(120),
                )
                .await?
            } else {
                follow_garbage_collection(&connect, &format!("{path}&follow=true")).await?
            };
            println!("{result}");
        }
        Command::Upgrade { path } => {
            let cfg = offline_config(&path)?;
            println!(
                "{}",
                tokio::task::spawn_blocking(move || Store::upgrade(&cfg)).await??
            );
        }
        Command::Vacuum { path, dry_run } => {
            let cfg = offline_config(&path)?;
            println!(
                "{}",
                tokio::task::spawn_blocking(move || Store::vacuum(&cfg, dry_run)).await??
            );
        }
        Command::Verify { path } => {
            let cfg = offline_config(&path)?;
            let progress = Arc::new(skerrykv::progress::Progress::new());
            let work_progress = progress.clone();
            let mut task = tokio::task::spawn_blocking(move || {
                Store::verify_with_progress(&cfg, &work_progress)
            });
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            let result = loop {
                tokio::select! {
                    result = &mut task => break result?,
                    _ = shutdown_signal() => { progress.cancel(); break task.await?; },
                    _ = interval.tick() => eprintln!("verify progress: {}", serde_json::to_string(&progress.snapshot())?),
                }
            };
            eprintln!(
                "verify progress: {}",
                serde_json::to_string(&progress.snapshot())?
            );
            println!("{}", result?);
        }
        Command::RebuildIndex { path, salvage } => {
            let cfg = offline_config(&path)?;
            println!(
                "{}",
                tokio::task::spawn_blocking(move || Store::rebuild(&cfg, salvage)).await??
            );
        }
        Command::ImportSegments { source, path } => {
            let cfg = offline_config(&path)?;
            println!(
                "{}",
                tokio::task::spawn_blocking(move || Store::import(&cfg, &source)).await??
            );
        }
        Command::Bench {
            path,
            objects,
            bytes,
            workers,
            mixed,
            suite,
        } => {
            let cfg = offline_config(&path)?;
            if suite {
                skerrykv::bench::suite(&cfg, objects, workers).await?;
            } else {
                skerrykv::bench::run(&cfg, objects, bytes, workers, mixed).await?;
            }
        }
        Command::Cache { command, connect } => match command {
            CacheCommand::Stats => println!(
                "{}",
                request_json(&connect, "/v1/cache/stats", reqwest::Method::GET).await?
            ),
            CacheCommand::Clear => println!(
                "{}",
                request_json(&connect, "/v1/admin/cache-clear", reqwest::Method::POST).await?
            ),
        },
        Command::Mcp {
            command: McpCommand::Stdio { connect, http_path },
        } => {
            skerrykv::mcp_stdio::run(&connect, &http_path).await?;
        }
        Command::Mcp {
            command: McpCommand::Status { connect },
        } => {
            let v = request_json_with_token(
                &connect,
                "/v1/mcp/status",
                reqwest::Method::GET,
                mcp_token(),
            )
            .await?;
            output_json(v, false);
        }
    }
    Ok(())
}

fn logging_setup(command: &Command) -> Result<(String, Option<SharedLogWriter>)> {
    let Command::Serve { config: path, tui } = command else {
        return Ok(("info".to_owned(), None));
    };
    let config = if path.exists() {
        Config::load(path)?
    } else {
        let mut config = Config::default();
        config.apply_env()?;
        if std::env::var_os("SKERRY_ROOT").is_none() {
            config.storage.root = absolute_parent(path)?.join("data");
        } else if config.storage.root.is_relative() {
            config.storage.root = std::env::current_dir()?.join(&config.storage.root);
        }
        config.validate()?;
        config
    };
    let level = config.logging.level.clone();
    if !tui {
        return Ok((level, None));
    }
    let directory = config.storage.root.join("logs");
    std::fs::create_dir_all(&directory)
        .with_context(|| format!("creating log directory {}", directory.display()))?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("skerry.log"))
        .with_context(|| format!("opening log file in {}", directory.display()))?;
    Ok((level, Some(SharedLogWriter(Arc::new(Mutex::new(file))))))
}

#[derive(Clone)]
struct SharedLogWriter(Arc<Mutex<File>>);
struct LogWriter(Arc<Mutex<File>>);
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedLogWriter {
    type Writer = LogWriter;
    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(Arc::clone(&self.0))
    }
}
impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .flush()
    }
}

async fn init(path: PathBuf) -> Result<()> {
    std::fs::create_dir_all(&path)?;
    let directory =
        std::fs::canonicalize(&path).with_context(|| format!("resolving {}", path.display()))?;
    let config_path = directory.join("config.toml");
    if config_path.exists() {
        bail!(
            "{} already exists; refusing to overwrite it",
            config_path.display()
        );
    }
    let mut config = Config::default();
    config.storage.root = PathBuf::from(".");
    let mut runtime_config = config.clone();
    runtime_config.storage.root = directory;
    let store = tokio::task::spawn_blocking(move || Store::open(&runtime_config)).await??;
    config.save(&config_path)?;
    drop(store);
    println!("Initialized {}", config_path.display());
    Ok(())
}

async fn serve(path: PathBuf, show_tui: bool) -> Result<()> {
    let cfg = if path.exists() {
        Config::load(&path)?
    } else {
        let mut cfg = Config::default();
        cfg.apply_env()?;
        let config_dir = absolute_parent(&path)?;
        if std::env::var_os("SKERRY_ROOT").is_none() {
            cfg.storage.root = config_dir.join("data");
        } else if cfg.storage.root.is_relative() {
            cfg.storage.root = std::env::current_dir()?.join(&cfg.storage.root);
        }
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        cfg.save(&path)?;
        cfg
    };
    cfg.validate()?;
    if needs_token(&cfg.server.listen) && cfg.token().is_none() {
        bail!("SKERRY_TOKEN must be set when listening on a non-loopback address");
    }
    let credentials = skerrykv::mcp::Credentials::from_env();
    skerrykv::server::validate_bootstrap(&cfg, &credentials)?;
    let listen = cfg.server.listen.clone();
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .context("cannot bind HTTP listener")?;
    let progress = Arc::new(skerrykv::progress::Progress::new());
    let cancel = CancellationToken::new();
    let server_cancel = cancel.clone();
    let mut server = tokio::spawn(async move {
        skerrykv::server::serve_bootstrap(cfg, credentials, progress, server_cancel, listener).await
    });
    eprintln!("SkerryKV listening at http://{listen}");
    if show_tui {
        let url = local_url(&listen);
        tokio::select! {
            result = skerrykv::tui::run(&url, token(), Some(cancel.clone())) => {
                if let Err(err) = result { eprintln!("Dashboard closed: {err:#}"); }
            }
            _ = shutdown_signal() => {
                cancel.cancel();
                server.await.context("server task failed")??;
                return Ok(());
            }
            result = &mut server => {
                result.context("server task failed")??;
                return Ok(());
            }
        }
    }
    tokio::select! {
        result = &mut server => result.context("server task failed")??,
        _ = shutdown_signal() => { cancel.cancel(); server.await.context("server task failed")??; }
    }
    Ok(())
}
async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("register SIGTERM")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = terminate => {} }
}
fn absolute_parent(path: &Path) -> Result<PathBuf> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if parent.is_absolute() {
        Ok(parent.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(parent))
    }
}
fn token() -> Option<String> {
    std::env::var("SKERRY_TOKEN").ok()
}

const BATCH_TERMINAL_ERROR: u8 = 255;

fn parse_digest(value: &str) -> Result<[u8; 32]> {
    let mut digest = [0u8; 32];
    if value.len() != 64 || hex::decode_to_slice(value, &mut digest).is_err() {
        bail!("expected a 64-character BLAKE3 hex digest")
    }
    Ok(digest)
}

fn batch_delete_request(hashes: &[[u8; 32]]) -> Vec<u8> {
    let mut body = Vec::with_capacity(hashes.len() * (4 + server::FRAME_HEADER_LEN));
    for (ordinal, hash) in hashes.iter().enumerate() {
        body.extend_from_slice(&server::encode_frame(&Frame {
            kind: server::REQUEST_DELETE,
            status: 0,
            ordinal: ordinal as u64,
            hash: *hash,
            payload: Default::default(),
        }));
    }
    body
}

struct BatchDeleteResponse {
    outcomes: Vec<u8>,
    terminal: Option<u8>,
}

fn batch_delete_response(hashes: &[[u8; 32]], body: &[u8]) -> Result<BatchDeleteResponse> {
    let mut offset = 0;
    let mut outcomes = Vec::with_capacity(hashes.len());
    let mut terminal = None;
    while offset < body.len() {
        if body.len() - offset < 4 {
            bail!("truncated batch-delete response frame length")
        }
        let frame_len = u32::from_le_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
        if frame_len != server::FRAME_HEADER_LEN || body.len() - offset < 4 + frame_len {
            bail!("invalid batch-delete response frame length")
        }
        let frame = &body[offset + 4..offset + 4 + frame_len];
        offset += 4 + frame_len;
        if &frame[..4] != b"SKB1" || frame[6..8] != [0, 0] {
            bail!("invalid batch-delete response frame header")
        }
        let ordinal = u64::from_le_bytes(frame[8..16].try_into().unwrap());
        let hash: [u8; 32] = frame[16..48].try_into().unwrap();
        let payload_len = u64::from_le_bytes(frame[48..56].try_into().unwrap());
        if payload_len != 0 {
            bail!("batch-delete response unexpectedly contains a payload")
        }
        match frame[4] {
            BATCH_TERMINAL_ERROR => {
                if terminal.replace(frame[5]).is_some()
                    || ordinal != u64::MAX
                    || hash != [0; 32]
                    || !matches!(frame[5], 3 | 5)
                    || offset != body.len()
                {
                    bail!("invalid batch-delete terminal response")
                }
            }
            kind if kind == server::RESULT_DELETE => {
                if terminal.is_some() {
                    bail!("batch-delete result followed terminal response")
                }
                let ordinal = usize::try_from(ordinal)
                    .map_err(|_| anyhow::anyhow!("invalid batch-delete response ordinal"))?;
                if ordinal != outcomes.len() || ordinal >= hashes.len() || hash != hashes[ordinal] {
                    bail!("unexpected batch-delete response result")
                }
                if !matches!(frame[5], 0 | 1 | 5 | 6) {
                    bail!("invalid batch-delete result status")
                }
                outcomes.push(frame[5]);
            }
            _ => bail!("unexpected batch-delete response frame kind"),
        }
    }
    Ok(BatchDeleteResponse { outcomes, terminal })
}

fn print_batch_delete_outcomes(hashes: &[[u8; 32]], outcomes: &[u8]) {
    for (hash, status) in hashes.iter().zip(outcomes) {
        match status {
            0 => println!("{} deleted", hex::encode(hash)),
            1 => println!("{} already absent", hex::encode(hash)),
            5 => println!("{} failed: resource exhausted", hex::encode(hash)),
            6 => println!("{} failed", hex::encode(hash)),
            _ => unreachable!("validated batch-delete status"),
        }
    }
}

fn report_batch_delete_response(hashes: &[[u8; 32]], response: BatchDeleteResponse) -> Result<()> {
    print_batch_delete_outcomes(hashes, &response.outcomes);
    let missing = hashes.len() - response.outcomes.len();
    if missing != 0 {
        let detail = response
            .terminal
            .map(|status| format!(" after terminal status {status}"))
            .unwrap_or_default();
        bail!("batch-delete outcome is unknown for {missing} object(s){detail}")
    }
    if let Some(status) = response.terminal {
        bail!("batch-delete terminated with status {status}")
    }
    let failures = response
        .outcomes
        .iter()
        .filter(|outcome| matches!(outcome, 5 | 6))
        .count();
    if failures != 0 {
        bail!("batch-delete failed for {failures} object(s)")
    }
    let deleted = response
        .outcomes
        .iter()
        .filter(|outcome| **outcome == 0)
        .count();
    println!("Deleted: {deleted}");
    println!("Already absent: {}", hashes.len() - deleted);
    Ok(())
}

async fn batch_delete(connect: &str, hashes: &[String]) -> Result<()> {
    // Validate the complete request before any network side effect.
    let hashes: Vec<_> = hashes
        .iter()
        .map(|hash| parse_digest(hash))
        .collect::<Result<_>>()?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3600))
        .build()?;
    let mut request = client
        .post(format!(
            "{}/v1/objects/batch-delete",
            connect.trim_end_matches('/')
        ))
        .header(reqwest::header::CONTENT_TYPE, server::BATCH_MEDIA_TYPE)
        .body(batch_delete_request(&hashes));
    if let Some(auth_token) = token() {
        request = request.bearer_auth(auth_token);
    }
    let response = request.send().await.context("connecting to SkerryKV")?;
    let status = response.status();
    if !status.is_success() {
        bail!("service returned {status}: {}", response.text().await?)
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok());
    if content_type != Some(server::BATCH_MEDIA_TYPE) {
        bail!("unexpected batch-delete response content type")
    }
    let max_response_bytes = (hashes.len() + 1)
        .checked_mul(4 + server::FRAME_HEADER_LEN)
        .context("too many batch-delete hashes")?;
    if response
        .content_length()
        .is_some_and(|length| length as usize > max_response_bytes)
    {
        bail!("batch-delete response exceeds expected size")
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => {
                let frame_bytes = 4 + server::FRAME_HEADER_LEN;
                let complete_prefix = body.len() / frame_bytes * frame_bytes;
                if let Ok(partial) = batch_delete_response(&hashes, &body[..complete_prefix]) {
                    print_batch_delete_outcomes(&hashes, &partial.outcomes);
                }
                return Err(error).context(
                    "batch-delete response interrupted; outcomes without a validated result are unknown",
                );
            }
        };
        if body.len().saturating_add(chunk.len()) > max_response_bytes {
            bail!("batch-delete response exceeds expected size")
        }
        body.extend_from_slice(&chunk);
    }
    report_batch_delete_response(&hashes, batch_delete_response(&hashes, &body)?)
}

fn local_url(listen: &str) -> String {
    let (host, port) = listen.rsplit_once(':').unwrap_or((listen, "7788"));
    let host = host.trim_matches(['[', ']']);
    let local = host
        .parse::<IpAddr>()
        .ok()
        .filter(|ip| ip.is_unspecified())
        .map(|ip| if ip.is_ipv4() { "127.0.0.1" } else { "::1" })
        .unwrap_or(host);
    if local.contains(':') {
        format!("http://[{local}]:{port}")
    } else {
        format!("http://{local}:{port}")
    }
}
fn needs_token(listen: &str) -> bool {
    let host = listen
        .rsplit_once(':')
        .map(|(host, _)| host.trim_matches(['[', ']']))
        .unwrap_or(listen);
    host.parse::<IpAddr>()
        .map(|ip| !ip.is_loopback())
        .unwrap_or_else(|_| !matches!(host, "localhost" | "127.0.0.1" | "::1"))
}
fn offline_config(path: &Path) -> Result<Config> {
    let config_path = path.join("config.toml");
    if path.is_dir() && config_path.is_file() {
        let mut config = Config::load(&config_path)?;
        config.storage.root = std::fs::canonicalize(path)?;
        config.validate()?;
        return Ok(config);
    }
    if path.extension().is_some_and(|e| e == "toml") && path.is_file() {
        return Config::load(path);
    }
    let mut config = Config::default();
    config.storage.root = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(config)
}
async fn request_json(url: &str, path: &str, method: reqwest::Method) -> Result<serde_json::Value> {
    request_json_with_token(url, path, method, token()).await
}

async fn follow_garbage_collection(url: &str, path: &str) -> Result<serde_json::Value> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(30))
        .build()?;
    let mut request = client.post(format!("{}{}", url.trim_end_matches('/'), path));
    if let Some(token) = token() {
        request = request.bearer_auth(token);
    }
    let mut response = request.send().await.context("connecting to SkerryKV")?;
    let status = response.status();
    if !status.is_success() {
        bail!("service returned {status}: {}", response.text().await?);
    }
    if response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .is_none_or(|value| value != server::GC_PROGRESS_MEDIA_TYPE)
    {
        // Older servers ignore follow and return the regular result.
        return Ok(response.json().await?);
    }
    let mut line = Vec::new();
    let mut printed_estimate = false;
    while let Some(chunk) = response.chunk().await? {
        for part in chunk.split_inclusive(|byte| *byte == b'\n') {
            line.extend_from_slice(part);
            anyhow::ensure!(line.len() <= 64 * 1024, "GC status line exceeds 64 KiB");
            if !line.ends_with(b"\n") {
                continue;
            }
            match serde_json::from_slice(&line)? {
                server::GcEvent::Progress(progress) => {
                    if !printed_estimate && let Some(estimate) = &progress.estimate {
                        eprintln!(
                            "GC estimate: {} segments, {:.2} MiB to copy, {:.2} MiB to reclaim, about {:.1}s",
                            estimate.segments,
                            estimate.copy_bytes as f64 / 1_048_576.0,
                            estimate.reclaimable_bytes as f64 / 1_048_576.0,
                            estimate.estimated_seconds,
                        );
                        printed_estimate = true;
                    }
                    let eta = progress
                        .eta_seconds
                        .map_or_else(|| "—".into(), |seconds| format!("{seconds:.1}s"));
                    eprintln!(
                        "GC {:?} ({:.1}s) | scanned {} segments / {} records ({:.0} records/s) | processed {} segments, retired {}, skipped {} | copied {:.2} MiB ({:.2} MiB/s) | relocated {} objects, reclaimed {:.2} MiB | ETA {}",
                        progress.phase,
                        progress.elapsed_seconds,
                        progress.segments_scanned,
                        progress.records_scanned,
                        progress.records_scanned_per_second,
                        progress.segments_processed,
                        progress.retired_segments,
                        progress.segments_skipped,
                        progress.copied_bytes as f64 / 1_048_576.0,
                        progress.copy_bytes_per_second / 1_048_576.0,
                        progress.relocated_objects,
                        progress.reclaimed_bytes as f64 / 1_048_576.0,
                        eta,
                    );
                }
                server::GcEvent::Result(result) => return Ok(result),
                server::GcEvent::Error(error) => bail!("GC failed: {error}"),
            }
            line.clear();
        }
    }
    bail!("GC progress connection closed before a result arrived; check skerry status --json")
}
async fn request_json_with_token(
    url: &str,
    path: &str,
    method: reqwest::Method,
    auth_token: Option<String>,
) -> Result<serde_json::Value> {
    request_json_with_timeout(url, path, method, auth_token, Duration::from_secs(10)).await
}
async fn request_json_with_timeout(
    url: &str,
    path: &str,
    method: reqwest::Method,
    auth_token: Option<String>,
    timeout: Duration,
) -> Result<serde_json::Value> {
    let client = reqwest::Client::builder().timeout(timeout).build()?;
    let mut req = client.request(method, format!("{}{}", url.trim_end_matches('/'), path));
    if let Some(t) = auth_token {
        req = req.bearer_auth(t);
    }
    let response = req.send().await.context("connecting to SkerryKV")?;
    let status = response.status();
    let body = response.text().await?;
    if !status.is_success() {
        bail!("service returned {status}: {body}");
    }
    serde_json::from_str(&body).or_else(|_| Ok(serde_json::json!({"message":body})))
}
fn mcp_token() -> Option<String> {
    std::env::var("SKERRY_MCP_TOKEN").ok().or_else(token)
}
fn output_json(value: serde_json::Value, json: bool) {
    if json {
        println!("{}", value);
    } else if let Some(o) = value.as_object() {
        for (k, v) in o {
            println!("{k}: {v}");
        }
    } else {
        println!("{value}");
    }
}

#[cfg(test)]
mod maintenance_cli_tests {
    use super::*;

    #[test]
    fn parses_maintenance_commands() {
        assert!(matches!(
            Cli::try_parse_from(["skerry", "delete", "abcd"])
                .unwrap()
                .command,
            Command::Delete { .. }
        ));
        assert!(matches!(
            Cli::try_parse_from(["skerry", "gc", "--force"])
                .unwrap()
                .command,
            Command::Gc { force: true, .. }
        ));
        assert!(matches!(
            Cli::try_parse_from(["skerry", "gc", "--estimate", "--force"])
                .unwrap()
                .command,
            Command::Gc {
                estimate: true,
                force: true,
                ..
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["skerry", "upgrade", "--path", "data"])
                .unwrap()
                .command,
            Command::Upgrade { .. }
        ));
        assert!(matches!(
            Cli::try_parse_from(["skerry", "vacuum", "--dry-run"])
                .unwrap()
                .command,
            Command::Vacuum { dry_run: true, .. }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "skerry",
                "batch-delete",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            ])
            .unwrap()
            .command,
            Command::BatchDelete { .. }
        ));
    }

    #[test]
    fn batch_delete_wire_format_and_response_validation() {
        let hashes = [[1; 32], [2; 32]];
        let request = batch_delete_request(&hashes);
        assert_eq!(request.len(), 2 * (4 + server::FRAME_HEADER_LEN));
        assert_eq!(request[8], server::REQUEST_DELETE);
        assert_eq!(&request[20..52], &hashes[0]);

        let mut response = Vec::new();
        for (ordinal, (hash, status)) in hashes.iter().zip([0, 1]).enumerate() {
            response.extend_from_slice(&server::encode_frame(&Frame {
                kind: server::RESULT_DELETE,
                status,
                ordinal: ordinal as u64,
                hash: *hash,
                payload: Default::default(),
            }));
        }
        let parsed = batch_delete_response(&hashes, &response).unwrap();
        assert_eq!(parsed.outcomes, [0, 1]);
        assert_eq!(parsed.terminal, None);

        response.extend_from_slice(&server::encode_frame(&Frame {
            kind: BATCH_TERMINAL_ERROR,
            status: 3,
            ordinal: u64::MAX,
            hash: [0; 32],
            payload: Default::default(),
        }));
        let parsed = batch_delete_response(&hashes, &response).unwrap();
        assert_eq!(parsed.terminal, Some(3));
    }
}
