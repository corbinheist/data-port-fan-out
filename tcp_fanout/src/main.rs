mod config;
mod fanout;
mod service;
mod stats;

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tracing::error;

use config::{CliOverrides, ColorMode, Config, LogFormat};
use fanout::PortWorker;

#[derive(Parser)]
#[command(name = "tcp_fanout", about = "TCP fan-out splitter service")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Run the fan-out (default if no subcommand given)
    Run(RunArgs),
    /// Install as a system service (systemd / launchd)
    Install {
        /// Path to TOML config file
        #[arg(long, default_value = "tcp_fanout.toml")]
        config: PathBuf,
    },
    /// Uninstall the system service
    Uninstall,
}

#[derive(Parser)]
struct RunArgs {
    /// Path to TOML config file
    #[arg(long, default_value = "tcp_fanout.toml")]
    config: PathBuf,

    /// Source IP address
    #[arg(long)]
    src_ip: Option<String>,

    /// Local IP to bind for source connections
    #[arg(long)]
    src_bind_ip: Option<String>,

    /// Source ports (comma-separated or repeated)
    #[arg(long, value_delimiter = ',')]
    source_ports: Option<Vec<u16>>,

    /// Listen IP for local clients
    #[arg(long)]
    listen_ip: Option<String>,

    /// Enable local TCP listener
    #[arg(long)]
    enable_listener: Option<bool>,

    /// Enable forwarding to destinations
    #[arg(long)]
    enable_forward: Option<bool>,

    /// Destination IPs (comma-separated or repeated)
    #[arg(long, value_delimiter = ',')]
    dest_ips: Option<Vec<String>>,

    /// Reconnect delay in seconds
    #[arg(long)]
    reconnect_delay_secs: Option<f64>,

    /// Send timeout in seconds
    #[arg(long)]
    send_timeout_secs: Option<f64>,

    /// Throughput report interval in seconds (0 to disable)
    #[arg(long)]
    throughput_interval_secs: Option<f64>,

    /// Log format: plain or json
    #[arg(long)]
    log_format: Option<String>,

    /// Color mode: auto, always, or never
    #[arg(long)]
    color: Option<String>,
}

impl RunArgs {
    fn to_overrides(&self) -> CliOverrides {
        CliOverrides {
            src_ip: self.src_ip.clone(),
            src_bind_ip: self.src_bind_ip.clone(),
            source_ports: self.source_ports.clone(),
            listen_ip: self.listen_ip.clone(),
            enable_listener: self.enable_listener,
            enable_forward: self.enable_forward,
            dest_ips: self.dest_ips.clone(),
            reconnect_delay_secs: self.reconnect_delay_secs,
            send_timeout_secs: self.send_timeout_secs,
            throughput_interval_secs: self.throughput_interval_secs,
            log_format: self.log_format.as_deref().map(|s| match s {
                "json" => LogFormat::Json,
                _ => LogFormat::Plain,
            }),
            color: self.color.as_deref().map(|s| match s {
                "always" => ColorMode::Always,
                "never" => ColorMode::Never,
                _ => ColorMode::Auto,
            }),
        }
    }
}

fn main() {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Some(Command::Install { config }) => {
            if let Err(e) = service::install(&config) {
                error!("{e}");
                std::process::exit(1);
            }
        }
        Some(Command::Uninstall) => {
            if let Err(e) = service::uninstall() {
                error!("{e}");
                std::process::exit(1);
            }
        }
        Some(Command::Run(args)) => run(args),
        None => {
            run(RunArgs::parse_from(std::iter::once("tcp_fanout")));
        }
    }
}

fn run(args: RunArgs) {
    let config_path = &args.config;
    let mut config = if config_path.exists() {
        match Config::from_file(config_path) {
            Ok(c) => c,
            Err(e) => {
                error!("{e}");
                std::process::exit(1);
            }
        }
    } else {
        tracing::warn!(
            "Config file {} not found, using defaults + CLI args",
            config_path.display()
        );
        Config::default()
    };

    config.apply_overrides(&args.to_overrides());

    if let Err(e) = config.validate() {
        error!("Config error: {e}");
        std::process::exit(1);
    }

    let rt = tokio::runtime::Runtime::new().expect("failed to create Tokio runtime");
    rt.block_on(async move {
        let mut handles = Vec::new();

        for index in 0..config.source_ports.len() {
            let worker = match PortWorker::from_config(&config, index) {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to create worker for port index {index}: {e}");
                    std::process::exit(1);
                }
            };

            let label = config
                .label_for(index)
                .map(|l| format!("{l} ({})", config.source_ports[index]))
                .unwrap_or_else(|| config.source_ports[index].to_string());

            tracing::info!("Starting fan-out worker for {label}");
            handles.push(tokio::spawn(async move {
                if let Err(e) = worker.run().await {
                    error!("Worker error: {e}");
                }
            }));
        }

        // Wait for ctrl+c.
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for ctrl+c");
        tracing::info!("Shutting down...");
    });
}
