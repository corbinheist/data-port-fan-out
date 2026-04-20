use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::config::{ColorMode, LogFormat};

/// Shared byte counters for a single port worker.
#[derive(Debug)]
pub struct StatsTracker {
    pub bytes_in: AtomicU64,
    pub bytes_out: AtomicU64,
}

impl StatsTracker {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
        })
    }

    pub fn add_in(&self, n: u64) {
        self.bytes_in.fetch_add(n, Ordering::Relaxed);
    }

    pub fn add_out(&self, n: u64) {
        self.bytes_out.fetch_add(n, Ordering::Relaxed);
    }

    /// Read and reset both counters, returning (bytes_in, bytes_out).
    pub fn take(&self) -> (u64, u64) {
        let bi = self.bytes_in.swap(0, Ordering::Relaxed);
        let bo = self.bytes_out.swap(0, Ordering::Relaxed);
        (bi, bo)
    }
}

/// Configuration for the stats reporter task.
pub struct StatsReporterConfig {
    pub tracker: Arc<StatsTracker>,
    pub source_port: u16,
    pub label: Option<String>,
    pub interval_secs: f64,
    pub log_format: LogFormat,
    pub color_mode: ColorMode,
    pub client_count: Arc<AtomicU64>,
}

/// Spawn a periodic stats reporter as a Tokio task.
pub fn spawn_reporter(cfg: StatsReporterConfig) {
    if cfg.interval_secs <= 0.0 {
        return;
    }
    let interval = std::time::Duration::from_secs_f64(cfg.interval_secs);

    tokio::spawn(async move {
        let is_tty = std::io::IsTerminal::is_terminal(&std::io::stdout());
        let use_color = match cfg.color_mode {
            ColorMode::Always => true,
            ColorMode::Never => false,
            ColorMode::Auto => is_tty,
        };

        let display_label = match &cfg.label {
            Some(l) => format!("{l} ({})", cfg.source_port),
            None => cfg.source_port.to_string(),
        };

        loop {
            tokio::time::sleep(interval).await;

            let (delta_in, delta_out) = cfg.tracker.take();
            let secs = cfg.interval_secs;
            let mbps_in = (delta_in as f64 * 8.0) / (secs * 1_000_000.0);
            let mbps_out = (delta_out as f64 * 8.0) / (secs * 1_000_000.0);
            let clients = cfg.client_count.load(Ordering::Relaxed);

            let ts = chrono_like_timestamp();

            match cfg.log_format {
                LogFormat::Json => {
                    let obj = serde_json::json!({
                        "type": "stat",
                        "ts": ts,
                        "label": cfg.label.as_deref().unwrap_or(""),
                        "port": cfg.source_port,
                        "mbps_in": round3(mbps_in),
                        "mbps_out": round3(mbps_out),
                        "clients": clients,
                    });
                    println!("{}", obj);
                }
                LogFormat::Plain => {
                    let tag = if use_color {
                        "\x1b[1;32m[STAT]\x1b[0m"
                    } else {
                        "[STAT]"
                    };
                    println!(
                        "{tag} {ts} {display_label} in {mbps_in:.3} Mbps out {mbps_out:.3} Mbps clients={clients}"
                    );
                }
            }
        }
    });
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// Produce a local timestamp string like "2024-01-15 09:30:00".
fn chrono_like_timestamp() -> String {
    use std::time::SystemTime;
    let secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;

    #[cfg(unix)]
    {
        let mut tm: libc::tm = unsafe { std::mem::zeroed() };
        unsafe { libc::localtime_r(&secs, &mut tm) };
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            tm.tm_year + 1900,
            tm.tm_mon + 1,
            tm.tm_mday,
            tm.tm_hour,
            tm.tm_min,
            tm.tm_sec
        )
    }
    #[cfg(not(unix))]
    {
        let total_secs = secs as u64;
        let s = total_secs % 60;
        let m = (total_secs / 60) % 60;
        let h = (total_secs / 3600) % 24;
        format!("UTC {:02}:{:02}:{:02}", h, m, s)
    }
}
