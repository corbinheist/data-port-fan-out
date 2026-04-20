use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::config::Config;
use crate::stats::{self, StatsTracker};

struct DestState {
    addr: SocketAddr,
    stream: Option<TcpStream>,
    last_attempt: tokio::time::Instant,
}

/// Per-port fan-out worker. One instance is spawned per source port.
pub struct PortWorker {
    source_addr: SocketAddr,
    source_bind_ip: Option<std::net::IpAddr>,
    listen_addr: Option<SocketAddr>,
    dests: Vec<SocketAddr>,
    label: Option<String>,
    reconnect_delay: Duration,
    send_timeout: Duration,
    throughput_interval_secs: f64,
    config: Config,
}

impl PortWorker {
    /// Create a PortWorker from global config and a port index.
    pub fn from_config(config: &Config, index: usize) -> Result<Self, String> {
        let src_port = config.source_ports[index];
        let source_addr: SocketAddr = format!("{}:{}", config.src_ip, src_port)
            .parse()
            .map_err(|e| format!("invalid source address: {e}"))?;

        let source_bind_ip = config
            .src_bind_ip
            .as_ref()
            .map(|ip| ip.parse::<std::net::IpAddr>())
            .transpose()
            .map_err(|e| format!("invalid src_bind_ip: {e}"))?;

        let listen_addr = if config.enable_listener {
            let lp = config.listen_port_for(index);
            let addr: SocketAddr = format!("{}:{}", config.listen_ip, lp)
                .parse()
                .map_err(|e| format!("invalid listen address: {e}"))?;
            Some(addr)
        } else {
            None
        };

        let dests = if config.enable_forward {
            let dp = config.dest_port_for(index);
            config
                .dest_ips
                .iter()
                .map(|ip| {
                    format!("{ip}:{dp}")
                        .parse::<SocketAddr>()
                        .map_err(|e| format!("invalid dest address {ip}:{dp}: {e}"))
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };

        let label = config.label_for(index).map(String::from);

        Ok(Self {
            source_addr,
            source_bind_ip,
            listen_addr,
            dests,
            label,
            reconnect_delay: Duration::from_secs_f64(config.reconnect_delay_secs),
            send_timeout: Duration::from_secs_f64(config.send_timeout_secs),
            throughput_interval_secs: config.throughput_interval_secs,
            config: config.clone(),
        })
    }

    /// Run the worker. This never returns under normal operation.
    pub async fn run(self) -> Result<(), String> {
        let clients: Arc<Mutex<Vec<TcpStream>>> = Arc::new(Mutex::new(Vec::new()));
        let client_count = Arc::new(AtomicU64::new(0));
        let tracker = StatsTracker::new();

        // Spawn the listener task if enabled.
        if let Some(listen_addr) = self.listen_addr {
            let clients = clients.clone();
            let client_count = client_count.clone();
            tokio::spawn(async move {
                Self::accept_loop(listen_addr, clients, client_count).await;
            });
        }

        // Spawn stats reporter.
        stats::spawn_reporter(stats::StatsReporterConfig {
            tracker: tracker.clone(),
            source_port: self.source_addr.port(),
            label: self.label.clone(),
            interval_secs: self.throughput_interval_secs,
            log_format: self.config.log_format.clone(),
            color_mode: self.config.color.clone(),
            client_count: client_count.clone(),
        });

        // Initialize destination state.
        let mut dest_states: Vec<DestState> = self
            .dests
            .iter()
            .map(|&addr| DestState {
                addr,
                stream: None,
                last_attempt: tokio::time::Instant::now() - self.reconnect_delay,
            })
            .collect();

        // Source connection loop with auto-reconnect.
        loop {
            info!("Connecting to source {}", self.source_addr);

            let connect_result = self.connect_source().await;
            let mut src_stream = match connect_result {
                Ok(s) => {
                    info!("Source connected {}", self.source_addr);
                    s
                }
                Err(e) => {
                    warn!("Source connect failed ({}): {e}", self.source_addr);
                    tokio::time::sleep(self.reconnect_delay).await;
                    continue;
                }
            };

            // Read loop.
            let mut buf = vec![0u8; 4096];
            loop {
                let n = match tokio::io::AsyncReadExt::read(&mut src_stream, &mut buf).await {
                    Ok(0) => {
                        warn!("Source closed {}", self.source_addr);
                        break;
                    }
                    Ok(n) => n,
                    Err(e) => {
                        warn!("Source read error ({}): {e}", self.source_addr);
                        break;
                    }
                };

                tracker.add_in(n as u64);
                let data = &buf[..n];

                // Broadcast to listener clients.
                self.send_to_clients(data, &clients, &client_count, &tracker)
                    .await;

                // Broadcast to static destinations.
                self.send_to_dests(data, &mut dest_states, &tracker).await;
            }

            warn!(
                "Source disconnected {}, retrying in {:?}...",
                self.source_addr, self.reconnect_delay
            );
            tokio::time::sleep(self.reconnect_delay).await;
        }
    }

    async fn connect_source(&self) -> Result<TcpStream, std::io::Error> {
        if let Some(bind_ip) = self.source_bind_ip {
            let socket = if self.source_addr.is_ipv4() {
                let s = TcpSocket::new_v4()?;
                s.bind(SocketAddr::new(bind_ip, 0))?;
                s
            } else {
                let s = TcpSocket::new_v6()?;
                s.bind(SocketAddr::new(bind_ip, 0))?;
                s
            };
            socket.connect(self.source_addr).await
        } else {
            TcpStream::connect(self.source_addr).await
        }
    }

    async fn accept_loop(
        addr: SocketAddr,
        clients: Arc<Mutex<Vec<TcpStream>>>,
        client_count: Arc<AtomicU64>,
    ) {
        let listener = match TcpListener::bind(addr).await {
            Ok(l) => {
                info!("Listening on {addr} for clients");
                l
            }
            Err(e) => {
                tracing::error!("Failed to bind listener on {addr}: {e}");
                return;
            }
        };

        loop {
            match listener.accept().await {
                Ok((stream, peer)) => {
                    info!("Client connected {peer}");
                    let mut guard = clients.lock().await;
                    guard.push(stream);
                    client_count.store(guard.len() as u64, Ordering::Relaxed);
                }
                Err(e) => {
                    warn!("Accept error on {addr}: {e}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    async fn send_to_clients(
        &self,
        data: &[u8],
        clients: &Arc<Mutex<Vec<TcpStream>>>,
        client_count: &Arc<AtomicU64>,
        tracker: &Arc<StatsTracker>,
    ) {
        let mut guard = clients.lock().await;
        let mut i = 0;
        while i < guard.len() {
            let result = tokio::time::timeout(self.send_timeout, guard[i].write_all(data)).await;
            match result {
                Ok(Ok(())) => {
                    tracker.add_out(data.len() as u64);
                    i += 1;
                }
                _ => {
                    warn!("Dropping slow/dead local client");
                    guard.swap_remove(i);
                }
            }
        }
        client_count.store(guard.len() as u64, Ordering::Relaxed);
    }

    async fn send_to_dests(
        &self,
        data: &[u8],
        dests: &mut [DestState],
        tracker: &Arc<StatsTracker>,
    ) {
        let now = tokio::time::Instant::now();

        for dest in dests.iter_mut() {
            // Reconnect if needed.
            if dest.stream.is_none() {
                if now.duration_since(dest.last_attempt) < self.reconnect_delay {
                    continue;
                }
                dest.last_attempt = now;
                match TcpStream::connect(dest.addr).await {
                    Ok(s) => {
                        info!("Connected to dest {}", dest.addr);
                        dest.stream = Some(s);
                    }
                    Err(_) => continue,
                }
            }

            // Send data.
            if let Some(ref mut stream) = dest.stream {
                let result =
                    tokio::time::timeout(self.send_timeout, stream.write_all(data)).await;
                match result {
                    Ok(Ok(())) => {
                        tracker.add_out(data.len() as u64);
                    }
                    _ => {
                        warn!("Dest {} disconnected", dest.addr);
                        dest.stream = None;
                        dest.last_attempt = now;
                    }
                }
            }
        }
    }
}
