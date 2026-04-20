use std::path::Path;

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    Plain,
    Json,
}

impl Default for LogFormat {
    fn default() -> Self {
        Self::Plain
    }
}

impl std::fmt::Display for LogFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain => write!(f, "plain"),
            Self::Json => write!(f, "json"),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ColorMode {
    Auto,
    Always,
    Never,
}

impl Default for ColorMode {
    fn default() -> Self {
        Self::Auto
    }
}

impl std::fmt::Display for ColorMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => write!(f, "auto"),
            Self::Always => write!(f, "always"),
            Self::Never => write!(f, "never"),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    pub src_ip: String,
    pub src_bind_ip: Option<String>,
    pub source_ports: Vec<u16>,
    pub port_labels: Option<Vec<String>>,

    pub enable_listener: bool,
    pub listen_ip: String,
    pub listen_ports: Option<Vec<u16>>,

    pub enable_forward: bool,
    pub dest_ips: Vec<String>,
    pub dest_ports: Option<Vec<u16>>,

    pub reconnect_delay_secs: f64,
    pub send_timeout_secs: f64,
    pub throughput_interval_secs: f64,
    pub log_format: LogFormat,
    pub color: ColorMode,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            src_ip: "127.0.0.1".into(),
            src_bind_ip: None,
            source_ports: Vec::new(),
            port_labels: None,

            enable_listener: true,
            listen_ip: "0.0.0.0".into(),
            listen_ports: None,

            enable_forward: true,
            dest_ips: Vec::new(),
            dest_ports: None,

            reconnect_delay_secs: 2.0,
            send_timeout_secs: 1.0,
            throughput_interval_secs: 5.0,
            log_format: LogFormat::default(),
            color: ColorMode::default(),
        }
    }
}

impl Config {
    /// Load config from a TOML file.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read config {}: {e}", path.display()))?;
        let config: Config =
            toml::from_str(&content).map_err(|e| format!("failed to parse config: {e}"))?;
        Ok(config)
    }

    /// Apply CLI overrides on top of the loaded config.
    pub fn apply_overrides(&mut self, overrides: &CliOverrides) {
        if let Some(ref v) = overrides.src_ip {
            self.src_ip = v.clone();
        }
        if let Some(ref v) = overrides.src_bind_ip {
            self.src_bind_ip = Some(v.clone());
        }
        if let Some(ref v) = overrides.source_ports {
            self.source_ports = v.clone();
        }
        if let Some(ref v) = overrides.listen_ip {
            self.listen_ip = v.clone();
        }
        if let Some(v) = overrides.enable_listener {
            self.enable_listener = v;
        }
        if let Some(v) = overrides.enable_forward {
            self.enable_forward = v;
        }
        if let Some(ref v) = overrides.dest_ips {
            self.dest_ips = v.clone();
        }
        if let Some(v) = overrides.reconnect_delay_secs {
            self.reconnect_delay_secs = v;
        }
        if let Some(v) = overrides.send_timeout_secs {
            self.send_timeout_secs = v;
        }
        if let Some(v) = overrides.throughput_interval_secs {
            self.throughput_interval_secs = v;
        }
        if let Some(ref v) = overrides.log_format {
            self.log_format = v.clone();
        }
        if let Some(ref v) = overrides.color {
            self.color = v.clone();
        }
    }

    /// Validate the config after loading and applying overrides.
    pub fn validate(&self) -> Result<(), String> {
        if self.source_ports.is_empty() {
            return Err("source_ports must not be empty".into());
        }
        if let Some(ref labels) = self.port_labels {
            if labels.len() != self.source_ports.len() {
                return Err(format!(
                    "port_labels length ({}) must match source_ports length ({})",
                    labels.len(),
                    self.source_ports.len()
                ));
            }
        }
        if let Some(ref lp) = self.listen_ports {
            if !lp.is_empty() && lp.len() != self.source_ports.len() {
                return Err(format!(
                    "listen_ports length ({}) must match source_ports length ({})",
                    lp.len(),
                    self.source_ports.len()
                ));
            }
        }
        if let Some(ref dp) = self.dest_ports {
            if !dp.is_empty() && dp.len() != self.source_ports.len() {
                return Err(format!(
                    "dest_ports length ({}) must match source_ports length ({})",
                    dp.len(),
                    self.source_ports.len()
                ));
            }
        }
        if !self.enable_listener && !self.enable_forward {
            return Err("at least one output (listener or forward) must be enabled".into());
        }
        if self.enable_forward && self.dest_ips.is_empty() {
            return Err("enable_forward is true but dest_ips is empty".into());
        }
        Ok(())
    }

    /// Get the listen port for a given source port index.
    pub fn listen_port_for(&self, index: usize) -> u16 {
        self.listen_ports
            .as_ref()
            .and_then(|lp| lp.get(index).copied())
            .unwrap_or(self.source_ports[index])
    }

    /// Get the dest port for a given source port index.
    pub fn dest_port_for(&self, index: usize) -> u16 {
        self.dest_ports
            .as_ref()
            .and_then(|dp| dp.get(index).copied())
            .unwrap_or(self.source_ports[index])
    }

    /// Get the label for a given source port index.
    pub fn label_for(&self, index: usize) -> Option<&str> {
        self.port_labels
            .as_ref()
            .and_then(|labels| labels.get(index).map(|s| s.as_str()))
    }
}

/// CLI overrides — all fields are optional so they only replace config values when set.
#[derive(Debug, Default)]
pub struct CliOverrides {
    pub src_ip: Option<String>,
    pub src_bind_ip: Option<String>,
    pub source_ports: Option<Vec<u16>>,
    pub listen_ip: Option<String>,
    pub enable_listener: Option<bool>,
    pub enable_forward: Option<bool>,
    pub dest_ips: Option<Vec<String>>,
    pub reconnect_delay_secs: Option<f64>,
    pub send_timeout_secs: Option<f64>,
    pub throughput_interval_secs: Option<f64>,
    pub log_format: Option<LogFormat>,
    pub color: Option<ColorMode>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_minimal_toml() {
        let toml_str = r#"
src_ip = "10.0.0.1"
source_ports = [29979, 29982]
dest_ips = ["10.42.1.4"]
"#;
        let config: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(config.src_ip, "10.0.0.1");
        assert_eq!(config.source_ports, vec![29979, 29982]);
        assert_eq!(config.dest_ips, vec!["10.42.1.4"]);
        assert!(config.enable_listener);
        assert!(config.enable_forward);
        assert_eq!(config.reconnect_delay_secs, 2.0);
        config.validate().unwrap();
    }

    #[test]
    fn test_label_length_mismatch() {
        let mut config = Config::default();
        config.source_ports = vec![1000, 2000];
        config.port_labels = Some(vec!["only-one".into()]);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_no_outputs_error() {
        let mut config = Config::default();
        config.source_ports = vec![1000];
        config.enable_listener = false;
        config.enable_forward = false;
        assert!(config.validate().is_err());
    }
}
