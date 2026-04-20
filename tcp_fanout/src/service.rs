use std::path::{Path, PathBuf};

/// Install the binary as a system service.
pub fn install(config_path: &Path) -> Result<(), String> {
    let binary = std::env::current_exe()
        .map_err(|e| format!("failed to get current exe path: {e}"))?;
    let config_abs = std::fs::canonicalize(config_path)
        .map_err(|e| format!("failed to resolve config path {}: {e}", config_path.display()))?;

    if cfg!(target_os = "linux") {
        install_systemd(&binary, &config_abs)
    } else if cfg!(target_os = "macos") {
        install_launchd(&binary, &config_abs)
    } else {
        Err("service install is not supported on this platform yet".into())
    }
}

/// Uninstall the system service.
pub fn uninstall() -> Result<(), String> {
    if cfg!(target_os = "linux") {
        uninstall_systemd()
    } else if cfg!(target_os = "macos") {
        uninstall_launchd()
    } else {
        Err("service uninstall is not supported on this platform yet".into())
    }
}

// ── systemd ──

const SYSTEMD_UNIT: &str = "/etc/systemd/system/tcp_fanout.service";

fn install_systemd(binary: &Path, config: &Path) -> Result<(), String> {
    let unit = format!(
        r#"[Unit]
Description=TCP Fan-Out Service
After=network.target

[Service]
Type=simple
ExecStart={binary} run --config {config}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
"#,
        binary = binary.display(),
        config = config.display(),
    );

    std::fs::write(SYSTEMD_UNIT, &unit)
        .map_err(|e| format!("failed to write {SYSTEMD_UNIT}: {e} (are you root?)"))?;

    run_cmd("systemctl", &["daemon-reload"])?;
    run_cmd("systemctl", &["enable", "tcp_fanout"])?;
    run_cmd("systemctl", &["start", "tcp_fanout"])?;

    println!("Installed and started systemd service: {SYSTEMD_UNIT}");
    Ok(())
}

fn uninstall_systemd() -> Result<(), String> {
    let _ = run_cmd("systemctl", &["stop", "tcp_fanout"]);
    let _ = run_cmd("systemctl", &["disable", "tcp_fanout"]);

    if Path::new(SYSTEMD_UNIT).exists() {
        std::fs::remove_file(SYSTEMD_UNIT)
            .map_err(|e| format!("failed to remove {SYSTEMD_UNIT}: {e}"))?;
    }
    let _ = run_cmd("systemctl", &["daemon-reload"]);

    println!("Uninstalled systemd service");
    Ok(())
}

// ── launchd ──

fn launchd_plist_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home)
        .join("Library/LaunchAgents")
        .join("com.tcp_fanout.plist")
}

fn install_launchd(binary: &Path, config: &Path) -> Result<(), String> {
    let plist_path = launchd_plist_path();

    let plist = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.tcp_fanout</string>
    <key>ProgramArguments</key>
    <array>
        <string>{binary}</string>
        <string>run</string>
        <string>--config</string>
        <string>{config}</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>/tmp/tcp_fanout.out.log</string>
    <key>StandardErrorPath</key>
    <string>/tmp/tcp_fanout.err.log</string>
</dict>
</plist>
"#,
        binary = binary.display(),
        config = config.display(),
    );

    // Ensure LaunchAgents directory exists.
    if let Some(parent) = plist_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create {}: {e}", parent.display()))?;
    }

    std::fs::write(&plist_path, &plist)
        .map_err(|e| format!("failed to write {}: {e}", plist_path.display()))?;

    run_cmd("launchctl", &["load", &plist_path.to_string_lossy()])?;

    println!("Installed and loaded launchd service: {}", plist_path.display());
    Ok(())
}

fn uninstall_launchd() -> Result<(), String> {
    let plist_path = launchd_plist_path();

    if plist_path.exists() {
        let _ = run_cmd("launchctl", &["unload", &plist_path.to_string_lossy()]);
        std::fs::remove_file(&plist_path)
            .map_err(|e| format!("failed to remove {}: {e}", plist_path.display()))?;
    }

    println!("Uninstalled launchd service");
    Ok(())
}

// ── helpers ──

fn run_cmd(cmd: &str, args: &[&str]) -> Result<(), String> {
    let status = std::process::Command::new(cmd)
        .args(args)
        .status()
        .map_err(|e| format!("failed to run `{cmd}`: {e}"))?;
    if !status.success() {
        return Err(format!("`{cmd} {}` exited with {status}", args.join(" ")));
    }
    Ok(())
}
