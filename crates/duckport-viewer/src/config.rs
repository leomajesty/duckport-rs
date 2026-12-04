//! Environment-driven configuration.
//!
//! The viewer runs with `server.env` as its environment (systemd `EnvironmentFile`,
//! or the launchd wrapper sources it), so the server's listen address and the two
//! viewer settings live in one file. When started by hand without that environment,
//! `DUCKPORT_SERVER_ENV` (default `/opt/duckport/server.env`) is read for any
//! variable that is not already set.

use std::collections::HashMap;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};

pub const DEFAULT_LISTEN: &str = "0.0.0.0:8816";
const DEFAULT_SERVER_ENV: &str = "/opt/duckport/server.env";

#[derive(Debug, Clone)]
pub struct Config {
    /// `http://host:port` of duckport-server's Flight endpoint.
    pub flight_uri: String,
    /// Where the HTTP server listens.
    pub listen: SocketAddr,
    /// HTTP Basic password; `None` means no password.
    pub password: Option<String>,
    /// Serve the page files from this directory instead of the copies compiled
    /// into the binary (for working on the front end without rebuilding).
    pub static_dir: Option<PathBuf>,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let file_vars = read_env_file(
            &env::var("DUCKPORT_SERVER_ENV").unwrap_or_else(|_| DEFAULT_SERVER_ENV.to_string()),
        );
        let get = |key: &str| -> Option<String> {
            env::var(key).ok().or_else(|| file_vars.get(key).cloned())
        };

        let server = get("DUCKPORT_LISTEN_ADDR").unwrap_or_else(|| "0.0.0.0:50051".to_string());
        let flight_uri = flight_uri_from_listen(&server)?;

        let listen_raw = get("DUCKPORT_VIEWER_LISTEN")
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_LISTEN.to_string());
        let listen: SocketAddr = listen_raw
            .trim()
            .parse()
            .with_context(|| format!("DUCKPORT_VIEWER_LISTEN is not host:port: {listen_raw}"))?;

        let password = get("DUCKPORT_VIEWER_PASSWORD").filter(|s| !s.is_empty());
        let static_dir = get("DUCKPORT_VIEWER_STATIC_DIR")
            .filter(|s| !s.trim().is_empty())
            .map(|s| PathBuf::from(s.trim()));

        Ok(Self {
            flight_uri,
            listen,
            password,
            static_dir,
        })
    }
}

/// Turn the server's listen address into an address to dial. A wildcard host means
/// the server listens everywhere, so the viewer dials loopback: the server treats
/// loopback as trusted and needs no token from it.
pub fn flight_uri_from_listen(listen: &str) -> Result<String> {
    let listen = listen.trim();
    let Some((host, port)) = listen.rsplit_once(':') else {
        bail!("DUCKPORT_LISTEN_ADDR is not host:port: {listen}");
    };
    if port.parse::<u16>().is_err() {
        bail!("DUCKPORT_LISTEN_ADDR has a bad port: {listen}");
    }
    let host = match host {
        "" | "0.0.0.0" | "*" | "[::]" | "::" => "127.0.0.1",
        h => h,
    };
    Ok(format!("http://{host}:{port}"))
}

/// Minimal `KEY=VALUE` reader: comments, blank lines and surrounding quotes are
/// handled; anything else is taken literally. A missing file yields nothing.
fn read_env_file(path: &str) -> HashMap<String, String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return HashMap::new();
    };
    parse_env(&text)
}

fn parse_env(text: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let v = v.trim();
        let v = v
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .or_else(|| v.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')))
            .unwrap_or(v);
        out.insert(k.trim().to_string(), v.to_string());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_listen_dials_loopback() {
        assert_eq!(flight_uri_from_listen("0.0.0.0:8815").unwrap(), "http://127.0.0.1:8815");
        assert_eq!(flight_uri_from_listen("[::]:8815").unwrap(), "http://127.0.0.1:8815");
        assert_eq!(flight_uri_from_listen(":8815").unwrap(), "http://127.0.0.1:8815");
        assert_eq!(flight_uri_from_listen("10.0.0.5:50051").unwrap(), "http://10.0.0.5:50051");
        assert!(flight_uri_from_listen("8815").is_err());
        assert!(flight_uri_from_listen("0.0.0.0:x").is_err());
    }

    #[test]
    fn env_file_parsing() {
        let m = parse_env(
            "# c\nDUCKPORT_LISTEN_ADDR=0.0.0.0:8815\n# DUCKPORT_LISTEN_ADDR=1.2.3.4:1\n\
             export DUCKPORT_VIEWER_PASSWORD=\"a b\"\nX='y'\nbad line\n",
        );
        assert_eq!(m["DUCKPORT_LISTEN_ADDR"], "0.0.0.0:8815");
        assert_eq!(m["DUCKPORT_VIEWER_PASSWORD"], "a b");
        assert_eq!(m["X"], "y");
        assert_eq!(m.len(), 3);
    }
}
