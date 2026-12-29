//! Wire contract and connection settings for Fleet's read-only metrics stream.

pub mod client;
pub mod endpoint;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// The only supported upgrade target.
pub const PATH: &str = "/v1/metrics";
/// Three sample periods for a handshake, a missing frame, or clock skew.
pub const DEADLINE: Duration = Duration::from_secs(3);

/// Unix time in milliseconds.
pub fn now_ms() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis().try_into()?)
}

/// One v1 text message. Validate before exposing a received sample.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sample {
    /// Wire version.
    pub v: u8,
    /// Machine identity matching the server DNS SAN.
    pub host: String,
    /// Increasing counter within the server process.
    pub seq: u64,
    /// Capture time in Unix milliseconds.
    pub ts_ms: u64,
    /// Percentage of total logical CPU capacity.
    pub cpu_pct: f64,
    /// Available memory in bytes.
    pub available_bytes: u64,
    /// Available disk space in bytes.
    pub disk_free_bytes: u64,
}

impl Sample {
    /// Enforce identity, range, age and ordering independently of TLS and JSON decoding.
    pub fn validate(&self, host: &str, now: u64, previous_seq: u64, previous_ms: u64) -> Result<()> {
        ensure!(self.v == 1, "unsupported version");
        ensure!(self.host == host, "unexpected machine");
        ensure!((0.0..=100.0).contains(&self.cpu_pct), "invalid CPU percentage");
        ensure!(
            self.seq > previous_seq && self.ts_ms > previous_ms,
            "out-of-order reading"
        );
        ensure!(
            Duration::from_millis(self.ts_ms.abs_diff(now)) <= DEADLINE,
            "clock skew or stale reading"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests;
