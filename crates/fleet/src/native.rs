//! Machines that report CPU, memory and disk over Fleet's own WSS stream (`fleet-metrics`).
//!
//! A machine is onboarded when `nativeMetrics` in the app's settings names its inventory host.
//! The app then never reads it over SSH on its own: an unreachable stream shows as unavailable,
//! and nothing falls back. The stream carries resource readings only, so health, drift and runner
//! services stay unread rather than assumed.

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::{DateTime, Duration, Utc};
use fleet_metrics::Sample;
use fleet_metrics::endpoint::Endpoint;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use ts_rs::TS;

use crate::model::{Polled, Timed};

/// Samples arrive every second. The stream itself ends after three seconds of silence, so this
/// only catches a reader that stopped without saying so, such as after sleep.
pub const STALE_AFTER: Duration = Duration::seconds(10);

/// Why Cirro is unknown on an onboarded machine.
pub(crate) const NO_CIRRO: &str = "Fleet's own connection doesn't read Cirro.";

/// The onboarded machines and this app's identity. It holds paths, never key material. Every field
/// is required and unknown ones are refused, so a typo can't quietly leave a machine on SSH.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS, schemars::JsonSchema)]
#[ts(export, rename = "FleetNativeMetrics")]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeMetrics {
    /// Folder with this app's `cert.pem` and `key.pem`.
    pub identity: String,
    /// Keyed by inventory host ID.
    pub machines: BTreeMap<String, NativeEndpoint>,
}

/// Where one machine reports, and who it must prove to be.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS, schemars::JsonSchema)]
#[ts(export, rename = "FleetNativeEndpoint")]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeEndpoint {
    /// Loopback or Tailscale IP and port.
    pub addr: String,
    /// The DNS name in the reporter's certificate, which each sample must repeat.
    pub name: String,
    /// PEM file of the CA that issued the reporter's certificate.
    pub trust: String,
}

/// Refuses onboarding settings under any key but `nativeMetrics`. The settings ignore keys they don't
/// know, and ignoring this one would leave every machine it names on SSH. What the value holds
/// decides, not how close the key's spelling is.
///
/// Call it on settings that already loaded. It only adds a refusal: it reads every top-level entry,
/// repeated ones too, and no value it can't interpret stops the load.
pub(crate) fn check_keys(settings: &str) -> Result<(), String> {
    let Entries(entries) = serde_json::from_str(settings).map_err(|e| e.to_string())?;
    let onboards = |value: &RawValue| {
        serde_json::from_str::<BTreeMap<String, IgnoredAny>>(value.get())
            .is_ok_and(|fields| fields.contains_key("identity") || fields.contains_key("machines"))
    };
    match entries
        .iter()
        .find(|(key, value)| key != "nativeMetrics" && onboards(value))
    {
        Some((key, _)) => Err(format!("\"{key}\" isn't a setting. Write nativeMetrics.")),
        None => Ok(()),
    }
}

/// A JSON object's entries as written: none merged, and no value interpreted.
struct Entries(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> Visitor<'de> for Object {
            type Value = Entries;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a settings object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    entries.push(entry);
                }
                Ok(Entries(entries))
            }
        }
        deserializer.deserialize_map(Object)
    }
}

impl NativeMetrics {
    pub(crate) fn endpoint(&self, machine: &NativeEndpoint) -> Result<Endpoint, String> {
        let endpoint = Endpoint {
            addr: machine
                .addr
                .parse()
                .map_err(|_| "Its nativeMetrics address isn't an IP address and port.".to_string())?,
            host: machine.name.clone(),
            identity: PathBuf::from(&self.identity),
            trust: PathBuf::from(&machine.trust),
        };
        endpoint
            .name()
            .map_err(|e| format!("Its nativeMetrics entry can't be used: {e}."))?;
        Ok(endpoint)
    }
}

impl NativeEndpoint {
    /// The pinned address without its port, as a tailnet read writes it.
    pub(crate) fn ip(&self) -> Option<String> {
        self.addr
            .parse::<std::net::SocketAddr>()
            .ok()
            .map(|a| a.ip().to_string())
    }
}

/// One validated sample.
#[derive(Debug, Clone, PartialEq)]
pub struct NativeReading {
    pub cpu_percent: f64,
    pub memory_available_bytes: u64,
    pub disk_free_bytes: u64,
}

impl From<Sample> for NativeReading {
    fn from(sample: Sample) -> Self {
        Self {
            cpu_percent: sample.cpu_pct,
            memory_available_bytes: sample.available_bytes,
            disk_free_bytes: sample.disk_free_bytes,
        }
    }
}

/// What an onboarded machine last reported. The stream carries free bytes without capacities, so
/// there is no share used to show or to alert on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS, schemars::JsonSchema)]
#[ts(export, rename = "FleetNativeView")]
#[serde(rename_all = "camelCase")]
pub struct NativeView {
    /// The certificate name the machine must prove.
    pub name: String,
    /// None until the first valid sample since launch.
    pub reading: Option<NativeReadingView>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS, schemars::JsonSchema)]
#[ts(export, rename = "FleetNativeReading")]
#[serde(rename_all = "camelCase")]
pub struct NativeReadingView {
    pub as_of: DateTime<Utc>,
    /// True when the stream is down or silent: an old reading, never a current one.
    pub stale: bool,
    pub cpu_percent: f64,
    #[ts(type = "number")]
    pub memory_available_bytes: u64,
    #[ts(type = "number")]
    pub disk_free_bytes: u64,
}

impl NativeView {
    pub(crate) fn new(endpoint: &NativeEndpoint, polled: Option<&Polled<NativeReading>>, stale: bool) -> Self {
        Self {
            name: endpoint.name.clone(),
            reading: polled
                .and_then(Polled::last_good)
                .map(|Timed { at, value }| NativeReadingView {
                    as_of: *at,
                    stale,
                    cpu_percent: value.cpu_percent,
                    memory_available_bytes: value.memory_available_bytes,
                    disk_free_bytes: value.disk_free_bytes,
                }),
        }
    }
}
