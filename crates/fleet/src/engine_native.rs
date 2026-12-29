//! Holds one WSS stream open to each onboarded machine: see [`crate::native`].

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use fleet_metrics::client::Client;
use fleet_metrics::endpoint::Endpoint;
use tokio::task::JoinHandle;

use super::Engine;
use crate::model::{Timed, inventory_machine_key};
use crate::native::NativeReading;
use crate::sync::RwLockExt;

/// How soon a host enabled, disabled or removed in the inventory gains or loses its stream.
const RECONCILE: Duration = Duration::from_secs(5);
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_LAST: Duration = Duration::from_secs(15);

/// A running stream, stopped when dropped.
struct Reader(JoinHandle<()>);

impl Drop for Reader {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Engine {
    /// Inventory host IDs the app must never read over SSH on its own.
    pub(crate) fn native_hosts(&self) -> BTreeSet<String> {
        self.config
            .read_locked()
            .native_metrics
            .iter()
            .flat_map(|native| native.machines.keys().cloned())
            .collect()
    }

    /// Keeps a stream open to every onboarded, enabled inventory host while live data is on.
    /// Returns at once when no machine is onboarded.
    pub async fn read_native(self: Arc<Self>) {
        let Some(native) = self.config().native_metrics else {
            return;
        };
        let mut readers: BTreeMap<String, Reader> = BTreeMap::new();
        let mut unknown = BTreeSet::new();
        let mut tick = tokio::time::interval(RECONCILE);
        loop {
            tick.tick().await;
            if self.config().demo_mode {
                for (id, reader) in std::mem::take(&mut readers) {
                    self.stop(&id, reader).await;
                }
                continue;
            }
            // A failed inventory read says nothing about its hosts, so the streams stay as they are.
            let Ok(inventory) = self.read_inventory().await else {
                continue;
            };
            let enabled: BTreeSet<&str> = inventory
                .hosts
                .iter()
                .filter(|h| h.enabled)
                .map(|h| h.id.as_str())
                .collect();
            let gone: Vec<String> = readers
                .keys()
                .filter(|id| !enabled.contains(id.as_str()))
                .cloned()
                .collect();
            for id in gone {
                if let Some(reader) = readers.remove(&id) {
                    self.stop(&id, reader).await;
                }
            }
            for (id, machine) in &native.machines {
                if !inventory.hosts.iter().any(|h| h.id == *id) {
                    if unknown.insert(id.clone()) {
                        tracing::warn!("nativeMetrics names {id}, which isn't an inventory host");
                    }
                    continue;
                }
                if !enabled.contains(id.as_str()) || readers.contains_key(id) {
                    continue;
                }
                let endpoint = native.endpoint(machine);
                let read = self.clone().read_endpoint(id.clone(), endpoint);
                readers.insert(id.clone(), Reader(tokio::spawn(read)));
            }
        }
    }

    /// Ends a stream and marks its last reading old, so only a new sample can make it current again.
    async fn stop(&self, id: &str, mut reader: Reader) {
        reader.0.abort();
        // Once the task has ended it can't record a late sample over this.
        let _ = (&mut reader.0).await;
        self.record_native(id, Err("The app stopped reading this machine for a while.".into()));
    }

    async fn read_endpoint(self: Arc<Self>, id: String, endpoint: Result<Endpoint, String>) {
        let mut client = match endpoint {
            Ok(endpoint) => Client::new(endpoint),
            Err(error) => return self.record_native(&id, Err(error)),
        };
        let mut retry = RETRY_FIRST;
        loop {
            let error = match client.connect().await {
                Ok(mut readings) => loop {
                    match readings.next().await {
                        Ok(sample) => {
                            retry = RETRY_FIRST;
                            self.record_native(&id, Ok(sample.into()));
                        }
                        Err(error) => break error,
                    }
                },
                Err(error) => error,
            };
            self.record_native(&id, Err(format!("Fleet's own connection isn't working: {error:#}.")));
            tokio::time::sleep(retry).await;
            retry = (retry * 2).min(RETRY_LAST);
        }
    }

    /// Stores a sample or a failure. The view is pushed when the stream's state changes; the
    /// periodic push carries the samples in between.
    fn record_native(&self, id: &str, result: Result<NativeReading, String>) {
        let now = Utc::now();
        let changed = {
            let mut obs = self.obs.write_locked();
            let polled = obs.native.entry(inventory_machine_key(id)).or_default();
            let state =
                |p: &crate::model::Polled<NativeReading>| (p.current().is_some(), p.error().map(|e| e.value.clone()));
            let before = state(polled);
            polled.record(result.map(|r| Timed::new(now, r)).map_err(|e| Timed::new(now, e)));
            before != state(polled)
        };
        if changed {
            self.view_changed();
        }
    }
}
