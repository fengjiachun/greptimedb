// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt;
use std::time::Duration;

use common_base::readable_size::ReadableSize;
use serde::{Deserialize, Serialize};

/// Fixed directory generation used by standalone and distributed WAL stores.
///
/// The directory remains stable across process restarts. This is distinct from
/// both the heartbeat node epoch and the store epoch carried in object headers.
pub const FIXED_DIRECTORY_GENERATION: u64 = 0;

/// The shortest flush interval the object store WAL runs with.
pub const MIN_FLUSH_INTERVAL: Duration = Duration::from_millis(10);

/// Plugin marker allowing metasrv and its datanodes to use object-store WAL.
///
/// OSS does not register this marker. Cluster integration registers it only after
/// the distributed WAL prerequisites, including handoff and takeover, are available.
/// It does not itself configure storage or implement region failover.
#[derive(Debug, Clone, Copy)]
pub struct EnableObjectStoreWal;

/// When an append to the object store WAL returns.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AckMode {
    /// An append returns after the object holding its entries is durable.
    #[default]
    Durable,
    /// An append returns once its entries are admitted and their ids are
    /// assigned; the object is created in the background.
    Enqueued,
}

/// What a read does with a segment that still does not decode after a
/// second fetch, because its checksum does not match or its content
/// disagrees with its footer entry.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CorruptedSegmentAction {
    /// The segment is skipped and recorded as a hole of its region; the other
    /// regions of the object are unaffected.
    #[default]
    Skip,
    /// The read fails.
    Fail,
}

/// Object store wal configurations for datanode.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ObjectStoreWalConfig {
    /// Name of the storage provider that holds the WAL objects.
    /// An empty name selects the default object store.
    pub storage_provider: String,
    /// Path prefix of the WAL objects inside the storage provider.
    /// In distributed mode, metasrv and all datanodes must use the same public
    /// root prefix and shared object storage. A mismatched prefix prevents regions
    /// from opening.
    ///
    /// The store runs under a node prefix derived from it, see
    /// [`node_prefix`](Self::node_prefix).
    pub prefix: String,
    /// Interval of flushing buffered entries to the object store, at least
    /// [`MIN_FLUSH_INTERVAL`], defaults to 100ms.
    #[serde(with = "humantime_serde")]
    pub flush_interval: Duration,
    /// Optional time from the first durable append until an idle upload slot
    /// may take the batch. The periodic and size triggers still apply.
    #[serde(with = "humantime_serde", skip_serializing_if = "Option::is_none")]
    pub durable_batch_wait: Option<Duration>,
    /// Whether [`durable_batch_wait`](Self::durable_batch_wait) applies only
    /// while it raises the throughput, which is while the writers wait for
    /// the WAL: every so often batches seal early for two seconds and not for
    /// the next two, several times in an order drawn each time, and keep
    /// sealing early when that brought more bytes a second. At other times
    /// batches seal by size and by `flush_interval` alone. Defaults to false.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub durable_batch_wait_adaptive: bool,
    /// Optional budget of objects a second for sealing durable batches early:
    /// an idle upload slot takes the batch once this fraction of a second has
    /// passed since the last seal of entries. The periodic and size triggers
    /// still apply. Excludes [`durable_batch_wait`](Self::durable_batch_wait).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub durable_max_objects_per_second: Option<u32>,
    /// The max size of a single batch object, defaults to 8MiB.
    pub max_batch_bytes: ReadableSize,
    /// When an append returns, defaults to `durable`.
    pub ack_mode: AckMode,
    /// Size of the unpersisted backlog at which appends stall until an
    /// upload completes in `enqueued` mode, defaults to 64MiB.
    pub max_unpersisted_bytes: ReadableSize,
    /// Age of the oldest unpersisted entry at which appends stall until an
    /// upload completes in `enqueued` mode, defaults to 8s.
    #[serde(with = "humantime_serde")]
    pub max_unpersisted_age: Duration,
    /// What a read does with a segment that still does not decode after a
    /// second fetch, because its checksum does not match or its content
    /// disagrees with its footer entry, defaults to `skip`.
    pub on_corrupted_segment: CorruptedSegmentAction,
    /// Whether a region whose WAL history the configured location does not
    /// hold opens anyway, with its writes that were not flushed lost, instead
    /// of failing to open, defaults to false. Meant for one start after the
    /// old WAL location is lost.
    pub accept_missing_history: bool,
}

impl Default for ObjectStoreWalConfig {
    fn default() -> Self {
        Self {
            storage_provider: String::new(),
            prefix: "wal".to_string(),
            flush_interval: Duration::from_millis(100),
            durable_batch_wait: None,
            durable_batch_wait_adaptive: false,
            durable_max_objects_per_second: None,
            max_batch_bytes: ReadableSize::mb(8),
            ack_mode: AckMode::Durable,
            max_unpersisted_bytes: ReadableSize::mb(64),
            max_unpersisted_age: Duration::from_secs(8),
            on_corrupted_segment: CorruptedSegmentAction::Skip,
            accept_missing_history: false,
        }
    }
}

/// A setting of [`ObjectStoreWalConfig`] the object store WAL cannot run with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidSetting {
    /// The name of the setting in the configuration.
    pub field: &'static str,
    /// The value of the setting, as configured.
    pub value: String,
    /// Why the value is rejected.
    pub reason: String,
}

impl fmt::Display for InvalidSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} = {:?}: {}", self.field, self.value, self.reason)
    }
}

impl ObjectStoreWalConfig {
    /// Validates the flush interval and the sizes and age that bound batches
    /// and the unpersisted backlog. The prefix is validated by
    /// [`validate_prefix`](Self::validate_prefix).
    pub fn validate(&self) -> Result<(), InvalidSetting> {
        if self.flush_interval < MIN_FLUSH_INTERVAL {
            return Err(InvalidSetting {
                field: "flush_interval",
                value: format!("{:?}", self.flush_interval),
                reason: format!("must be at least {MIN_FLUSH_INTERVAL:?}"),
            });
        }
        if let Some(wait) = self.durable_batch_wait
            && (wait.is_zero() || wait >= self.flush_interval)
        {
            return Err(InvalidSetting {
                field: "durable_batch_wait",
                value: format!("{wait:?}"),
                reason: "must be positive and shorter than flush_interval".to_string(),
            });
        }
        if self.durable_batch_wait_adaptive && self.durable_batch_wait.is_none() {
            return Err(InvalidSetting {
                field: "durable_batch_wait_adaptive",
                value: "true".to_string(),
                reason: "needs durable_batch_wait".to_string(),
            });
        }
        if self.durable_max_objects_per_second == Some(0) {
            return Err(InvalidSetting {
                field: "durable_max_objects_per_second",
                value: "0".to_string(),
                reason: "must be greater than 0".to_string(),
            });
        }
        if let Some(objects) = self.durable_max_objects_per_second
            && self.durable_batch_wait.is_some()
        {
            return Err(InvalidSetting {
                field: "durable_max_objects_per_second",
                value: objects.to_string(),
                reason: "must not be set together with durable_batch_wait".to_string(),
            });
        }
        if self.max_batch_bytes.as_bytes() == 0 {
            return Err(InvalidSetting {
                field: "max_batch_bytes",
                value: self.max_batch_bytes.to_string(),
                reason: "must be greater than 0".to_string(),
            });
        }
        if self.max_unpersisted_bytes.as_bytes() == 0 {
            return Err(InvalidSetting {
                field: "max_unpersisted_bytes",
                value: self.max_unpersisted_bytes.to_string(),
                reason: "must be greater than 0".to_string(),
            });
        }
        if self.max_unpersisted_age.is_zero() {
            return Err(InvalidSetting {
                field: "max_unpersisted_age",
                value: format!("{:?}", self.max_unpersisted_age),
                reason: "must be greater than 0".to_string(),
            });
        }
        Ok(())
    }

    /// Validates the public root prefix without changing its stored identity.
    /// Other WAL settings are irrelevant to metasrv; [`validate`](Self::validate)
    /// checks the flush interval and the limits.
    pub fn validate_prefix(&self) -> Result<(), &'static str> {
        let prefix = self.prefix.trim();
        if prefix.is_empty() {
            return Err("must not be empty");
        }
        if prefix.starts_with('/') {
            return Err("must be a relative path");
        }
        if prefix
            .split('/')
            .any(|component| component.is_empty() || component == "..")
        {
            return Err("must not contain empty or `..` components");
        }
        // The node suffix preserves trailing whitespace in the root's last component.
        if self
            .prefix
            .trim_start()
            .split('/')
            .any(|component| component == ".")
        {
            return Err("must not contain `.` components");
        }
        Ok(())
    }

    /// Returns the prefix the store of `node_id` runs under in `generation`:
    /// `<prefix>/datanodes/<node_id>/epochs/<generation>`.
    ///
    /// Writers and remote readers derive concrete node directories here.
    /// Distributed region metadata retains the public root instead; standalone
    /// WAL options retain this concrete prefix for compatibility.
    pub fn node_prefix(&self, node_id: u64, generation: u64) -> String {
        format!("{}/datanodes/{node_id}/epochs/{generation}", self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_prefix() {
        for prefix in [
            "", "   ", "/wal", "wal/", "wal//a", "wal/../a", ".", "wal/./a",
        ] {
            let config = ObjectStoreWalConfig {
                prefix: prefix.to_string(),
                ..Default::default()
            };
            assert!(config.validate_prefix().is_err(), "{prefix:?}");
        }
        for prefix in ["wal", "tenant/wal", " wal ", "wal/. ", ". "] {
            let config = ObjectStoreWalConfig {
                prefix: prefix.to_string(),
                ..Default::default()
            };
            assert_eq!(Ok(()), config.validate_prefix());
            assert_eq!(prefix, config.prefix);
        }
    }

    #[test]
    fn test_validate() {
        assert_eq!(Ok(()), ObjectStoreWalConfig::default().validate());
        for wait in [Duration::ZERO, Duration::from_millis(100), Duration::MAX] {
            let cfg = ObjectStoreWalConfig {
                durable_batch_wait: Some(wait),
                ..Default::default()
            };
            assert_eq!("durable_batch_wait", cfg.validate().unwrap_err().field);
        }
        let cfg = ObjectStoreWalConfig {
            durable_batch_wait: Some(Duration::from_micros(6250)),
            ..Default::default()
        };
        assert_eq!(Ok(()), cfg.validate());
        let cfg = ObjectStoreWalConfig {
            durable_batch_wait_adaptive: true,
            ..cfg
        };
        assert_eq!(Ok(()), cfg.validate());
        let cfg = ObjectStoreWalConfig {
            durable_max_objects_per_second: Some(160),
            ..Default::default()
        };
        assert_eq!(Ok(()), cfg.validate());
        let config = ObjectStoreWalConfig {
            flush_interval: MIN_FLUSH_INTERVAL,
            ..Default::default()
        };
        assert_eq!(Ok(()), config.validate());
        // The prefix is left to `validate_prefix`.
        let config = ObjectStoreWalConfig {
            prefix: "/absolute".to_string(),
            ..Default::default()
        };
        assert_eq!(Ok(()), config.validate());

        let cases = [
            (
                ObjectStoreWalConfig {
                    durable_batch_wait_adaptive: true,
                    ..Default::default()
                },
                r#"durable_batch_wait_adaptive = "true": needs durable_batch_wait"#,
            ),
            (
                ObjectStoreWalConfig {
                    durable_max_objects_per_second: Some(0),
                    ..Default::default()
                },
                r#"durable_max_objects_per_second = "0": must be greater than 0"#,
            ),
            (
                ObjectStoreWalConfig {
                    durable_batch_wait: Some(Duration::from_micros(6250)),
                    durable_max_objects_per_second: Some(160),
                    ..Default::default()
                },
                r#"durable_max_objects_per_second = "160": must not be set together with durable_batch_wait"#,
            ),
            (
                ObjectStoreWalConfig {
                    flush_interval: Duration::from_millis(9),
                    ..Default::default()
                },
                r#"flush_interval = "9ms": must be at least 10ms"#,
            ),
            (
                ObjectStoreWalConfig {
                    max_batch_bytes: ReadableSize(0),
                    ..Default::default()
                },
                r#"max_batch_bytes = "0B": must be greater than 0"#,
            ),
            (
                ObjectStoreWalConfig {
                    max_unpersisted_bytes: ReadableSize(0),
                    ..Default::default()
                },
                r#"max_unpersisted_bytes = "0B": must be greater than 0"#,
            ),
            (
                ObjectStoreWalConfig {
                    max_unpersisted_age: Duration::ZERO,
                    ..Default::default()
                },
                r#"max_unpersisted_age = "0ns": must be greater than 0"#,
            ),
        ];
        for (config, expected) in cases {
            assert_eq!(expected, config.validate().unwrap_err().to_string());
        }
    }

    #[test]
    fn test_node_prefix() {
        let config = ObjectStoreWalConfig::default();
        assert_eq!(
            config.node_prefix(0, FIXED_DIRECTORY_GENERATION),
            "wal/datanodes/0/epochs/0"
        );

        let config = ObjectStoreWalConfig {
            prefix: "cluster-a/wal".to_string(),
            ..Default::default()
        };
        assert_eq!(
            config.node_prefix(3, 7),
            "cluster-a/wal/datanodes/3/epochs/7"
        );
    }
}
