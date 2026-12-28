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

//! Tests for a catchup that commits around the rollback of its migration.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use api::region::RegionResponse;
use api::v1::region::{StrictWindow, compact_request};
use api::v1::{ColumnSchema, Rows};
use async_trait::async_trait;
use common_base::Plugins;
use common_base::readable_size::ReadableSize;
use common_datasource::compression::CompressionType;
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_recordbatch::RecordBatches;
use common_time::util::current_time_millis;
use common_wal::config::object_store::{AckMode, FIXED_DIRECTORY_GENERATION, ObjectStoreWalConfig};
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use datatypes::value::Value;
use futures::TryStreamExt;
use log_store::ObjectStoreLogStore;
use object_store::ObjectStore;
use object_store::layers::mock::{self, BytesRange, MockLayerBuilder, RpRead, oio};
use object_store::services::Memory;
use parquet::file::reader::{FileReader, SerializedFileReader};
use partition::expr::col;
use rstest::rstest;
use store_api::ManifestVersion;
use store_api::logstore::LogStore;
use store_api::logstore::provider::Provider;
use store_api::region_engine::{
    RegionEngine, RegionManifestInfo, RegionRole, SetRegionRoleStateResponse,
    SetRegionRoleStateSuccess, SettableRegionRoleState, SyncRegionFromResponse,
};
use store_api::region_request::{
    EnterStagingRequest, PathType, RegionCatchupRequest, RegionCleanUpRequest, RegionCloseRequest,
    RegionCompactRequest, RegionDropRequest, RegionFlushReason, RegionFlushRequest,
    RegionOpenRequest, RegionPutRequest, RegionRequest, RegionTruncateRequest,
    StagingPartitionDirective,
};
use store_api::storage::{FileId, RegionId, ScanRequest};
use tokio::sync::{Notify, oneshot};

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::lease_test::promote_to_await_leader_lease;
use crate::engine::listener::{EventListener, FlushCancellationListener};
use crate::engine::open_test::new_dummy_fetcher;
use crate::engine::region_hook::{RegionHook, RegionHookRef};
use crate::engine::tail_replay_test::TailReplayListener;
use crate::error::Error;
use crate::manifest::action::{
    PendingTail, RegionEdit, RegionManifest, RegionMetaAction, RegionMetaActionList, UptoKind,
};
use crate::manifest::storage::{checkpoint_file, delta_file, gen_path, manifest_dir};
use crate::region::{MitoRegionRef, RegionLeaderState, RegionRoleState};
use crate::request::{BackgroundNotify, RegionEditRequest, WorkerRequest};
use crate::sst::file::FileMeta;
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CheckpointTaskBlocker, CreateRequestBuilder, TestEnv, build_rows, build_rows_for_key,
    encode_delta, flush_region, nop_action, publish_delta, put_rows, reopen_region, rows_schema,
    set_skip_wal_request,
};
use crate::time_provider::StdTimeProvider;
use crate::time_provider::mock::MockTimeProvider;
use crate::wal::EntryId;

/// The datanode the region leads on in the tests of a late handover.
const NODE_A: u64 = 0;
/// The datanode a migration moves the region to in the tests of a late handover.
const NODE_B: u64 = 1;

/// WAL options with the cluster's WAL prefix, which every datanode resolves to its own WAL.
fn cluster_wal_options() -> HashMap<String, String> {
    let options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(wal_config().prefix));
    HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&options).unwrap(),
    )])
}

/// Two datanodes with write leases that share the data storage and the WAL storage of a region
/// that leads on [NODE_A].
struct TwoNodes {
    _env: TestEnv,
    log_store_a: Arc<ObjectStoreLogStore>,
    log_store_b: Arc<ObjectStoreLogStore>,
    engine_a: MitoEngine,
    engine_b: MitoEngine,
    /// Records the tail replays of [NODE_B] and holds their commits while asked to.
    listener_b: Arc<TailReplayListener>,
    region_id: RegionId,
    table_dir: String,
    schema: Vec<ColumnSchema>,
}

impl TwoNodes {
    async fn new(prefix: &str) -> Self {
        let mut env = TestEnv::with_prefix(prefix).await;
        let wal_store = ObjectStore::new(Memory::default()).unwrap();
        let mut engines = Vec::new();
        let mut log_stores = Vec::new();
        let listener_b = Arc::new(TailReplayListener::default());
        for node_id in [NODE_A, NODE_B] {
            let log_store = ObjectStoreLogStore::try_new(
                wal_store.clone(),
                &wal_config(),
                node_id,
                FIXED_DIRECTORY_GENERATION,
            )
            .await
            .unwrap();
            let listener = (node_id == NODE_B).then(|| listener_b.clone() as _);
            let engine = env
                .create_engine_of_node(node_id, MitoConfig::default(), log_store.clone(), listener)
                .await;
            engine.require_write_lease();
            engine.freeze_lease_clock(Instant::now());
            engine.renew_node_lease(Instant::now() + Duration::from_secs(60));
            engines.push(engine);
            log_stores.push(log_store);
        }
        let engine_b = engines.pop().unwrap();
        let engine_a = engines.pop().unwrap();
        let log_store_b = log_stores.pop().unwrap();
        let log_store_a = log_stores.pop().unwrap();
        let region_id = RegionId::new(1, 1);
        let request = CreateRequestBuilder::new()
            .insert_option(WAL_OPTIONS_KEY, &cluster_wal_options()[WAL_OPTIONS_KEY])
            .build();
        let table_dir = request.table_dir.clone();
        let schema = rows_schema(&request);
        engine_a
            .handle_request(region_id, RegionRequest::Create(request))
            .await
            .unwrap();
        let nodes = Self {
            _env: env,
            log_store_a,
            log_store_b,
            engine_a,
            engine_b,
            listener_b,
            region_id,
            table_dir,
            schema,
        };
        assert!(nodes.grant_leader_lease(&nodes.engine_a));
        nodes
    }

    /// Grants `engine` a Leader lease of the region, as a heartbeat response does, and returns
    /// whether it promoted the region.
    fn grant_leader_lease(&self, engine: &MitoEngine) -> bool {
        engine
            .set_region_role_with_lease(
                self.region_id,
                RegionRole::Leader,
                Instant::now(),
                Instant::now() + Duration::from_secs(60),
                None,
            )
            .unwrap()
    }

    /// Downgrades the region on [NODE_A] as a migration's downgrade instruction does and returns
    /// the last entry id the downgrade reports.
    async fn downgrade_a(&self) -> EntryId {
        let engine = &self.engine_a;
        engine
            .set_region_role_state_gracefully(
                self.region_id,
                SettableRegionRoleState::DowngradingLeader,
            )
            .await
            .unwrap();
        let flush = RegionRequest::Flush(RegionFlushRequest {
            reason: Some(RegionFlushReason::Downgrading),
            ..Default::default()
        });
        engine.handle_request(self.region_id, flush).await.unwrap();
        let response = engine
            .set_region_role_state_gracefully(self.region_id, SettableRegionRoleState::Follower)
            .await
            .unwrap();
        let SetRegionRoleStateResponse::Success(SetRegionRoleStateSuccess::Mito { last_entry_id }) =
            response
        else {
            panic!("unexpected downgrade response {response:?}");
        };
        last_entry_id
    }

    /// Makes [NODE_A] the leader again after a rollback of the migration: the Leader lease of
    /// the next heartbeat, then the graceful promotion the datanode makes after it.
    async fn roll_back_to_a(&self) {
        assert!(self.grant_leader_lease(&self.engine_a));
        self.engine_a
            .set_region_role_state_gracefully(self.region_id, SettableRegionRoleState::Leader)
            .await
            .unwrap();
        assert!(self.region(&self.engine_a).is_writable());
    }

    /// Opens the region on [NODE_B] as a migration's candidate.
    async fn open_on_b(&self) {
        let request = RegionRequest::Open(RegionOpenRequest {
            engine: String::new(),
            table_dir: self.table_dir.clone(),
            options: cluster_wal_options(),
            skip_wal_replay: true,
            path_type: PathType::Bare,
            checkpoint: None,
            requirements: Default::default(),
        });
        self.engine_b
            .handle_request(self.region_id, request)
            .await
            .unwrap();
    }

    /// Starts the handover of the upgrade instruction on [NODE_B], with `entry_id` reported by
    /// [NODE_A], and holds it at its hand-off, before it takes the manifest lock.
    async fn start_held_handover(
        &self,
        entry_id: EntryId,
    ) -> tokio::task::JoinHandle<Result<RegionResponse, BoxedError>> {
        self.log_store_b.hold_creates();
        let engine = self.engine_b.clone();
        let region_id = self.region_id;
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            entry_id: Some(entry_id),
            source_node_id: Some(NODE_A),
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        let handover = tokio::spawn(async move { engine.handle_request(region_id, request).await });
        tokio::time::timeout(
            Duration::from_secs(10),
            self.log_store_b.wait_for_parked_creates(1),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!handover.is_finished());
        handover
    }

    /// Writes rows `[0, 3)` and flushes them and rows `[3, 6)` that stay in the WAL of
    /// [NODE_A], downgrades [NODE_A], opens the region on [NODE_B] and starts its handover held
    /// at its hand-off, then rolls the migration back: [NODE_A] leads again and acknowledges
    /// rows `[6, 9)` and updates of key 0 (flushed) to 100 and of key 3 (only in the WAL) to 33.
    /// Returns the held handover and the entry id the downgrade reported.
    async fn roll_back_during_handover(
        &self,
    ) -> (
        tokio::task::JoinHandle<Result<RegionResponse, BoxedError>>,
        EntryId,
    ) {
        self.roll_back_during_handover_opened(false).await
    }

    /// As [Self::roll_back_during_handover]; with `open_b_first`, [NODE_B] opens the region
    /// before the flush, as a migration opens its candidate before it flushes the leader, so it
    /// holds an older manifest than [NODE_A] when its handover starts.
    async fn roll_back_during_handover_opened(
        &self,
        open_b_first: bool,
    ) -> (
        tokio::task::JoinHandle<Result<RegionResponse, BoxedError>>,
        EntryId,
    ) {
        let a = &self.engine_a;
        self.put(a, build_rows(0, 3)).await;
        if open_b_first {
            self.open_on_b().await;
        }
        flush_region(a, self.region_id, None).await;
        if open_b_first {
            let held = self.manifest(&self.engine_b).await.manifest_version;
            assert!(held < self.manifest(a).await.manifest_version, "{held}");
        }
        self.put(a, build_rows(3, 6)).await;
        let last = self.downgrade_a().await;
        if !open_b_first {
            self.open_on_b().await;
        }
        let handover = self.start_held_handover(last).await;
        self.roll_back_to_a().await;
        self.put(a, build_rows(6, 9)).await;
        self.put(a, build_rows_for_key("0", 0, 1, 100)).await;
        self.put(a, build_rows_for_key("3", 3, 4, 33)).await;
        (handover, last)
    }

    /// Makes the next commit of [NODE_A], a flush, conflict with the version [NODE_B]
    /// committed, and returns the instance [NODE_A] reloads, a Follower.
    async fn reload_a(&self) -> MitoRegionRef {
        let a = &self.engine_a;
        let old = self.region(a);
        let flush = RegionRequest::Flush(RegionFlushRequest::default());
        let error = a.handle_request(self.region_id, flush).await.unwrap_err();
        assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
        assert!(old.is_follower());
        assert!(old.manifest_ctx.is_reload_pending());
        wait_until(|| is_replaced(a, &old)).await;
        let reloaded = self.region(a);
        assert!(reloaded.is_follower());
        reloaded
    }

    /// Grants [NODE_A] a Leader lease and waits until it has no tail left to replay.
    async fn lease_a(&self) {
        assert!(self.grant_leader_lease(&self.engine_a));
        wait_until(|| !self.region(&self.engine_a).version().has_pending_tails()).await;
    }

    /// [Self::reload_a], then [Self::lease_a].
    async fn reload_a_and_lease(&self) {
        self.reload_a().await;
        self.lease_a().await;
    }

    async fn manifest(&self, engine: &MitoEngine) -> Arc<RegionManifest> {
        self.region(engine).manifest_ctx.manifest().await
    }

    /// Returns the number of rows of each stored SST of the region that the manifest of
    /// `engine` does not reference.
    async fn unreferenced_ssts(&self, engine: &MitoEngine) -> Vec<i64> {
        let store = self._env.get_object_store().unwrap();
        let region_dir = region_dir_from_table_dir(&self.table_dir, self.region_id, PathType::Bare);
        let manifest = self.manifest(engine).await;
        let mut rows = Vec::new();
        for entry in store.list(&region_dir).await.unwrap() {
            let name = entry.name();
            if name.ends_with(".parquet")
                && !manifest
                    .files
                    .keys()
                    .any(|id| name.starts_with(&id.to_string()))
            {
                let bytes = store.read(entry.path()).await.unwrap().to_bytes();
                let reader = SerializedFileReader::new(bytes).unwrap();
                rows.push(reader.metadata().file_metadata().num_rows());
            }
        }
        rows
    }

    fn region(&self, engine: &MitoEngine) -> MitoRegionRef {
        engine.get_region(self.region_id).unwrap()
    }

    async fn put(&self, engine: &MitoEngine, rows: Vec<api::v1::Row>) {
        let rows = Rows {
            schema: self.schema.clone(),
            rows,
        };
        put_rows(engine, self.region_id, rows).await;
    }

    async fn close(&self, engine: &MitoEngine) {
        close_region(engine, self.region_id).await;
    }

    /// Returns the rows a scan of the region on `engine` reads, as `(tag, value, ts)` sorted by
    /// tag and ts.
    async fn scan(&self, engine: &MitoEngine) -> Vec<(String, String, String)> {
        let stream = engine
            .scan_to_stream(self.region_id, ScanRequest::default())
            .await
            .unwrap();
        let batches = RecordBatches::try_collect(stream).await.unwrap();
        let mut rows = batches
            .pretty_print()
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("| ") && !line.contains("tag_0"))
            .map(|line| {
                let cells = line
                    .split('|')
                    .map(str::trim)
                    .filter(|cell| !cell.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>();
                (cells[0].clone(), cells[1].clone(), cells[2].clone())
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    }
}

/// Returns the rows of keys `[start, end)` as [build_rows] writes them, in the form
/// [TwoNodes::scan] reads them, with the value `overrides` gives a key instead.
fn expected_rows(
    start: usize,
    end: usize,
    overrides: &[(usize, f64)],
) -> Vec<(String, String, String)> {
    let mut rows = (start..end)
        .map(|i| {
            let value = overrides
                .iter()
                .find(|(key, _)| *key == i)
                .map_or(i as f64, |(_, value)| *value);
            (
                i.to_string(),
                format!("{value:.1}"),
                common_time::Timestamp::new_millisecond(i as i64 * 1000)
                    .to_chrono_datetime()
                    .unwrap()
                    .format("%Y-%m-%dT%H:%M:%S")
                    .to_string(),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// Returns whether `error` is the refusal of a region that has WAL tails to recover.
fn is_pending_tails_refusal(error: &BoxedError) -> bool {
    matches!(
        error.as_any().downcast_ref::<Error>(),
        Some(Error::RegionPendingTails { .. })
    )
}

/// A migration from [NODE_A] to [NODE_B] whose upgrade outlasts its budget is rolled back while
/// the handover on [NODE_B] still runs, and [NODE_A] leads again and acknowledges writes. The
/// handover then commits, as nothing but the stop of the region on [NODE_B] refuses it, and
/// [NODE_A]'s next commit conflicts, so [NODE_A] reloads and replays the tail of its own entries
/// up to the reported one. Every row [NODE_A] acknowledged is read once with its newest value.
///
/// The test pins the order in which [NODE_B] commits no replay of that tail before it is closed
/// (its tail replay is held); `test_candidate_replays_tail_before_its_close` covers the other.
/// With `open_b_first`, [NODE_B] opens the region before [NODE_A]'s flush, as a migration opens
/// its candidate, and still commits on top of [NODE_A]'s latest version.
#[rstest]
#[case::candidate_opened_after_downgrade(false)]
#[case::candidate_opened_before_flush(true)]
#[tokio::test]
async fn test_late_handover_commit_after_rollback(#[case] open_b_first: bool) {
    let nodes = TwoNodes::new("late-handover-after-rollback").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, last) = nodes.roll_back_during_handover_opened(open_b_first).await;
    let before = nodes.manifest(a).await;
    let a_last = nodes.region(a).version_control.current().last_entry_id;
    assert!(a_last > last);

    nodes.listener_b.hold_from(1);
    nodes.log_store_b.release_creates();
    handover.await.unwrap().unwrap();

    // NODE_B commits the next version on top of NODE_A's latest: no rows of its own, a floor of
    // NODE_B at the reported entry, NODE_A's entries above the flushed one up to it as a tail,
    // and a committed sequence raised by the gap above the sequences NODE_B knows of, which here
    // are the flushed ones.
    let region_b = nodes.region(b);
    assert!(region_b.is_writable());
    assert!(region_b.manifest_ctx.awaits_leader_lease());
    let handed_over = nodes.manifest(b).await;
    assert_eq!(before.manifest_version + 1, handed_over.manifest_version);
    assert_eq!(before.flushed_entry_id, handed_over.flushed_entry_id);
    assert_eq!(before.files.len(), handed_over.files.len());
    assert_eq!(
        Some((1 << 40) + before.flushed_sequence),
        handed_over.committed_sequence
    );
    assert_eq!(BTreeMap::from([(NODE_B, last)]), handed_over.handoff_floors);
    let tails = vec![PendingTail {
        node_id: NODE_A,
        after: before.flushed_entry_id,
        upto: last,
        upto_kind: UptoKind::Reported,
    }];
    assert_eq!(tails, handed_over.pending_tails);
    // The next heartbeat of NODE_B closes the region it does not own.
    nodes.close(b).await;

    // NODE_A's next commit conflicts; it reloads from that version and replays its WAL above
    // the reported entry: rows [6, 9) and the updates of keys 0 and 3.
    let reloaded = nodes.reload_a().await;
    assert_eq!(a_last, reloaded.version_control.current().last_entry_id);
    assert_eq!(5, reloaded.version().memtables.num_rows());
    assert_eq!(tails, reloaded.version().pending_tails);
    assert_eq!(
        handed_over.manifest_version,
        nodes.manifest(a).await.manifest_version
    );
    // The failed flush keeps its SST, as a conflict may have persisted the edit: 7 rows, keys 0
    // and 3 to 8, all of them in NODE_A's WAL.
    assert_eq!(vec![7], nodes.unreferenced_ssts(a).await);
    let refused = a
        .scan_to_stream(nodes.region_id, ScanRequest::default())
        .await
        .map(|_| ())
        .unwrap_err();
    assert!(is_pending_tails_refusal(&refused), "{refused:?}");
    assert!(
        stored_entry_ids(&nodes.log_store_a, nodes.region_id)
            .await
            .contains(&last)
    );

    // A Leader lease makes NODE_A writable; it replays its tail and commits the next version,
    // which releases the tail's entries from its WAL.
    nodes.lease_a().await;
    let replayed = nodes.manifest(a).await;
    assert_eq!(handed_over.manifest_version + 1, replayed.manifest_version);
    assert_eq!(last, replayed.flushed_entry_id);
    assert!(replayed.pending_tails.is_empty());
    assert!(
        !stored_entry_ids(&nodes.log_store_a, nodes.region_id)
            .await
            .contains(&last)
    );
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );

    // New writes and updates of existing keys win over every earlier row.
    nodes.put(a, build_rows(9, 10)).await;
    nodes.put(a, build_rows_for_key("6", 6, 7, 66)).await;
    nodes.put(a, build_rows_for_key("3", 3, 4, 333)).await;
    nodes.put(a, build_rows_for_key("1", 1, 2, 11)).await;
    assert_eq!(
        expected_rows(0, 10, &[(0, 100.0), (1, 11.0), (3, 333.0), (6, 66.0)]),
        nodes.scan(a).await
    );
}

/// As [test_late_handover_commit_after_rollback], but [NODE_B], writable and awaiting its Leader
/// lease, replays [NODE_A]'s tail and commits it before it is closed. [NODE_A]'s next commit
/// conflicts, and it reloads with no tail: the rows at or below the reported entry are in the
/// SSTs [NODE_B] wrote, and [NODE_A] replays only its own entries above it.
#[tokio::test]
async fn test_candidate_replays_tail_before_its_close() {
    let nodes = TwoNodes::new("candidate-replays-tail-first").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, last) = nodes.roll_back_during_handover().await;
    let before = nodes.manifest(a).await;
    let a_last = nodes.region(a).version_control.current().last_entry_id;
    nodes.log_store_b.release_creates();
    handover.await.unwrap().unwrap();
    wait_until(|| !nodes.region(b).version().has_pending_tails()).await;
    let replayed = nodes.manifest(b).await;
    assert_eq!(before.manifest_version + 2, replayed.manifest_version);
    assert_eq!(last, replayed.flushed_entry_id);
    assert!(replayed.pending_tails.is_empty());
    assert_eq!(before.files.len() + 1, replayed.files.len());
    nodes.close(b).await;

    let reloaded = nodes.reload_a().await;
    assert!(reloaded.version().pending_tails.is_empty());
    assert_eq!(a_last, reloaded.version_control.current().last_entry_id);
    assert_eq!(5, reloaded.version().memtables.num_rows());
    // The Follower reads every acknowledged row: no tail is left to recover.
    let expected = expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]);
    assert_eq!(expected, nodes.scan(a).await);
    nodes.lease_a().await;
    assert_eq!(expected, nodes.scan(a).await);
    assert_eq!(
        replayed.manifest_version,
        nodes.manifest(a).await.manifest_version
    );
    // Only the SST of NODE_A's failed flush is unreferenced.
    assert_eq!(vec![7], nodes.unreferenced_ssts(a).await);
    nodes.put(a, build_rows_for_key("3", 3, 4, 333)).await;
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 333.0)]),
        nodes.scan(a).await
    );
}

/// As [test_late_handover_commit_after_rollback], but [NODE_B] is not closed, and both nodes
/// replay [NODE_A]'s tail: [NODE_B]'s replay is held before its commit while [NODE_A] reloads,
/// replays the tail and commits it. The test records what [NODE_B]'s commit then does.
#[tokio::test]
async fn test_rolled_back_leader_and_candidate_both_replay_tail() {
    let nodes = TwoNodes::new("both-replay-tail").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, _) = nodes.roll_back_during_handover().await;
    nodes.listener_b.hold_from(1);
    nodes.log_store_b.release_creates();
    handover.await.unwrap().unwrap();
    // NODE_B's replay has written its SST and waits to commit it.
    wait_until(|| nodes.listener_b.commits() >= 1).await;
    let handed_over = nodes.manifest(b).await.manifest_version;

    nodes.reload_a_and_lease().await;
    assert_eq!(handed_over + 1, nodes.manifest(a).await.manifest_version);
    nodes.listener_b.hold_from(0);
    wait_until(|| nodes.listener_b.ended() >= 1).await;

    // NODE_B's commit lost: nothing it replayed is in the manifest, it is no longer writable,
    // and its replayed SST (keys 3 to 5) is left unreferenced, with the SST of NODE_A's failed
    // flush.
    assert_eq!(0, nodes.listener_b.commit_ends());
    assert!(!nodes.region(b).is_writable());
    assert_eq!(handed_over + 1, nodes.manifest(a).await.manifest_version);
    let mut unreferenced = nodes.unreferenced_ssts(a).await;
    unreferenced.sort_unstable();
    assert_eq!(vec![3, 7], unreferenced);
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );
}

/// As [test_late_handover_commit_after_rollback], with a commit by [NODE_A] after the rollback
/// before the handover takes the manifest lock: the handover's commit fails, and the region on
/// [NODE_B] stays a Follower at the manifest it read, which no reload awaits.
#[tokio::test]
async fn test_late_handover_after_commit_of_rolled_back_leader() {
    let nodes = TwoNodes::new("late-handover-after-leader-commit").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, _) = nodes.roll_back_during_handover().await;
    let read_by_b = nodes.manifest(b).await.manifest_version;
    let region = nodes.region(a);
    flush_region(a, nodes.region_id, None).await;
    let version = next_manifest_version(&region).await;
    assert_eq!(read_by_b + 2, version);

    nodes.log_store_b.release_creates();
    let error = handover.await.unwrap().unwrap_err();
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    let region_b = nodes.region(b);
    assert!(region_b.is_follower());
    assert!(!region_b.manifest_ctx.is_reload_pending());
    assert_eq!(read_by_b, nodes.manifest(b).await.manifest_version);

    // NODE_A is undisturbed: same instance, writable, at the version it committed.
    assert!(Arc::ptr_eq(&region, &nodes.region(a)));
    assert!(region.is_writable());
    assert_eq!(version, next_manifest_version(&region).await);
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );
}

/// As [test_late_handover_commit_after_rollback], but the default close the next heartbeat of
/// [NODE_B] sends stops the region before its handover takes the manifest lock: the handover
/// fails, the manifest keeps its version, and [NODE_A] commits and reads as if no migration ran.
#[tokio::test]
async fn test_close_before_late_handover_commit() {
    let nodes = TwoNodes::new("close-before-late-handover").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, _) = nodes.roll_back_during_handover().await;
    let version = next_manifest_version(&nodes.region(a)).await;

    nodes.close(b).await;
    nodes.log_store_b.release_creates();
    let error = handover.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    assert!(b.get_region(nodes.region_id).is_none());

    // NODE_A commits the version the handover would have taken.
    let region = nodes.region(a);
    flush_region(a, nodes.region_id, None).await;
    assert_eq!(version + 1, next_manifest_version(&region).await);
    assert!(Arc::ptr_eq(&region, &nodes.region(a)));
    assert!(region.is_writable());
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );
}

/// After the late handover commit [NODE_B] is writable while it awaits its Leader lease. This
/// test writes to it directly; in a cluster the route never points to [NODE_B] in this sequence,
/// so a client must write there anyway, which the test does not model. The write is
/// acknowledged, the default close of [NODE_B] commits nothing, and [NODE_A] does not have the
/// row after its reload. A later open of the region on [NODE_B] that replays its WAL, which no
/// migration step does, replays the row.
#[tokio::test]
async fn test_writes_to_late_handover_candidate() {
    let nodes = TwoNodes::new("writes-to-late-handover-candidate").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, _) = nodes.roll_back_during_handover().await;
    nodes.listener_b.hold_from(1);
    nodes.log_store_b.release_creates();
    handover.await.unwrap().unwrap();
    let region_b = nodes.region(b);
    assert!(region_b.is_writable());
    let handed_over = nodes.manifest(b).await.manifest_version;

    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: false,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows_for_key("20", 20, 21, 20),
        },
        hint: None,
        partition_expr_version: None,
    });
    let written = b.handle_request(nodes.region_id, put).await.unwrap();
    assert_eq!(1, written.affected_rows);
    nodes.close(b).await;

    // The close committed no flush: NODE_A reloads at the version of the handover.
    nodes.reload_a().await;
    assert_eq!(handed_over, nodes.manifest(a).await.manifest_version);
    nodes.lease_a().await;
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );

    let request = RegionRequest::Open(RegionOpenRequest {
        engine: String::new(),
        table_dir: nodes.table_dir.clone(),
        options: cluster_wal_options(),
        skip_wal_replay: false,
        path_type: PathType::Bare,
        checkpoint: None,
        requirements: Default::default(),
    });
    b.handle_request(nodes.region_id, request).await.unwrap();
    assert_eq!(1, nodes.region(b).version().memtables.num_rows());
    let scanned = nodes.scan(b).await;
    assert!(
        scanned.contains(&(
            "20".to_string(),
            "20.0".to_string(),
            "1970-01-01T00:00:20".to_string()
        )),
        "{scanned:?}"
    );
}

/// After the rollback [NODE_A] acknowledges rows `[10, 12)` written without the WAL, and reads
/// them. The late handover commits; [NODE_A] still reads them and acknowledges row 12 through
/// the WAL. Its next flush writes an SST of its memtable, the commit conflicts and [NODE_A]
/// reloads from the manifest and its WAL. The rows written without the WAL are lost: the only
/// copy left is the SST of the failed flush, which the manifest does not reference, as a
/// conflict may have persisted the edit and its SSTs are kept.
#[tokio::test]
async fn test_skip_wal_rows_after_late_handover_commit() {
    let nodes = TwoNodes::new("skip-wal-rows-after-late-handover").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    let (handover, _) = nodes.roll_back_during_handover().await;
    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: true,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows(10, 12),
        },
        hint: None,
        partition_expr_version: None,
    });
    let written = a.handle_request(nodes.region_id, put).await.unwrap();
    assert_eq!(2, written.affected_rows);
    assert!(a.has_skip_wal_writes(nodes.region_id));
    let mut acknowledged = expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]);
    acknowledged.extend(expected_rows(10, 12, &[]));
    acknowledged.sort();
    assert_eq!(acknowledged, nodes.scan(a).await);
    // NODE_B commits no tail replay before its close.
    nodes.listener_b.hold_from(1);
    nodes.log_store_b.release_creates();
    handover.await.unwrap().unwrap();
    nodes.close(b).await;
    // NODE_A does not know of the commit yet: it reads the rows and acknowledges more.
    assert_eq!(acknowledged, nodes.scan(a).await);
    nodes.put(a, build_rows(12, 13)).await;

    nodes.reload_a_and_lease().await;

    // The rows written without the WAL are gone; every other acknowledged row is read.
    let mut expected = expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]);
    expected.extend(expected_rows(12, 13, &[]));
    expected.sort();
    assert_eq!(expected, nodes.scan(a).await);
    // One stored SST is not in the manifest: the failed flush's, holding the 10 rows its
    // memtable had (keys 0, 3 to 8 and 10 to 12).
    assert_eq!(vec![10], nodes.unreferenced_ssts(a).await);
}

/// What a source that a takeover does not hear from goes through before the takeover commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakeoverSource {
    /// Its lease expires, and its countdown makes the region a Follower.
    LeaseExpired,
    /// It reconnects before its countdown fires, while the route marks the region downgrading,
    /// so each heartbeat grants a DowngradingLeader lease and the region never is a Follower.
    Reconnected,
    /// It restarts and opens the region, a Follower until a Leader lease, before the takeover
    /// commits.
    Restarted,
}

impl TwoNodes {
    /// Grants the region on [NODE_A] a lease of a heartbeat sent now and, as the datanode does
    /// for an applied Leader lease of a region that was no leader, promotes it gracefully.
    async fn heartbeat_a(&self, role: RegionRole, deadline: Instant) {
        let a = &self.engine_a;
        a.renew_node_lease(deadline);
        let was_follower = a.role(self.region_id) == Some(RegionRole::Follower);
        let applied = a
            .set_region_role_with_lease(self.region_id, role, Instant::now(), deadline, None)
            .unwrap();
        if applied && was_follower && role == RegionRole::Leader {
            a.set_region_role_state_gracefully(self.region_id, SettableRegionRoleState::Leader)
                .await
                .unwrap();
        }
    }

    /// Sends [NODE_B] the catchup of an upgrade instruction without an entry id, and grants the
    /// candidate lease it waits for. Returns the takeover held at its hand-off, before it takes
    /// the manifest lock.
    async fn start_held_takeover(
        &self,
    ) -> tokio::task::JoinHandle<Vec<(RegionId, Result<RegionResponse, BoxedError>)>> {
        self.log_store_b.hold_creates();
        let region_id = self.region_id;
        let request = RegionCatchupRequest {
            set_writable: true,
            source_node_id: Some(NODE_A),
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        };
        let takeover = tokio::spawn({
            let engine = self.engine_b.clone();
            async move {
                engine
                    .handle_batch_catchup_requests(1, vec![(region_id, request)])
                    .await
                    .unwrap()
            }
        });
        let leases = self.engine_b.inner.workers.granted_leases();
        wait_until(|| leases.is_waiting(region_id)).await;
        self.engine_b
            .set_region_role_with_lease(
                region_id,
                RegionRole::Follower,
                Instant::now(),
                Instant::now() + Duration::from_secs(60),
                Some(CANDIDATE_LEASE_ID),
            )
            .unwrap();
        wait_until(|| !leases.is_waiting(region_id)).await;
        tokio::time::timeout(
            Duration::from_secs(10),
            self.log_store_b.wait_for_parked_creates(1),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(!takeover.is_finished());
        takeover
    }

    async fn commit_takeover(
        &self,
        takeover: tokio::task::JoinHandle<Vec<(RegionId, Result<RegionResponse, BoxedError>)>>,
    ) {
        self.log_store_b.release_creates();
        let (_, result) = takeover.await.unwrap().pop().unwrap();
        result.unwrap();
    }
}

/// The downgrade of a migration does not reach [NODE_A], so the migration waits until
/// [NODE_A]'s lease expired and takes the region over on [NODE_B], then rolls back. Whatever
/// `source` went through, the next Leader lease makes it writable at the manifest it held, so
/// it acknowledges rows on top of a version that the takeover already committed
/// (`commit_first`) or commits afterwards. Its next commit conflicts, and the rows it
/// acknowledged without the WAL after the rollback are lost.
#[rstest]
#[tokio::test]
async fn test_takeover_commit_around_rollback(
    #[values(
        TakeoverSource::LeaseExpired,
        TakeoverSource::Reconnected,
        TakeoverSource::Restarted
    )]
    source: TakeoverSource,
    #[values(true, false)] commit_first: bool,
) {
    let nodes = TwoNodes::new("takeover-around-rollback").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.put(a, build_rows(0, 3)).await;
    nodes.open_on_b().await;
    flush_region(a, nodes.region_id, None).await;
    nodes.put(a, build_rows(3, 6)).await;

    // The leases granted so far end within 60 seconds.
    let expired = Instant::now() + Duration::from_secs(90);
    a.freeze_lease_clock(expired);
    let deadline = expired + Duration::from_secs(60);
    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: false,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows(20, 21),
        },
        hint: None,
        partition_expr_version: None,
    });
    a.handle_request(nodes.region_id, put).await.unwrap_err();
    match source {
        TakeoverSource::LeaseExpired => a
            .set_region_role(nodes.region_id, RegionRole::Follower)
            .unwrap(),
        TakeoverSource::Reconnected => {
            nodes
                .heartbeat_a(RegionRole::DowngradingLeader, deadline)
                .await;
            assert_eq!(
                RegionRoleState::Leader(RegionLeaderState::Downgrading),
                nodes.region(a).state()
            );
        }
        TakeoverSource::Restarted => {
            nodes.close(a).await;
            let request = RegionRequest::Open(RegionOpenRequest {
                engine: String::new(),
                table_dir: nodes.table_dir.clone(),
                options: cluster_wal_options(),
                skip_wal_replay: false,
                path_type: PathType::Bare,
                checkpoint: None,
                requirements: Default::default(),
            });
            a.handle_request(nodes.region_id, request).await.unwrap();
            assert!(nodes.region(a).is_follower());
        }
    }
    let held_by_a = nodes.manifest(a).await.manifest_version;
    let takeover = nodes.start_held_takeover().await;
    // NODE_B commits no tail replay before its close.
    nodes.listener_b.hold_from(1);
    let takeover = if commit_first {
        nodes.commit_takeover(takeover).await;
        None
    } else {
        Some(takeover)
    };

    // The rollback restores the route, so the next heartbeat grants a Leader lease.
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    assert!(nodes.region(a).is_writable());
    assert_eq!(held_by_a, nodes.manifest(a).await.manifest_version);
    nodes.put(a, build_rows(6, 9)).await;
    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: true,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows(10, 12),
        },
        hint: None,
        partition_expr_version: None,
    });
    let written = a.handle_request(nodes.region_id, put).await.unwrap();
    assert_eq!(2, written.affected_rows);
    if let Some(takeover) = takeover {
        nodes.commit_takeover(takeover).await;
    }
    assert_eq!(held_by_a + 1, nodes.manifest(b).await.manifest_version);
    nodes.close(b).await;
    let mut acknowledged = expected_rows(0, 9, &[]);
    acknowledged.extend(expected_rows(10, 12, &[]));
    acknowledged.sort();
    assert_eq!(acknowledged, nodes.scan(a).await);

    nodes.reload_a().await;
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    wait_until(|| !nodes.region(a).version().has_pending_tails()).await;
    assert_eq!(expected_rows(0, 9, &[]), nodes.scan(a).await);
}

/// Rows acknowledged without the WAL survive a lease expiry that no migration follows: the
/// region keeps its memtable as a Follower, and the next Leader lease makes it writable again.
#[tokio::test]
async fn test_skip_wal_rows_survive_lease_expiry() {
    let nodes = TwoNodes::new("skip-wal-rows-lease-expiry").await;
    let a = &nodes.engine_a;
    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: true,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows(0, 3),
        },
        hint: None,
        partition_expr_version: None,
    });
    a.handle_request(nodes.region_id, put).await.unwrap();
    let expired = Instant::now() + Duration::from_secs(90);
    a.freeze_lease_clock(expired);
    a.set_region_role(nodes.region_id, RegionRole::Follower)
        .unwrap();

    nodes
        .heartbeat_a(RegionRole::Leader, expired + Duration::from_secs(60))
        .await;

    assert!(a.has_skip_wal_writes(nodes.region_id));
    flush_region(a, nodes.region_id, None).await;
    assert_eq!(expected_rows(0, 3, &[]), nodes.scan(a).await);
}

impl TwoNodes {
    /// Sends [NODE_B] the catchups of an upgrade instruction in one batch, as the datanode does,
    /// and gives up on them once `delayed` returns, as the datanode does when its timeout fires:
    /// the timeout drops the future of the batch.
    async fn give_up_catchups(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionCatchupRequest)>,
        delayed: impl Future<Output = ()>,
    ) {
        let mut catchups = Box::pin(
            self.engine_b
                .handle_batch_catchup_requests(parallelism, requests),
        );
        tokio::select! {
            result = &mut catchups => panic!("the catchups ended: {:?}", result.map(|_| ())),
            () = delayed => {}
        }
        tokio::time::timeout(Duration::from_millis(1), catchups)
            .await
            .map(|_| ())
            .unwrap_err();
    }

    /// The catchup request of an upgrade instruction, a takeover without `entry_id`.
    fn upgrade_request(&self, entry_id: Option<EntryId>) -> (RegionId, RegionCatchupRequest) {
        let request = RegionCatchupRequest {
            set_writable: true,
            entry_id,
            source_node_id: Some(NODE_A),
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        };
        (self.region_id, request)
    }

    fn grant_candidate_lease_to_b(&self) {
        self.engine_b
            .set_region_role_with_lease(
                self.region_id,
                RegionRole::Follower,
                Instant::now(),
                Instant::now() + Duration::from_secs(60),
                Some(CANDIDATE_LEASE_ID),
            )
            .unwrap();
    }

    async fn wait_for_held_handoff(&self) {
        tokio::time::timeout(
            Duration::from_secs(10),
            self.log_store_b.wait_for_parked_creates(1),
        )
        .await
        .unwrap()
        .unwrap();
    }

    /// Writes rows `[0, 3)` and flushes them after [NODE_B] opened the region, so [NODE_B] is
    /// behind the manifest of [NODE_A], and rows `[3, 6)` that stay in the WAL of [NODE_A].
    async fn write_behind_candidate(&self) {
        let a = &self.engine_a;
        self.put(a, build_rows(0, 3)).await;
        self.open_on_b().await;
        flush_region(a, self.region_id, None).await;
        self.put(a, build_rows(3, 6)).await;
    }

    /// [NODE_A], leading again, acknowledges rows `[6, 9)`, flushes if `commit`, and acknowledges
    /// rows `[10, 12)` written without the WAL.
    async fn write_after_rollback(&self, commit: bool) {
        let a = &self.engine_a;
        self.put(a, build_rows(6, 9)).await;
        if commit {
            flush_region(a, self.region_id, None).await;
        }
        let put = RegionRequest::Put(RegionPutRequest {
            skip_wal: true,
            rows: Rows {
                schema: self.schema.clone(),
                rows: build_rows(10, 12),
            },
            hint: None,
            partition_expr_version: None,
        });
        let written = a.handle_request(self.region_id, put).await.unwrap();
        assert_eq!(2, written.affected_rows);
        assert_eq!(acknowledged_after_rollback(), self.scan(a).await);
    }

    /// Waits until [NODE_B] is writable and asserts that it committed the version after
    /// [NODE_A]'s, that [NODE_A]'s next commit conflicts, and that of the rows [NODE_A]
    /// acknowledged exactly those written without the WAL are lost.
    async fn assert_committed_and_rows_lost(&self, deadline: Instant) {
        let (a, b) = (&self.engine_a, &self.engine_b);
        wait_until(|| self.region(b).is_writable()).await;
        assert_eq!(
            self.manifest(a).await.manifest_version + 1,
            self.manifest(b).await.manifest_version
        );
        self.close(b).await;
        assert_eq!(acknowledged_after_rollback(), self.scan(a).await);
        self.reload_a().await;
        self.heartbeat_a(RegionRole::Leader, deadline).await;
        wait_until(|| !self.region(a).version().has_pending_tails()).await;
        assert_eq!(expected_rows(0, 9, &[]), self.scan(a).await);
    }

    /// Asserts that [NODE_A]'s next commit takes the next version and keeps every row.
    async fn assert_nothing_committed_by_b(&self) {
        let a = &self.engine_a;
        let region = self.region(a);
        let version = next_manifest_version(&region).await;
        flush_region(a, self.region_id, None).await;
        assert_eq!(version, self.manifest(a).await.manifest_version);
        assert!(Arc::ptr_eq(&region, &self.region(a)));
        assert!(region.is_writable());
        assert_eq!(acknowledged_after_rollback(), self.scan(a).await);
    }
}

/// The rows [NODE_A] acknowledged once [TwoNodes::write_after_rollback] returned.
fn acknowledged_after_rollback() -> Vec<(String, String, String)> {
    let mut rows = expected_rows(0, 9, &[]);
    rows.extend(expected_rows(10, 12, &[]));
    rows.sort();
    rows
}

/// The datanode gives up on a handover that is delayed in [NODE_B]'s engine, and the migration
/// rolls back. The handover goes on and commits after [NODE_A] acknowledged rows as the leader
/// again, whether it is delayed
/// - at its hand-off, after it read the manifest;
/// - or before it reads the manifest (`before_reopen`): then also on top of a version that
///   [NODE_A] committed after the rollback.
///
/// [NODE_A]'s next commit conflicts, and its rows written without the WAL are lost.
#[rstest]
#[tokio::test]
async fn test_handover_commits_after_its_caller_gave_up(
    #[values(false, true)] before_reopen: bool,
) {
    let nodes = TwoNodes::new("handover-caller-gave-up").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    let request = nodes.upgrade_request(Some(last));
    // NODE_B commits no tail replay before its close.
    nodes.listener_b.hold_from(1);
    let reopen = &nodes.listener_b.park_catchup_reopen;
    if before_reopen {
        reopen.arm();
        nodes
            .give_up_catchups(1, vec![request], reopen.wait_entered())
            .await;
    } else {
        nodes.log_store_b.hold_creates();
        nodes
            .give_up_catchups(1, vec![request], nodes.wait_for_held_handoff())
            .await;
        // A retry is refused while the catchup nobody waits for runs.
        let retried = b.handle_batch_catchup_requests(1, vec![request]).await;
        let error = retried.unwrap().pop().unwrap().1.unwrap_err();
        assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    }

    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(before_reopen).await;
    assert!(nodes.region(b).is_follower());
    assert!(nodes.manifest(b).await.manifest_version <= nodes.manifest(a).await.manifest_version);
    reopen.release();
    nodes.log_store_b.release_creates();

    nodes
        .assert_committed_and_rows_lost(Instant::now() + Duration::from_secs(60))
        .await;
}

/// As [test_handover_commits_after_its_caller_gave_up], with two regions in the batch. With one
/// permit the second region still waits for it when the datanode gives up, so its catchup never
/// reaches the worker and commits nothing. With two permits both regions commit.
#[rstest]
#[tokio::test]
async fn test_batch_handover_after_its_caller_gave_up(#[values(1, 2)] parallelism: usize) {
    let mut nodes = TwoNodes::new("batch-handover-caller-gave-up").await;
    let regions = [nodes.region_id, RegionId::new(1, 2)];
    let create = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &cluster_wal_options()[WAL_OPTIONS_KEY])
        .build();
    nodes
        .engine_a
        .handle_request(regions[1], RegionRequest::Create(create))
        .await
        .unwrap();
    let mut requests = Vec::new();
    for region_id in regions {
        nodes.region_id = region_id;
        nodes.grant_leader_lease(&nodes.engine_a);
        nodes.write_behind_candidate().await;
        let last = nodes.downgrade_a().await;
        requests.push(nodes.upgrade_request(Some(last)));
    }
    nodes.listener_b.hold_from(1);
    nodes.log_store_b.hold_creates();
    nodes
        .give_up_catchups(parallelism, requests, nodes.wait_for_held_handoff())
        .await;
    for region_id in regions {
        nodes.region_id = region_id;
        nodes.roll_back_to_a().await;
        nodes.write_after_rollback(false).await;
    }
    nodes.log_store_b.release_creates();

    let deadline = Instant::now() + Duration::from_secs(60);
    nodes.region_id = regions[0];
    nodes.assert_committed_and_rows_lost(deadline).await;
    nodes.region_id = regions[1];
    if parallelism == 2 {
        nodes.assert_committed_and_rows_lost(deadline).await;
        return;
    }
    // The worker answers a role change sent now after it handled every earlier request.
    let b = &nodes.engine_b;
    b.set_region_role_state_gracefully(nodes.region_id, SettableRegionRoleState::Follower)
        .await
        .unwrap();
    assert!(!b.is_region_catching_up(nodes.region_id));
    assert!(!nodes.region(b).manifest_ctx.is_catching_up());
    assert!(nodes.region(b).is_follower());
    nodes.assert_nothing_committed_by_b().await;
}

/// What delays a takeover in [NODE_B]'s engine when the datanode gives up on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TakeoverDelay {
    /// Its hand-off, after its candidate lease arrived.
    Handoff,
    /// Its candidate lease, which the metasrv no longer grants after the rollback.
    CandidateLease,
    /// The reopen of the region, during which its candidate lease arrives and, after the
    /// rollback, [NODE_A] commits.
    Reopen,
}

/// As [test_handover_commits_after_its_caller_gave_up], for a takeover from a source whose lease
/// expired. One that received its candidate lease before the rollback commits. One that did not
/// waits for it until [NODE_B] closes the region, and one that finds a version [NODE_A] committed
/// since the takeover began is refused.
#[rstest]
#[case::handoff(TakeoverDelay::Handoff)]
#[case::candidate_lease(TakeoverDelay::CandidateLease)]
#[case::reopen(TakeoverDelay::Reopen)]
#[tokio::test]
async fn test_takeover_after_its_caller_gave_up(#[case] delay: TakeoverDelay) {
    let nodes = TwoNodes::new("takeover-caller-gave-up").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    // The leases granted so far end within 60 seconds.
    let expired = Instant::now() + Duration::from_secs(90);
    let deadline = expired + Duration::from_secs(60);
    a.freeze_lease_clock(expired);
    a.set_region_role(nodes.region_id, RegionRole::Follower)
        .unwrap();

    nodes.listener_b.hold_from(1);
    let reopen = &nodes.listener_b.park_catchup_reopen;
    let leases = b.inner.workers.granted_leases();
    let waiting = || leases.is_waiting(nodes.region_id);
    let delayed = async {
        match delay {
            TakeoverDelay::Handoff => {
                wait_until(waiting).await;
                nodes.grant_candidate_lease_to_b();
                wait_until(|| !waiting()).await;
                nodes.wait_for_held_handoff().await;
            }
            TakeoverDelay::CandidateLease => wait_until(waiting).await,
            TakeoverDelay::Reopen => {
                reopen.wait_entered().await;
                nodes.grant_candidate_lease_to_b();
            }
        }
    };
    match delay {
        TakeoverDelay::Handoff => nodes.log_store_b.hold_creates(),
        TakeoverDelay::CandidateLease => {}
        TakeoverDelay::Reopen => reopen.arm(),
    }
    nodes
        .give_up_catchups(1, vec![nodes.upgrade_request(None)], delayed)
        .await;

    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    nodes
        .write_after_rollback(delay == TakeoverDelay::Reopen)
        .await;
    match delay {
        TakeoverDelay::Handoff => {
            nodes.log_store_b.release_creates();
            nodes.assert_committed_and_rows_lost(deadline).await;
            return;
        }
        TakeoverDelay::CandidateLease => {
            assert!(waiting());
            nodes.close(b).await;
            wait_until(|| !waiting()).await;
        }
        TakeoverDelay::Reopen => {
            reopen.release();
            wait_until(|| !nodes.region(b).manifest_ctx.is_catching_up()).await;
            assert!(nodes.region(b).is_follower());
            assert_eq!(
                nodes.manifest(a).await.manifest_version,
                nodes.manifest(b).await.manifest_version
            );
        }
    }
    nodes.assert_nothing_committed_by_b().await;
}

/// The lease of [NODE_B] expires while a handover nobody waits for runs. The log store refuses
/// its hand-off, so the handover fails and a retry succeeds under a renewed lease; a handover
/// that is past its hand-off (`handed_off`) commits without a lease.
#[rstest]
#[tokio::test]
async fn test_handover_after_the_lease_of_its_node_expired(
    #[values(false, true)] handed_off: bool,
) {
    let nodes = TwoNodes::new("handover-node-lease-expired").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes
        .log_store_b
        .set_io_permit(b.object_store_wal_io_permit())
        .unwrap();
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    let version = nodes.manifest(a).await.manifest_version;
    nodes.listener_b.hold_from(1);
    nodes.log_store_b.hold_creates();
    let request = nodes.upgrade_request(Some(last));
    nodes
        .give_up_catchups(1, vec![request], nodes.wait_for_held_handoff())
        .await;
    let expired = Instant::now() + Duration::from_secs(90);

    let region = nodes.region(b);
    if handed_off {
        let manager = region.manifest_ctx.manifest_manager.write().await;
        nodes.log_store_b.release_creates();
        // Durable only after the hand-off of the handover.
        nodes
            .log_store_b
            .handoff(&region.provider, last)
            .await
            .unwrap();
        b.freeze_lease_clock(expired);
        drop(manager);
        wait_until(|| nodes.region(b).is_writable()).await;
        assert_eq!(version + 1, nodes.manifest(b).await.manifest_version);
        return;
    }
    b.freeze_lease_clock(expired);
    nodes.log_store_b.release_creates();
    wait_until(|| !b.is_region_catching_up(nodes.region_id)).await;
    assert!(region.is_follower());
    assert_eq!(version, nodes.manifest(b).await.manifest_version);

    b.renew_node_lease(expired + Duration::from_secs(60));
    let retried = b.handle_batch_catchup_requests(1, vec![request]).await;
    retried.unwrap().pop().unwrap().1.unwrap();
    assert_eq!(version + 1, nodes.manifest(b).await.manifest_version);
}

// ---- Evidence for the remaining late-commit windows of #10075 ----
// "Piece 1": a handover commits only with a candidate lease sent after it read the manifest.
// "Piece 2": the source makes a verified empty commit before it leads again.

/// Fires the hook of a verified empty commit of `region`, a Follower, and returns the result.
async fn evidence_confirm(region: &MitoRegionRef) -> crate::error::Result<()> {
    let hook = region.manifest_ctx.commit_catchup(|| false).await?;
    if let Some(hook) = hook {
        hook.fire().await;
    }
    Ok(())
}

/// E1. Piece 2 alone: the caller on [NODE_B] still waits, and its handover reads the manifest
/// only after [NODE_A] confirmed (a verified empty commit) and leads again. [NODE_B] commits on top
/// of the confirmed version and [NODE_A]'s rows written without the WAL are lost.
#[tokio::test]
async fn evidence_e1_confirm_alone_candidate_reads_after_confirm() {
    let nodes = TwoNodes::new("ev-e1").await;
    let b = nodes.engine_b.clone();
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    let reopen = &nodes.listener_b.park_catchup_reopen;
    reopen.arm();
    let request = nodes.upgrade_request(Some(last));
    // The caller still waits: the batch future is kept.
    let caller = tokio::spawn(async move { b.handle_batch_catchup_requests(1, vec![request]).await });
    reopen.wait_entered().await;

    let region_a = nodes.region(&nodes.engine_a);
    let before = next_manifest_version(&region_a).await;
    evidence_confirm(&region_a).await.unwrap();
    assert_eq!(before, nodes.manifest(&nodes.engine_a).await.manifest_version);
    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(false).await;
    reopen.release();
    nodes
        .assert_committed_and_rows_lost(Instant::now() + Duration::from_secs(60))
        .await;
    let replies = caller.await.unwrap().unwrap();
    assert!(replies.iter().all(|(_, r)| r.is_ok()), "{replies:?}");
}

/// E2. Piece 1's residual: a takeover (which already requires a candidate lease of a heartbeat
/// sent after it read the manifest) whose lease arrived before the rollback, with its caller still
/// waiting, commits after [NODE_A] leads again; rows written without the WAL are lost. With
/// `confirm`, [NODE_A] makes a verified empty commit before it leads again (piece 2), and the
/// takeover's commit conflicts instead.
#[rstest]
#[case::lease_only(false)]
#[case::lease_and_confirm(true)]
#[tokio::test]
async fn evidence_e2_fresh_lease_before_rollback(#[case] confirm: bool) {
    let nodes = TwoNodes::new("ev-e2").await;
    let (a, b) = (&nodes.engine_a, nodes.engine_b.clone());
    nodes.write_behind_candidate().await;
    let expired = Instant::now() + Duration::from_secs(90);
    let deadline = expired + Duration::from_secs(60);
    a.freeze_lease_clock(expired);
    a.set_region_role(nodes.region_id, RegionRole::Follower)
        .unwrap();
    nodes.listener_b.hold_from(1);
    let leases = b.inner.workers.granted_leases();
    let waiting = || leases.is_waiting(nodes.region_id);
    nodes.log_store_b.hold_creates();
    let request = nodes.upgrade_request(None);
    let caller = {
        let b = b.clone();
        tokio::spawn(async move { b.handle_batch_catchup_requests(1, vec![request]).await })
    };
    wait_until(waiting).await;
    nodes.grant_candidate_lease_to_b();
    wait_until(|| !waiting()).await;
    nodes.wait_for_held_handoff().await;

    if confirm {
        evidence_confirm(&nodes.region(a)).await.unwrap();
    }
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    nodes.write_after_rollback(false).await;
    nodes.log_store_b.release_creates();
    if !confirm {
        nodes.assert_committed_and_rows_lost(deadline).await;
        return;
    }
    let replies = caller.await.unwrap().unwrap();
    let error = replies[0].1.as_ref().unwrap_err();
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    assert!(nodes.region(&b).is_follower());
    nodes.assert_nothing_committed_by_b().await;
}

/// E3. A region of a batch completed (committed, writable) before the handler timed out on
/// another region; the migration rolls back. Without a confirm, [NODE_A] leads at the manifest it
/// held and its rows written without the WAL are lost. With `confirm`, [NODE_A]'s verified empty
/// commit conflicts, so it learns of the commit before it leads.
#[rstest]
#[case::no_confirm(false)]
#[case::confirm(true)]
#[tokio::test]
async fn evidence_e3_completed_before_timeout(#[case] confirm: bool) {
    let nodes = TwoNodes::new("ev-e3").await;
    let b = &nodes.engine_b;
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    let replies = b
        .handle_batch_catchup_requests(1, vec![nodes.upgrade_request(Some(last))])
        .await
        .unwrap();
    assert!(replies[0].1.is_ok(), "{replies:?}");
    assert!(nodes.region(b).is_writable());
    if confirm {
        let error = evidence_confirm(&nodes.region(&nodes.engine_a))
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
        return;
    }
    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(false).await;
    nodes
        .assert_committed_and_rows_lost(Instant::now() + Duration::from_secs(60))
        .await;
}

/// E4. Times one verified empty commit (conditional PUT + LIST) per region on the local fs
/// object store of [TestEnv], sequentially and with all regions at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn evidence_e4_verified_empty_commit_time() {
    const N: u32 = 200;
    const M: u32 = 1000;
    let mut env = TestEnv::with_prefix("ev-e4").await.with_node_id(1);
    let engine = env
        .create_engine_with_log_store(MitoConfig::default(), new_log_store().await)
        .await;
    let mut regions = Vec::new();
    for i in 0..N + M {
        let region_id = RegionId::new(1, i);
        create_leased_region_on(&engine, region_id).await;
        engine
            .set_region_role(region_id, RegionRole::Follower)
            .unwrap();
        regions.push(engine.get_region(region_id).unwrap());
    }
    assert!(regions[0].manifest_ctx.is_conditional_publication());
    let mut times = Vec::new();
    for region in &regions[..N as usize] {
        let start = Instant::now();
        evidence_confirm(region).await.unwrap();
        times.push(start.elapsed());
    }
    times.sort();
    let total: Duration = times.iter().sum();
    println!(
        "E4 sequential n={N} mean={:?} p50={:?} p99={:?} max={:?}",
        total / N,
        times[N as usize / 2],
        times[N as usize * 99 / 100],
        times[N as usize - 1]
    );
    let start = Instant::now();
    futures::future::join_all(regions[N as usize..].iter().map(evidence_confirm))
        .await
        .into_iter()
        .for_each(|r| r.unwrap());
    println!("E4 concurrent n={M} wall={:?}", start.elapsed());
}

/// E5. The rollback-only variant with today's instruction: at rollback the metasrv sends the
/// source an upgrade (a catchup with `set_writable`, no entry id, no source, no candidate lease
/// id) before it reverts the route. After a candidate's commit the first such catchup fails with a
/// conflict and the next one reopens from the newer manifest; the source then leads and keeps
/// every row it acknowledges, including those written without the WAL.
#[tokio::test]
async fn evidence_e5_rollback_catchup_on_source() {
    let nodes = TwoNodes::new("ev-e5").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    let replies = b
        .handle_batch_catchup_requests(1, vec![nodes.upgrade_request(Some(last))])
        .await
        .unwrap();
    assert!(replies[0].1.is_ok(), "{replies:?}");
    let source_catchup = || RegionCatchupRequest {
        set_writable: true,
        ..Default::default()
    };
    let region_before = nodes.region(a);
    let start = Instant::now();
    let first = a
        .handle_batch_catchup_requests(1, vec![(nodes.region_id, source_catchup())])
        .await
        .unwrap();
    let first_elapsed = start.elapsed();
    println!(
        "E5 first catchup on source: ok={} in {first_elapsed:?}, replaced={}",
        first[0].1.is_ok(),
        !Arc::ptr_eq(&region_before, &nodes.region(a))
    );
    assert!(first[0].1.is_ok(), "{first:?}");
    assert_eq!(
        nodes.manifest(b).await.manifest_version + 1,
        nodes.manifest(a).await.manifest_version
    );
    nodes.close(b).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    wait_until(|| !nodes.region(a).version().has_pending_tails()).await;
    assert!(nodes.region(a).is_writable());
    nodes.write_after_rollback(false).await;
    flush_region(a, nodes.region_id, None).await;
    assert_eq!(acknowledged_after_rollback(), nodes.scan(a).await);
}

/// E6. The rollback-only variant through a catchup, for a source whose lease expired with rows
/// written without the WAL in its memtable (the takeover path): the catchup reopens the region,
/// as its memtable is not empty, and the rows are dropped.
#[tokio::test]
async fn evidence_e6_rollback_catchup_on_expired_source_with_skip_wal_rows() {
    let nodes = TwoNodes::new("ev-e6").await;
    let a = &nodes.engine_a;
    let put = RegionRequest::Put(RegionPutRequest {
        skip_wal: true,
        rows: Rows {
            schema: nodes.schema.clone(),
            rows: build_rows(0, 3),
        },
        hint: None,
        partition_expr_version: None,
    });
    a.handle_request(nodes.region_id, put).await.unwrap();
    let expired = Instant::now() + Duration::from_secs(90);
    a.freeze_lease_clock(expired);
    a.set_region_role(nodes.region_id, RegionRole::Follower)
        .unwrap();
    let request = RegionCatchupRequest {
        set_writable: true,
        ..Default::default()
    };
    let replies = a
        .handle_batch_catchup_requests(1, vec![(nodes.region_id, request)])
        .await
        .unwrap();
    println!("E6 catchup on source: ok={}", replies[0].1.is_ok());
    nodes
        .heartbeat_a(RegionRole::Leader, expired + Duration::from_secs(60))
        .await;
    let rows = nodes.scan(a).await;
    println!("E6 rows after catchup and Leader lease: {}", rows.len());
    assert!(rows.is_empty(), "{rows:?}");
}
