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

//! Tests for a catchup that commits around the rollback of its migration, see
//! <https://github.com/GreptimeTeam/greptimedb/issues/10075>.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::region::RegionResponse;
use api::v1::{ColumnSchema, Rows};
use common_error::ext::{BoxedError, ErrorExt};
use common_error::status_code::StatusCode;
use common_wal::config::object_store::FIXED_DIRECTORY_GENERATION;
use common_wal::options::{ObjectStoreWalOptions, WAL_OPTIONS_KEY, WalOptions};
use log_store::ObjectStoreLogStore;
use object_store::ObjectStore;
use object_store::services::Memory;
use parquet::file::reader::{FileReader, SerializedFileReader};
use rstest::rstest;
use store_api::logstore::LogStore;
use store_api::region_engine::{
    RegionEngine, RegionRole, SetRegionRoleStateResponse, SetRegionRoleStateSuccess,
    SettableRegionRoleState,
};
use store_api::region_request::{
    PathType, RegionCatchupRequest, RegionFlushReason, RegionFlushRequest, RegionOpenRequest,
    RegionPutRequest, RegionRequest,
};
use store_api::storage::{RegionId, ScanRequest};
use tokio::task::JoinHandle;

use crate::config::MitoConfig;
use crate::engine::MitoEngine;
use crate::engine::object_store_wal_test::{
    CANDIDATE_LEASE_ID, close_region, is_replaced, next_manifest_version, open_request, scan_rows,
    stored_entry_ids, wait_until, wal_config,
};
use crate::engine::staging_test::put_range_skip_wal;
use crate::engine::tail_replay_test::TailReplayListener;
use crate::error::{Error, Result};
use crate::manifest::action::{PendingTail, RegionManifest, UptoKind};
use crate::region::{LeaderState, MitoRegionRef, RegionState};
use crate::sst::location::region_dir_from_table_dir;
use crate::test_util::{
    CreateRequestBuilder, TestEnv, build_rows, build_rows_for_key, flush_region, put_rows,
    rows_schema,
};
use crate::time_provider::StdTimeProvider;
use crate::wal::EntryId;

/// The datanode the region leads on.
const NODE_A: u64 = 0;
/// The datanode a migration moves the region to.
const NODE_B: u64 = 1;
/// How long the leases of the tests last, unless a test lets them expire.
const LEASE: Duration = Duration::from_secs(60);

/// The catchup of an upgrade instruction that runs on [NODE_B].
type Upgrade = JoinHandle<Result<RegionResponse, BoxedError>>;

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
    env: TestEnv,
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
            env = env.with_node_id(node_id);
            let engine = env
                .create_engine_with_log_store_and_time(
                    MitoConfig::default(),
                    log_store.clone(),
                    Arc::new(StdTimeProvider),
                    listener,
                )
                .await;
            engine.require_write_lease();
            engine.freeze_lease_clock(Instant::now());
            engine.renew_node_lease(Instant::now() + LEASE);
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
            env,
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
                Instant::now() + LEASE,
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

    /// Lets the leases granted so far to [NODE_A] expire. Returns the deadline of the leases of a
    /// later heartbeat.
    fn expire_leases_of_a(&self) -> Instant {
        let expired = Instant::now() + 2 * LEASE;
        self.engine_a.freeze_lease_clock(expired);
        expired + LEASE
    }

    /// As [Self::expire_leases_of_a], and makes the region a Follower, as its countdown does.
    fn demote_a_on_expiry(&self) -> Instant {
        let deadline = self.expire_leases_of_a();
        self.engine_a
            .set_region_role(self.region_id, RegionRole::Follower)
            .unwrap();
        deadline
    }

    /// Commits the empty edit of a catchup on [NODE_A], a Follower, which takes the next manifest
    /// version.
    async fn commit_empty_edit_on_a(&self) -> Result<()> {
        let region = self.region(&self.engine_a);
        if let Some(hook) = region.manifest_ctx.commit_catchup(|| false).await? {
            hook.fire().await;
        }
        Ok(())
    }

    /// Opens the region on `engine`, a Follower until a lease or a catchup.
    async fn open(&self, engine: &MitoEngine, skip_wal_replay: bool) {
        let request = RegionRequest::Open(RegionOpenRequest {
            options: cluster_wal_options(),
            skip_wal_replay,
            ..open_request(self.table_dir.clone())
        });
        engine
            .handle_request(self.region_id, request)
            .await
            .unwrap();
    }

    /// Opens the region on [NODE_B] as a migration's candidate.
    async fn open_on_b(&self) {
        self.open(&self.engine_b, true).await;
    }

    /// The catchup request of an upgrade instruction: a handover up to the `entry_id` that
    /// [NODE_A] reported or, without it, a takeover.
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

    /// Sends [NODE_B] the catchup of an upgrade instruction in a batch, as the datanode does.
    /// The caller waits for it until the returned task is aborted.
    fn spawn_upgrade(&self, entry_id: Option<EntryId>) -> Upgrade {
        let engine = self.engine_b.clone();
        let request = self.upgrade_request(entry_id);
        tokio::spawn(async move {
            let mut responses = engine
                .handle_batch_catchup_requests(1, vec![request])
                .await?;
            responses.pop().unwrap().1
        })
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

    /// Starts a handover on [NODE_B] up to the `entry_id` that [NODE_A] reported, and holds it at
    /// its hand-off, after it read the manifest and before it takes the manifest lock.
    async fn start_held_handover(&self, entry_id: EntryId) -> Upgrade {
        self.log_store_b.hold_creates();
        let handover = self.spawn_upgrade(Some(entry_id));
        self.wait_for_held_handoff().await;
        assert!(!handover.is_finished());
        handover
    }

    fn grant_candidate_lease_to_b(&self) {
        self.engine_b
            .set_region_role_with_lease(
                self.region_id,
                RegionRole::Follower,
                Instant::now(),
                Instant::now() + LEASE,
                Some(CANDIDATE_LEASE_ID),
            )
            .unwrap();
    }

    fn is_waiting_for_candidate_lease(&self) -> bool {
        let leases = self.engine_b.inner.workers.granted_leases();
        leases.is_waiting(self.region_id)
    }

    /// Starts a takeover on [NODE_B], grants the candidate lease it waits for, and holds it at
    /// its hand-off, before it takes the manifest lock.
    async fn start_held_takeover(&self) -> Upgrade {
        self.log_store_b.hold_creates();
        let takeover = self.spawn_upgrade(None);
        wait_until(|| self.is_waiting_for_candidate_lease()).await;
        self.grant_candidate_lease_to_b();
        wait_until(|| !self.is_waiting_for_candidate_lease()).await;
        self.wait_for_held_handoff().await;
        assert!(!takeover.is_finished());
        takeover
    }

    /// Lets a held `upgrade`, whose caller still waits for it, go on and returns its result.
    async fn release_upgrade(&self, upgrade: Upgrade) -> Result<RegionResponse, BoxedError> {
        assert!(!upgrade.is_finished());
        self.log_store_b.release_creates();
        upgrade.await.unwrap()
    }

    /// Writes rows `[0, 3)` and flushes them and rows `[3, 6)` that stay in the WAL of
    /// [NODE_A], downgrades [NODE_A], opens the region on [NODE_B] and starts its handover held
    /// at its hand-off, then rolls the migration back: [NODE_A] leads again and acknowledges
    /// rows `[6, 9)` and updates of key 0 (flushed) to 100 and of key 3 (only in the WAL) to 33.
    /// Returns the held handover and the entry id the downgrade reported.
    async fn roll_back_during_handover(&self) -> (Upgrade, EntryId) {
        self.roll_back_during_handover_opened(false).await
    }

    /// As [Self::roll_back_during_handover]; with `open_b_first`, [NODE_B] opens the region
    /// before the flush, as a migration opens its candidate before it flushes the leader, so it
    /// holds an older manifest than [NODE_A] when its handover starts.
    async fn roll_back_during_handover_opened(&self, open_b_first: bool) -> (Upgrade, EntryId) {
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
        assert!(!handover.is_finished());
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
        self.put_skip_wal(a, 10, 12).await;
        assert_eq!(acknowledged_after_rollback(), self.scan(a).await);
    }

    /// Asserts that [NODE_B] is writable and committed the version after [NODE_A]'s, that
    /// [NODE_A]'s next commit conflicts, and that of the rows [NODE_A] acknowledged exactly those
    /// written without the WAL are lost.
    async fn assert_committed_and_rows_lost(&self, deadline: Instant) {
        let (a, b) = (&self.engine_a, &self.engine_b);
        assert!(self.region(b).is_writable());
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

    async fn manifest(&self, engine: &MitoEngine) -> Arc<RegionManifest> {
        self.region(engine).manifest_ctx.manifest().await
    }

    /// Returns the number of rows of each stored SST of the region that the manifest of
    /// `engine` does not reference.
    async fn unreferenced_ssts(&self, engine: &MitoEngine) -> Vec<i64> {
        let store = self.env.get_object_store().unwrap();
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

    async fn put_skip_wal(&self, engine: &MitoEngine, start: usize, end: usize) {
        put_range_skip_wal(engine, self.region_id, &self.schema, (start, end)).await;
    }

    async fn close(&self, engine: &MitoEngine) {
        close_region(engine, self.region_id).await;
    }

    /// Returns the rows a scan of the region on `engine` reads, as `(tag, value, ts)` sorted by
    /// tag and ts.
    async fn scan(&self, engine: &MitoEngine) -> Vec<(String, String, String)> {
        let mut rows = scan_rows(engine, self.region_id)
            .await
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

/// The rows [NODE_A] acknowledged once [TwoNodes::write_after_rollback] returned.
fn acknowledged_after_rollback() -> Vec<(String, String, String)> {
    let mut rows = expected_rows(0, 9, &[]);
    rows.extend(expected_rows(10, 12, &[]));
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
    nodes.release_upgrade(handover).await.unwrap();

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
    nodes.release_upgrade(handover).await.unwrap();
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
    nodes.release_upgrade(handover).await.unwrap();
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

    let error = nodes.release_upgrade(handover).await.unwrap_err();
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
    let error = nodes.release_upgrade(handover).await.unwrap_err();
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
    nodes.release_upgrade(handover).await.unwrap();
    let region_b = nodes.region(b);
    assert!(region_b.is_writable());
    let handed_over = nodes.manifest(b).await.manifest_version;

    nodes.put(b, build_rows(20, 21)).await;
    nodes.close(b).await;

    // The close committed no flush: NODE_A reloads at the version of the handover.
    nodes.reload_a().await;
    assert_eq!(handed_over, nodes.manifest(a).await.manifest_version);
    nodes.lease_a().await;
    assert_eq!(
        expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]),
        nodes.scan(a).await
    );

    nodes.open(b, false).await;
    assert_eq!(1, nodes.region(b).version().memtables.num_rows());
    let scanned = nodes.scan(b).await;
    assert!(
        scanned.contains(&expected_rows(20, 21, &[])[0]),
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
    nodes.put_skip_wal(a, 10, 12).await;
    assert!(a.has_skip_wal_writes(nodes.region_id));
    let mut acknowledged = expected_rows(0, 9, &[(0, 100.0), (3, 33.0)]);
    acknowledged.extend(expected_rows(10, 12, &[]));
    acknowledged.sort();
    assert_eq!(acknowledged, nodes.scan(a).await);
    // NODE_B commits no tail replay before its close.
    nodes.listener_b.hold_from(1);
    nodes.release_upgrade(handover).await.unwrap();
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

    let deadline = nodes.expire_leases_of_a();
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
                RegionState::Leader(LeaderState::DOWNGRADING),
                nodes.region(a).state()
            );
        }
        TakeoverSource::Restarted => {
            nodes.close(a).await;
            nodes.open(a, false).await;
            assert!(nodes.region(a).is_follower());
        }
    }
    let held_by_a = nodes.manifest(a).await.manifest_version;
    let takeover = nodes.start_held_takeover().await;
    // NODE_B commits no tail replay before its close.
    nodes.listener_b.hold_from(1);
    let takeover = if commit_first {
        nodes.release_upgrade(takeover).await.unwrap();
        None
    } else {
        Some(takeover)
    };

    // The rollback restores the route, so the next heartbeat grants a Leader lease.
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    assert!(nodes.region(a).is_writable());
    assert_eq!(held_by_a, nodes.manifest(a).await.manifest_version);
    nodes.put(a, build_rows(6, 9)).await;
    nodes.put_skip_wal(a, 10, 12).await;
    if let Some(takeover) = takeover {
        nodes.release_upgrade(takeover).await.unwrap();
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
    nodes.put_skip_wal(a, 0, 3).await;
    let deadline = nodes.demote_a_on_expiry();

    nodes.heartbeat_a(RegionRole::Leader, deadline).await;

    assert!(a.has_skip_wal_writes(nodes.region_id));
    flush_region(a, nodes.region_id, None).await;
    assert_eq!(expected_rows(0, 3, &[]), nodes.scan(a).await);
}

/// A handover on [NODE_B] whose caller gives up, as the datanode does when its timeout fires,
/// commits nothing, even if it reads the manifest only after [NODE_A] committed as the leader
/// again: it reopens the region at [NODE_A]'s version and ends there.
#[tokio::test]
async fn test_abandoned_handover_commits_nothing_after_rollback() {
    let nodes = TwoNodes::new("abandoned-handover-after-rollback").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    let reopen = &nodes.listener_b.park_catchup_reopen;
    reopen.arm();
    let handover = nodes.spawn_upgrade(Some(last));
    reopen.wait_entered().await;
    handover.abort();
    assert!(handover.await.unwrap_err().is_cancelled());

    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(true).await;
    let opened = nodes.region(b);
    assert!(opened.manifest_ctx.is_catching_up());
    let committed = nodes.manifest(a).await.manifest_version;
    assert!(nodes.manifest(b).await.manifest_version < committed);
    reopen.release();

    wait_until(|| {
        !nodes.region(b).manifest_ctx.is_catching_up() && !b.is_region_catching_up(nodes.region_id)
    })
    .await;
    assert!(is_replaced(b, &opened));
    assert!(nodes.region(b).is_follower());
    assert_eq!(committed, nodes.manifest(b).await.manifest_version);
    nodes.assert_nothing_committed_by_b().await;
}

/// The caller of a batch of two handovers gives up while the first is held at its hand-off and
/// the second waits for the only permit. The first commits nothing, and the second never reaches
/// the worker.
#[tokio::test]
async fn test_abandoned_batch_never_starts_handover_waiting_for_permit() {
    let mut nodes = TwoNodes::new("abandoned-batch-handover").await;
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
    nodes.log_store_b.hold_creates();
    let b = nodes.engine_b.clone();
    let batch = tokio::spawn({
        let b = b.clone();
        async move { b.handle_batch_catchup_requests(1, requests).await }
    });
    nodes.wait_for_held_handoff().await;
    batch.abort();
    assert!(batch.await.unwrap_err().is_cancelled());
    for region_id in regions {
        nodes.region_id = region_id;
        nodes.roll_back_to_a().await;
        nodes.write_after_rollback(false).await;
    }
    // The worker answers a role change sent now after it handled every earlier request, and a
    // handover it had started would still be held.
    b.set_region_role_state_gracefully(regions[1], SettableRegionRoleState::Follower)
        .await
        .unwrap();
    assert!(b.is_region_catching_up(regions[0]));
    assert!(!b.is_region_catching_up(regions[1]));
    nodes.log_store_b.release_creates();
    wait_until(|| !b.is_region_catching_up(regions[0])).await;

    for region_id in regions {
        nodes.region_id = region_id;
        let region = nodes.region(&b);
        assert!(!region.manifest_ctx.is_catching_up());
        assert!(region.is_follower());
        nodes.assert_nothing_committed_by_b().await;
    }
}

/// A takeover that received no candidate lease before the rollback, after which the metasrv
/// grants none, waits for it until [NODE_B] closes the region, and commits nothing.
#[tokio::test]
async fn test_takeover_without_candidate_lease_waits_after_rollback() {
    let nodes = TwoNodes::new("takeover-without-candidate-lease").await;
    nodes.write_behind_candidate().await;
    let deadline = nodes.demote_a_on_expiry();
    let takeover = nodes.spawn_upgrade(None);
    wait_until(|| nodes.is_waiting_for_candidate_lease()).await;

    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    nodes.write_after_rollback(false).await;
    assert!(nodes.is_waiting_for_candidate_lease());
    nodes.close(&nodes.engine_b).await;

    let error = takeover.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code(), "{error:?}");
    nodes.assert_nothing_committed_by_b().await;
}

/// A takeover that received its candidate lease before the rollback, but reads the manifest again
/// only after [NODE_A] committed as the leader again, is refused: it commits only after the
/// version it began from.
#[tokio::test]
async fn test_takeover_refused_after_commit_of_rolled_back_leader() {
    let nodes = TwoNodes::new("takeover-after-leader-commit").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let deadline = nodes.demote_a_on_expiry();
    let reopen = &nodes.listener_b.park_catchup_reopen;
    reopen.arm();
    let takeover = nodes.spawn_upgrade(None);
    reopen.wait_entered().await;
    nodes.grant_candidate_lease_to_b();

    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    nodes.write_after_rollback(true).await;
    reopen.release();

    let error = takeover.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    assert!(nodes.region(b).is_follower());
    assert_eq!(
        nodes.manifest(a).await.manifest_version,
        nodes.manifest(b).await.manifest_version
    );
    nodes.assert_nothing_committed_by_b().await;
}

/// The lease of [NODE_B] expires during a handover. The log store refuses a hand-off then, so the
/// handover fails, and a retry succeeds under a renewed lease; a handover that is past its
/// hand-off (`handed_off`) commits without a lease.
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
    let handover = nodes.start_held_handover(last).await;
    let expired = Instant::now() + 2 * LEASE;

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
        assert!(!handover.is_finished());
        drop(manager);
        handover.await.unwrap().unwrap();
        assert!(nodes.region(b).is_writable());
        assert_eq!(version + 1, nodes.manifest(b).await.manifest_version);
        return;
    }
    b.freeze_lease_clock(expired);
    let error = nodes.release_upgrade(handover).await.unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::HandoffWal { .. })
        ),
        "{error:?}"
    );
    assert!(region.is_follower());
    assert_eq!(version, nodes.manifest(b).await.manifest_version);

    b.renew_node_lease(expired + LEASE);
    nodes.spawn_upgrade(Some(last)).await.unwrap().unwrap();
    assert_eq!(version + 1, nodes.manifest(b).await.manifest_version);
}

/// [NODE_A] commits an empty edit before it leads again. A handover that read the manifest before
/// would conflict, but this one reads it afterwards, commits on top of [NODE_A]'s version, and
/// [NODE_A]'s rows written without the WAL are lost.
#[tokio::test]
async fn test_handover_reads_manifest_after_rolled_back_leader_committed() {
    let nodes = TwoNodes::new("handover-reads-after-leader-commit").await;
    let a = &nodes.engine_a;
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    let reopen = &nodes.listener_b.park_catchup_reopen;
    reopen.arm();
    let handover = nodes.spawn_upgrade(Some(last));
    reopen.wait_entered().await;

    let version = next_manifest_version(&nodes.region(a)).await;
    nodes.commit_empty_edit_on_a().await.unwrap();
    assert_eq!(version, nodes.manifest(a).await.manifest_version);
    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(false).await;
    assert!(!handover.is_finished());
    reopen.release();
    handover.await.unwrap().unwrap();

    nodes
        .assert_committed_and_rows_lost(Instant::now() + LEASE)
        .await;
}

/// A takeover whose candidate lease arrived before the rollback commits after [NODE_A] leads
/// again, and [NODE_A]'s rows written without the WAL are lost. If [NODE_A] commits an empty edit
/// before it leads again (`source_commits`), the takeover, which read the manifest before,
/// conflicts instead and nothing is lost.
#[rstest]
#[tokio::test]
async fn test_takeover_with_candidate_lease_before_rollback(
    #[values(false, true)] source_commits: bool,
) {
    let nodes = TwoNodes::new("takeover-lease-before-rollback").await;
    nodes.write_behind_candidate().await;
    let deadline = nodes.demote_a_on_expiry();
    nodes.listener_b.hold_from(1);
    let takeover = nodes.start_held_takeover().await;

    if source_commits {
        nodes.commit_empty_edit_on_a().await.unwrap();
    }
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    nodes.write_after_rollback(false).await;
    let result = nodes.release_upgrade(takeover).await;
    if !source_commits {
        result.unwrap();
        nodes.assert_committed_and_rows_lost(deadline).await;
        return;
    }
    let error = result.unwrap_err();
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    assert!(nodes.region(&nodes.engine_b).is_follower());
    nodes.assert_nothing_committed_by_b().await;
}

/// A handover commits before the migration rolls back, as a region of a batch does whose other
/// region then exhausts the time of the upgrade. [NODE_A] leads again at the manifest it held, and
/// its rows written without the WAL are lost. If [NODE_A] commits an empty edit before it leads
/// again (`source_commits`), that commit conflicts, so it learns of the handover first.
#[rstest]
#[tokio::test]
async fn test_handover_committed_before_rollback(#[values(false, true)] source_commits: bool) {
    let nodes = TwoNodes::new("handover-before-rollback").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    nodes.spawn_upgrade(Some(last)).await.unwrap().unwrap();
    assert_eq!(
        nodes.manifest(a).await.manifest_version + 1,
        nodes.manifest(b).await.manifest_version
    );
    if source_commits {
        let error = nodes.commit_empty_edit_on_a().await.unwrap_err();
        assert!(
            matches!(error, Error::ManifestVersionConflict { .. }),
            "{error:?}"
        );
        return;
    }
    nodes.roll_back_to_a().await;
    nodes.write_after_rollback(false).await;
    nodes
        .assert_committed_and_rows_lost(Instant::now() + LEASE)
        .await;
}

/// The catchup that would make [NODE_A], the source of the migration, writable at its rollback:
/// it names no source and no entry.
fn source_catchup() -> RegionCatchupRequest {
    RegionCatchupRequest {
        set_writable: true,
        ..Default::default()
    }
}

/// A handover commits before the migration rolls back, and an ordinary catchup makes [NODE_A]
/// writable again. The catchup reopens the region at the version of the handover and commits the
/// next one, so [NODE_A] keeps every row it acknowledges afterwards, with or without the WAL.
#[tokio::test]
async fn test_catchup_on_source_after_handover_committed() {
    let nodes = TwoNodes::new("source-catchup-after-handover").await;
    let (a, b) = (&nodes.engine_a, &nodes.engine_b);
    nodes.write_behind_candidate().await;
    let last = nodes.downgrade_a().await;
    nodes.listener_b.hold_from(1);
    nodes.spawn_upgrade(Some(last)).await.unwrap().unwrap();
    let handed_over = nodes.manifest(b).await.manifest_version;

    let old = nodes.region(a);
    let catchup = RegionRequest::Catchup(source_catchup());
    a.handle_request(nodes.region_id, catchup).await.unwrap();
    assert!(is_replaced(a, &old));
    assert_eq!(handed_over + 1, nodes.manifest(a).await.manifest_version);
    nodes.close(b).await;
    nodes
        .heartbeat_a(RegionRole::Leader, Instant::now() + LEASE)
        .await;
    wait_until(|| !nodes.region(a).version().has_pending_tails()).await;
    assert!(nodes.region(a).is_writable());
    nodes.write_after_rollback(false).await;
    flush_region(a, nodes.region_id, None).await;
    assert_eq!(acknowledged_after_rollback(), nodes.scan(a).await);
}

/// An ordinary catchup on [NODE_A] drops the rows it acknowledged without the WAL before its lease
/// expired, although nobody else committed: the memtable is not empty, so the catchup reopens the
/// region without it. `test_skip_wal_rows_survive_lease_expiry` shows that a Leader lease alone
/// keeps them.
#[tokio::test]
async fn test_catchup_on_source_drops_skip_wal_rows() {
    let nodes = TwoNodes::new("source-catchup-skip-wal-rows").await;
    let a = &nodes.engine_a;
    nodes.put_skip_wal(a, 0, 3).await;
    assert_eq!(expected_rows(0, 3, &[]), nodes.scan(a).await);
    let deadline = nodes.demote_a_on_expiry();

    let old = nodes.region(a);
    let catchup = RegionRequest::Catchup(source_catchup());
    a.handle_request(nodes.region_id, catchup).await.unwrap();
    assert!(is_replaced(a, &old));
    nodes.heartbeat_a(RegionRole::Leader, deadline).await;
    let rows = nodes.scan(a).await;
    assert!(rows.is_empty(), "{rows:?}");
}
