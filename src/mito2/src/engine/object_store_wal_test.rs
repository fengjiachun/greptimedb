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

//! Tests for regions whose WAL options select the object store WAL.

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
use crate::worker::CHECK_REGION_INTERVAL;

pub(crate) fn wal_config() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        prefix: "cluster-a/wal".to_string(),
        ..Default::default()
    }
}

/// The node prefix a standalone datanode derives from the configured root,
/// which the regions persist in their WAL options.
fn node_prefix() -> String {
    wal_config().node_prefix(0, FIXED_DIRECTORY_GENERATION)
}

pub(crate) fn wal_options() -> HashMap<String, String> {
    let options = WalOptions::ObjectStore(ObjectStoreWalOptions::new(node_prefix()));
    HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&options).unwrap(),
    )])
}

fn object_store_provider(region_id: RegionId) -> Provider {
    Provider::object_store_provider(region_id, node_prefix())
}

pub(crate) fn open_request(table_dir: String) -> RegionOpenRequest {
    RegionOpenRequest {
        engine: String::new(),
        table_dir,
        options: wal_options(),
        skip_wal_replay: false,
        path_type: PathType::Bare,
        checkpoint: None,
        requirements: Default::default(),
    }
}

pub(crate) async fn new_engine(env: &mut TestEnv) -> (MitoEngine, Arc<ObjectStoreLogStore>) {
    env.create_engine_with_object_store_wal(MitoConfig::default(), &wal_config())
        .await
}

/// Creates a region with object store WAL options and returns its table dir and row schema.
pub(crate) async fn create_region(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (String, Vec<api::v1::ColumnSchema>) {
    create_region_at(engine, region_id, PathType::Bare).await
}

/// As [create_region], at a path of `path_type`.
pub(crate) async fn create_region_at(
    engine: &MitoEngine,
    region_id: RegionId,
    path_type: PathType,
) -> (String, Vec<api::v1::ColumnSchema>) {
    let mut request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    request.path_type = path_type;
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    (table_dir, schema)
}

/// Creates a region and writes rows `[start, end)` to it in one WAL entry.
async fn create_region_with_rows(
    engine: &MitoEngine,
    region_id: RegionId,
    start: usize,
    end: usize,
) -> String {
    let (table_dir, schema) = create_region(engine, region_id).await;
    put_rows(
        engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(start, end),
        },
    )
    .await;
    table_dir
}

/// Syncs the manifest of `region_id` to `version`, failing if the sync waits more than 10 s.
async fn sync_within_timeout(
    engine: &MitoEngine,
    region_id: RegionId,
    version: ManifestVersion,
) -> Result<SyncRegionFromResponse, BoxedError> {
    tokio::time::timeout(
        Duration::from_secs(10),
        engine.sync_region(region_id, RegionManifestInfo::mito(version, 0, 0).into()),
    )
    .await
    .unwrap()
}

async fn close_region(engine: &MitoEngine, region_id: RegionId) {
    engine
        .handle_request(
            region_id,
            RegionRequest::Close(RegionCloseRequest::default()),
        )
        .await
        .unwrap();
}

pub(crate) async fn count_rows(engine: &MitoEngine, region_id: RegionId) -> usize {
    let stream = engine
        .scan_to_stream(region_id, ScanRequest::default())
        .await
        .unwrap();
    RecordBatches::try_collect(stream)
        .await
        .unwrap()
        .iter()
        .map(|batch| batch.num_rows())
        .sum()
}

/// Returns the ids of the entries the store still hands out for `region_id`.
pub(crate) async fn stored_entry_ids(
    log_store: &ObjectStoreLogStore,
    region_id: RegionId,
) -> Vec<EntryId> {
    log_store
        .read(&object_store_provider(region_id), 0)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .into_iter()
        .flatten()
        .map(|entry| entry.entry_id())
        .collect()
}

#[tokio::test]
async fn test_create_and_reopen_region_with_object_store_wal() {
    let mut env = TestEnv::with_prefix("object-store-wal-reopen").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);

    let table_dir = create_region_with_rows(&engine, region_id, 0, 3).await;
    assert_eq!(provider, engine.get_region(region_id).unwrap().provider);
    let last_entry_id = log_store.latest_entry_id(&provider).unwrap();
    assert_eq!(
        vec![last_entry_id],
        stored_entry_ids(&log_store, region_id).await
    );

    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(provider, region.provider);
    assert_eq!(
        last_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_root_prefix_create_reopen_and_offline_cleanup() {
    let mut env = TestEnv::with_prefix("object-store-wal-root-prefix").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);
    let options = HashMap::from([(
        WAL_OPTIONS_KEY.to_string(),
        serde_json::to_string(&WalOptions::ObjectStore(ObjectStoreWalOptions::new(
            wal_config().prefix,
        )))
        .unwrap(),
    )]);
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &options[WAL_OPTIONS_KEY])
        .build();
    let table_dir = request.table_dir.clone();
    let schema = rows_schema(&request);
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    assert_eq!(provider, engine.get_region(region_id).unwrap().provider);
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(0, 3),
        },
    )
    .await;
    let last_entry_id = log_store.latest_entry_id(&provider).unwrap();

    reopen_region(&engine, region_id, table_dir.clone(), true, options.clone()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(provider, region.provider);
    assert_eq!(
        last_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(3, count_rows(&engine, region_id).await);
    let object_store = region.access_layer.object_store().clone();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert!(!object_store.list(&region_dir).await.unwrap().is_empty());
    drop(region);

    close_region(&engine, region_id).await;
    assert_eq!(
        vec![last_entry_id],
        stored_entry_ids(&log_store, region_id).await
    );
    engine
        .handle_request(
            region_id,
            RegionRequest::CleanUp(RegionCleanUpRequest {
                engine: String::new(),
                table_dir,
                path_type: PathType::Bare,
                options,
            }),
        )
        .await
        .unwrap();
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());
    assert!(object_store.list(&region_dir).await.unwrap().is_empty());
}

#[tokio::test]
async fn test_topic_latest_entry_id_follows_replay() {
    let mut env = TestEnv::with_prefix("object-store-wal-latest-entry-id").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let provider = object_store_provider(region_id);

    let (table_dir, schema) = create_region(&engine, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(0, region.version_control.current().version.flushed_entry_id);
    assert_eq!(0, region.topic_latest_entry_id.load(Ordering::Relaxed));

    put_rows(
        &engine,
        region_id,
        Rows {
            schema: schema.clone(),
            rows: build_rows(0, 3),
        },
    )
    .await;
    flush_region(&engine, region_id, None).await;
    let flushed_entry_id = region.version_control.current().version.flushed_entry_id;
    assert_eq!(
        flushed_entry_id,
        log_store.latest_entry_id(&provider).unwrap()
    );
    put_rows(
        &engine,
        region_id,
        Rows {
            schema,
            rows: build_rows(3, 5),
        },
    )
    .await;
    let latest_entry_id = log_store.latest_entry_id(&provider).unwrap();
    assert!(latest_entry_id > flushed_entry_id);

    // Replay refills the memtable with the unflushed entry, so the topic latest
    // entry id stays at the replay start.
    reopen_region(&engine, region_id, table_dir.clone(), true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        flushed_entry_id,
        region.version_control.current().version.flushed_entry_id
    );
    assert_eq!(
        latest_entry_id,
        region.version_control.current().last_entry_id
    );
    assert_eq!(
        flushed_entry_id,
        region.topic_latest_entry_id.load(Ordering::Relaxed)
    );
    assert_eq!(5, count_rows(&engine, region_id).await);

    // Nothing is replayed after a flush, so the topic latest entry id comes from the store.
    flush_region(&engine, region_id, None).await;
    reopen_region(&engine, region_id, table_dir, true, wal_options()).await;
    let region = engine.get_region(region_id).unwrap();
    assert_eq!(
        latest_entry_id,
        region.version_control.current().version.flushed_entry_id
    );
    assert_eq!(
        latest_entry_id,
        region.topic_latest_entry_id.load(Ordering::Relaxed)
    );
    assert_eq!(5, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_open_region_replays_only_its_own_entries() {
    let mut env = TestEnv::with_prefix("object-store-wal-isolation").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_a = RegionId::new(1, 1);
    let region_b = RegionId::new(1, 2);

    let table_dir_a = create_region_with_rows(&engine, region_a, 0, 3).await;
    let table_dir_b = create_region_with_rows(&engine, region_b, 0, 5).await;
    close_region(&engine, region_a).await;
    close_region(&engine, region_b).await;
    // The store holds the entries of both regions under the same prefix.
    assert_eq!(1, stored_entry_ids(&log_store, region_a).await.len());
    assert_eq!(1, stored_entry_ids(&log_store, region_b).await.len());

    engine
        .handle_request(region_a, RegionRequest::Open(open_request(table_dir_a)))
        .await
        .unwrap();
    assert_eq!(3, count_rows(&engine, region_a).await);
    assert!(!engine.is_region_exists(region_b));

    engine
        .handle_request(region_b, RegionRequest::Open(open_request(table_dir_b)))
        .await
        .unwrap();
    assert_eq!(5, count_rows(&engine, region_b).await);
    assert_eq!(3, count_rows(&engine, region_a).await);
}

#[tokio::test]
async fn test_batch_open_regions_with_object_store_wal() {
    let mut env = TestEnv::with_prefix("object-store-wal-batch-open").await;
    let (engine, _) = new_engine(&mut env).await;

    let mut regions = Vec::new();
    for i in 1..=3 {
        let region_id = RegionId::new(1, i);
        let num_rows = i as usize + 1;
        let table_dir = create_region_with_rows(&engine, region_id, 0, num_rows).await;
        close_region(&engine, region_id).await;
        regions.push((region_id, table_dir, num_rows));
    }

    let requests = regions
        .iter()
        .map(|(region_id, table_dir, _)| (*region_id, open_request(table_dir.clone())))
        .collect();
    let responses = engine
        .handle_batch_open_requests(4, requests)
        .await
        .unwrap();
    assert_eq!(regions.len(), responses.len());
    for (_, response) in responses {
        response.unwrap();
    }

    for (region_id, _, num_rows) in regions {
        assert_eq!(
            object_store_provider(region_id),
            engine.get_region(region_id).unwrap().provider
        );
        assert_eq!(num_rows, count_rows(&engine, region_id).await);
    }
}

#[tokio::test]
async fn test_drop_and_offline_cleanup_with_object_store_wal() {
    let mut env = TestEnv::with_prefix("object-store-wal-cleanup").await;
    let (engine, log_store) = new_engine(&mut env).await;
    let region_a = RegionId::new(1, 1);
    let region_b = RegionId::new(1, 2);

    let _ = create_region_with_rows(&engine, region_a, 0, 3).await;
    let table_dir_b = create_region_with_rows(&engine, region_b, 0, 3).await;

    engine
        .handle_request(
            region_a,
            RegionRequest::Drop(RegionDropRequest {
                fast_path: false,
                force: false,
                partial_drop: false,
            }),
        )
        .await
        .unwrap();
    // The drop obsoletes the entries of region A only.
    assert!(stored_entry_ids(&log_store, region_a).await.is_empty());
    assert_eq!(1, stored_entry_ids(&log_store, region_b).await.len());

    close_region(&engine, region_b).await;
    engine
        .handle_request(
            region_b,
            RegionRequest::CleanUp(RegionCleanUpRequest {
                engine: String::new(),
                table_dir: table_dir_b,
                path_type: PathType::Bare,
                options: wal_options(),
            }),
        )
        .await
        .unwrap();
    assert!(stored_entry_ids(&log_store, region_b).await.is_empty());
}

#[tokio::test]
async fn test_object_store_wal_options_reject_raft_engine_log_store() {
    let mut env = TestEnv::with_prefix("object-store-wal-raft-engine").await;
    let engine = env.create_engine(MitoConfig::default()).await;

    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .build();
    let err = engine
        .handle_request(RegionId::new(1, 1), RegionRequest::Create(request))
        .await
        .unwrap_err();
    assert_eq!(StatusCode::InvalidArguments, err.status_code());
}

/// Returns a config that starts a checkpoint on every commit.
fn checkpoint_every_commit_config() -> MitoConfig {
    MitoConfig {
        manifest_checkpoint_distance: 1,
        ..Default::default()
    }
}

/// Creates a region whose writes require a lease. Returns the lease deadline, which the frozen
/// clock of the lease checks has not reached.
async fn create_leased_region(
    env: &mut TestEnv,
    region_id: RegionId,
) -> (
    MitoEngine,
    Arc<ObjectStoreLogStore>,
    String,
    Vec<ColumnSchema>,
    Instant,
) {
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(checkpoint_every_commit_config(), &wal_config())
        .await;
    let (table_dir, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    (engine, log_store, table_dir, schema, deadline)
}

/// Creates a region whose writes require a lease on `engine`. Returns its table dir, row schema
/// and lease deadline, which the frozen clock of the lease checks has not reached.
pub(crate) async fn create_leased_region_on(
    engine: &MitoEngine,
    region_id: RegionId,
) -> (String, Vec<ColumnSchema>, Instant) {
    create_leased_region_at(engine, region_id, PathType::Bare).await
}

/// As [create_leased_region_on], at a path of `path_type`.
pub(crate) async fn create_leased_region_at(
    engine: &MitoEngine,
    region_id: RegionId,
    path_type: PathType,
) -> (String, Vec<ColumnSchema>, Instant) {
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let (table_dir, schema) = create_region_at(engine, region_id, path_type).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    (table_dir, schema, deadline)
}

pub(crate) async fn count_ssts(store: &ObjectStore, region_dir: &str) -> usize {
    let entries = store.list(region_dir).await.unwrap();
    entries
        .iter()
        .filter(|e| e.name().ends_with(".parquet"))
        .count()
}

/// A commit is stale because the Leader deadline of its writer passes while it is written, or,
/// with `awaiting_leader_lease`, because a catchup made its writer writable and no Leader lease
/// confirmed it; the cases cover the commits such a writer still makes: the flushes of its
/// downgrade and of its close.
#[rstest]
#[case::flush(RegionRequest::Flush(RegionFlushRequest::default()), 1, false)]
#[case::compaction(
    RegionRequest::Compact(RegionCompactRequest {
        options: compact_request::Options::StrictWindow(StrictWindow { window_seconds: 3600 }),
        ..Default::default()
    }),
    1,
    false
)]
#[case::truncate(RegionRequest::Truncate(RegionTruncateRequest::All), 0, false)]
#[case::downgrade_flush_awaiting_leader_lease(
    RegionRequest::Flush(RegionFlushRequest::default()),
    1,
    true
)]
#[case::close_flush_awaiting_leader_lease(
    RegionRequest::Close(RegionCloseRequest { flush_on_close: true }),
    1,
    true
)]
#[tokio::test]
async fn test_stale_commit_on_deleted_delta_name_conflicts(
    #[case] commit: RegionRequest,
    #[case] new_ssts: usize,
    #[case] awaiting_leader_lease: bool,
) {
    common_telemetry::init_default_ut_logging();
    // The creation is version 0, the flushes below are versions 1 and 2, and the catchup that
    // makes the region await its Leader lease commits version 3.
    let blocked_version = if awaiting_leader_lease { 4 } else { 3 };
    let (blocker, layer) = CheckpointTaskBlocker::block_delta_write(blocked_version);
    let mut env = TestEnv::with_prefix("stale-manifest-commit")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (old_leader, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    let rows = |start| Rows {
        schema: schema.clone(),
        rows: build_rows(start, start + 3),
    };
    for start in [0, 3] {
        put_rows(&old_leader, region_id, rows(start)).await;
        flush_region(&old_leader, region_id, None).await;
    }
    if awaiting_leader_lease {
        promote_to_await_leader_lease(&old_leader, region_id).await;
    }
    put_rows(&old_leader, region_id, rows(6)).await;
    // A close turns the region downgrading itself.
    if awaiting_leader_lease && !matches!(commit, RegionRequest::Close(_)) {
        old_leader
            .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
            .await
            .unwrap();
    }

    let region = old_leader.get_region(region_id).unwrap();
    let (manifest, checkpoint) = {
        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        manager.wait_for_pending_checkpoint().await;
        (
            manager.manifest(),
            manager.checkpointer().last_checkpoint_version(),
        )
    };
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let ssts = count_ssts(&store, &region_dir).await;

    let engine = old_leader.clone();
    let commit = tokio::spawn(async move { engine.handle_request(region_id, commit).await });
    blocker.wait_until_blocked().await;
    let version = region.version_control.current().version;
    let entry_ids = stored_entry_ids(&log_store, region_id).await;

    let new_holder = env
        .create_engine_with_log_store(checkpoint_every_commit_config(), log_store.clone())
        .await;
    new_holder.require_write_lease();
    let open = RegionRequest::Open(open_request(table_dir.clone()));
    new_holder.handle_request(region_id, open).await.unwrap();
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(blocked_version),
        CompressionType::Gzip,
    );
    {
        let held = new_holder.get_region(region_id).unwrap();
        let mut manager = held.manifest_ctx.manifest_manager.write().await;
        assert_eq!(blocked_version - 1, manager.last_version());
        while manager.last_version() < blocked_version || store.exists(&delta).await.unwrap() {
            manager
                .update_with_verification(nop_action(), false, true, || false)
                .await
                .unwrap();
            manager.wait_for_pending_checkpoint().await;
        }
    }

    if awaiting_leader_lease {
        assert!(region.manifest_ctx.awaits_leader_lease());
        // A lease that ends the wait during the write does not lift the check.
        old_leader
            .set_region_role_with_lease(
                region_id,
                RegionRole::StagingLeader,
                Instant::now(),
                deadline,
                None,
            )
            .unwrap();
        assert!(!region.manifest_ctx.awaits_leader_lease());
    } else {
        old_leader.freeze_lease_clock(deadline);
    }
    blocker.release();
    let error = commit.await.unwrap().unwrap_err();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    // The conflict fenced the old leader, which reloads the region from the shared WAL.
    wait_until(|| is_replaced(&old_leader, &region)).await;

    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert_eq!(blocked_version - 1, manager.last_version());
    assert!(Arc::ptr_eq(&manifest, &manager.manifest()));
    assert_eq!(checkpoint, manager.checkpointer().last_checkpoint_version());
    assert!(!manager.checkpointer().is_doing_checkpoint());
    drop(manager);
    assert!(Arc::ptr_eq(
        &version,
        &region.version_control.current().version
    ));
    assert_eq!(ssts + new_ssts, count_ssts(&store, &region_dir).await);
    assert!(store.exists(&delta).await.unwrap());
    assert_eq!(entry_ids, stored_entry_ids(&log_store, region_id).await);

    reopen_region(&new_holder, region_id, table_dir, false, wal_options()).await;
    assert_eq!(9, count_rows(&new_holder, region_id).await);
}

#[tokio::test]
async fn test_commit_crossing_deadline_applies_without_checkpoint() {
    common_telemetry::init_default_ut_logging();
    let (blocker, layer) = CheckpointTaskBlocker::block_delta_write(1);
    let mut env = TestEnv::with_prefix("commit-crossing-deadline")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    let rows = Rows {
        schema,
        rows: build_rows(0, 3),
    };
    put_rows(&engine, region_id, rows).await;

    let flush = {
        let engine = engine.clone();
        tokio::spawn(async move {
            let request = RegionRequest::Flush(RegionFlushRequest::default());
            engine.handle_request(region_id, request).await
        })
    };
    blocker.wait_until_blocked().await;
    engine.freeze_lease_clock(deadline);
    blocker.release();
    flush.await.unwrap().unwrap();

    let region = engine.get_region(region_id).unwrap();
    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert_eq!(1, manager.last_version());
    assert_eq!(1, region.version().ssts.levels()[0].files.len());
    assert_eq!(0, manager.checkpointer().last_checkpoint_version());
    assert!(!manager.checkpointer().is_doing_checkpoint());
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());
    drop(manager);

    reopen_region(&engine, region_id, table_dir, false, wal_options()).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Returns a WAL config whose batches are sealed only by
/// [`ObjectStoreLogStore::seal_open_batch`] and whose writes are acknowledged once enqueued.
fn held_wal_config() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        flush_interval: Duration::from_secs(3600),
        max_batch_bytes: ReadableSize(u64::MAX),
        ack_mode: AckMode::Enqueued,
        ..wal_config()
    }
}

#[tokio::test]
async fn test_node_lease_fences_wal_and_renews_without_region_grants() {
    let mut env = TestEnv::with_prefix("wal-node-lease").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    engine.require_write_lease();
    log_store
        .set_io_permit(engine.object_store_wal_io_permit())
        .unwrap();
    let region_id = RegionId::new(1, 1);
    let (_, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    engine.renew_node_lease(deadline);
    put_range(&engine, region_id, &schema, 0, 3).await;
    engine.freeze_lease_clock(deadline);
    let error = log_store.seal_open_batch().await.unwrap_err();
    assert_eq!(
        common_error::status_code::StatusCode::RegionNotReady,
        error.status_code()
    );
    assert_eq!(
        common_error::ext::RetryHint::RetryAfterRouteRefresh,
        error.retry_hint()
    );
    assert!(stored_entry_ids(&log_store, region_id).await.is_empty());

    // Node renewal, including an empty heartbeat grant list, unblocks WAL I/O
    // independently of this region's expired Leader grant.
    engine.renew_node_lease(deadline + Duration::from_secs(10));
    log_store.seal_open_batch().await.unwrap();
    assert_eq!(1, stored_entry_ids(&log_store, region_id).await.len());
    assert_eq!(3, count_rows(&engine, region_id).await);
    log_store.stop().await.unwrap();
    engine.stop().await.unwrap();
}

/// A region without a WAL provider hands nothing over: the object store WAL, which has no region
/// for it, is not called, and the given entry id is the bound.
#[tokio::test]
async fn test_handoff_of_a_region_without_a_wal_provider_does_nothing() {
    let log_store = new_log_store().await;
    let wal = crate::wal::Wal::new(log_store.clone());
    let bound = wal
        .handoff(RegionId::new(1, 1), &Provider::Noop, 42)
        .await
        .unwrap();
    assert_eq!(42, bound);
    log_store.stop().await.unwrap();
}

async fn new_log_store() -> Arc<ObjectStoreLogStore> {
    ObjectStoreLogStore::try_new(
        ObjectStore::new(Memory::default()).unwrap(),
        &wal_config(),
        0,
        FIXED_DIRECTORY_GENERATION,
    )
    .await
    .unwrap()
}

/// Holds the swap of a reloaded region until released.
#[derive(Default)]
struct ReloadSwapBlocker {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventListener for ReloadSwapBlocker {
    async fn on_region_reload_swap(&self, _region_id: RegionId) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

/// Holds a catchup before it reopens the region until released.
#[derive(Default)]
struct CatchupReopenBlocker {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventListener for CatchupReopenBlocker {
    async fn on_catchup_reopen_begin(&self, _region_id: RegionId) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}

pub(crate) async fn put_range(
    engine: &MitoEngine,
    region_id: RegionId,
    schema: &[ColumnSchema],
    start: usize,
    end: usize,
) {
    let rows = Rows {
        schema: schema.to_vec(),
        rows: build_rows(start, end),
    };
    put_rows(engine, region_id, rows).await;
}

/// The candidate lease id of the test catchups, all of one migration unless a test says otherwise.
pub(crate) const CANDIDATE_LEASE_ID: u64 = 7;

pub(crate) async fn wait_until(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// Returns whether the engine registers another instance of the region than `old`.
pub(crate) fn is_replaced(engine: &MitoEngine, old: &MitoRegionRef) -> bool {
    engine
        .get_region(old.region_id)
        .is_some_and(|region| !Arc::ptr_eq(&region, old))
}

pub(crate) async fn next_manifest_version(region: &MitoRegionRef) -> u64 {
    region
        .manifest_ctx
        .manifest_manager
        .read()
        .await
        .last_version()
        + 1
}

/// Enters staging with a new partition expression, which saves a staging manifest.
fn enter_staging_request() -> RegionRequest {
    let partition_expr = col("field_0")
        .gt_eq(Value::Float64(0.0.into()))
        .and(col("field_0").lt(Value::Float64(100.0.into())))
        .as_json_str()
        .unwrap();
    RegionRequest::EnterStaging(EnterStagingRequest {
        partition_directive: StagingPartitionDirective::UpdatePartitionExpr(partition_expr),
    })
}

/// Fences the region as a version conflict does, without notifying its worker.
async fn fence(region: &MitoRegionRef) {
    let mut manager = region.manifest_ctx.manifest_manager.write().await;
    region
        .manifest_ctx
        .fence_for_reload(&mut manager, region.region_id)
        .await;
}

/// Notifies the region's worker as a commit outside the worker that fenced it does.
async fn notify_fenced(engine: &MitoEngine, region_id: RegionId) {
    let notify = BackgroundNotify::RegionFenced;
    let request = WorkerRequest::Background { region_id, notify };
    engine
        .inner
        .workers
        .submit_to_worker(region_id, request)
        .await
        .unwrap();
}

/// Publishes the next manifest version as another writer, so that the next flush of the region
/// conflicts. Returns the instance the flush fenced.
async fn flush_into_conflict(
    engine: &MitoEngine,
    env: &TestEnv,
    table_dir: &str,
    region_id: RegionId,
) -> MitoRegionRef {
    let region = engine.get_region(region_id).unwrap();
    let region_dir = region_dir_from_table_dir(table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let flush = RegionRequest::Flush(RegionFlushRequest::default());
    let error = engine.handle_request(region_id, flush).await.unwrap_err();
    assert!(format!("{error:?}").contains("conflicts"), "{error:?}");
    region
}

#[rstest]
#[case::flush(RegionRequest::Flush(RegionFlushRequest::default()), 0)]
#[case::compaction(
    RegionRequest::Compact(RegionCompactRequest {
        options: compact_request::Options::StrictWindow(StrictWindow { window_seconds: 3600 }),
        ..Default::default()
    }),
    2
)]
#[tokio::test]
async fn test_commit_after_deadline_sends_nothing(
    #[case] commit: RegionRequest,
    #[case] flushes: usize,
) {
    let mut env = TestEnv::with_prefix("commit-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    for start in (0..flushes).map(|i| i * 3) {
        put_range(&engine, region_id, &schema, start, start + 3).await;
        flush_region(&engine, region_id, None).await;
    }
    put_range(&engine, region_id, &schema, 6, 9).await;
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await - 1;
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let ssts = count_ssts(&store, &region_dir).await;

    engine.freeze_lease_clock(deadline);
    let error = engine.handle_request(region_id, commit).await.unwrap_err();

    assert!(
        format!("{error:?}").contains("does not hold a valid leader lease"),
        "{error:?}"
    );
    assert_eq!(version + 1, next_manifest_version(&region).await);
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(version + 1),
        CompressionType::Gzip,
    );
    assert!(!store.exists(&delta).await.unwrap());
    assert_eq!(ssts, count_ssts(&store, &region_dir).await);
    assert!(!region.manifest_ctx.is_reload_pending());
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_staging_save_after_deadline_sends_nothing() {
    let mut env = TestEnv::with_prefix("staging-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;

    // The memtable is empty, so entering staging stages its change without a flush.
    engine.freeze_lease_clock(deadline);
    let error = engine
        .handle_request(region_id, enter_staging_request())
        .await
        .unwrap_err();

    assert!(
        format!("{error:?}").contains("does not hold a valid leader lease"),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
    let manager = region.manifest_ctx.manifest_manager.read().await;
    assert!(manager.staged_actions().is_none());
    drop(manager);
    assert!(!region.manifest_ctx.is_reload_pending());
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_end_of_staging_after_deadline_sends_nothing() {
    let mut env = TestEnv::with_prefix("end-staging-after-deadline").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let region = engine.get_region(region_id).unwrap();
    let file = region
        .manifest_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    engine
        .handle_request(region_id, enter_staging_request())
        .await
        .unwrap();
    let partition_expr = region
        .manifest_ctx
        .staging_partition_info()
        .unwrap()
        .partition_expr()
        .unwrap()
        .to_string();
    let (sender, receiver) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(
                RegionEditRequest::new(
                    region_id,
                    edit_files(vec![file.as_ref().clone()], vec![]),
                    false,
                    sender,
                )
                .for_staging(partition_expr),
            ),
        )
        .await
        .unwrap();
    receiver.await.unwrap().unwrap();
    let version = next_manifest_version(&region).await;

    engine.freeze_lease_clock(deadline);
    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    assert!(response.is_invalid_transition(), "{response:?}");
    assert_eq!(version, next_manifest_version(&region).await);
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let delta = gen_path(
        &manifest_dir(&region_dir),
        &delta_file(version),
        CompressionType::Gzip,
    );
    assert!(!store.exists(&delta).await.unwrap());
    assert!(region.is_follower());
    assert!(!region.manifest_ctx.is_reload_pending());
    // The staged edit leaves with staging.
    assert!(region.manifest_ctx.staging_manifest().await.is_none());
}

#[tokio::test]
async fn test_default_mode_commit_ignores_leader_deadline() {
    let mut env = TestEnv::with_prefix("default-mode-deadline").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema) = create_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    // The region has no Leader deadline, which counts as passed.
    flush_region(&engine, region_id, None).await;

    let region = engine.get_region(region_id).unwrap();
    assert_eq!(1, region.version().ssts.levels()[0].files.len());
}

#[tokio::test]
async fn test_lease_on_fenced_region_only_extends_deadline() {
    let mut env = TestEnv::with_prefix("lease-on-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;
    let fenced_deadline = region.manifest_ctx.leader_deadline.get();

    let later = deadline + Duration::from_secs(10);
    let promoted = engine
        .set_region_role_with_lease(region_id, RegionRole::Leader, Instant::now(), later, None)
        .unwrap();

    assert!(!promoted);
    assert!(region.manifest_ctx.leader_deadline.get() > fenced_deadline);
    assert!(region.is_follower());
}

#[rstest]
#[case::downgrading_leader(SettableRegionRoleState::DowngradingLeader)]
#[case::follower(SettableRegionRoleState::Follower)]
#[tokio::test]
async fn test_fenced_region_refuses_downgrade(#[case] state: SettableRegionRoleState) {
    let mut env = TestEnv::with_prefix("downgrade-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;
    // The refusal comes before asking whether the caller gave up.
    let result = region.set_role_state_gracefully(state, async {}, || unreachable!());
    assert_eq!(
        StatusCode::RegionBusy,
        result.await.unwrap_err().status_code()
    );

    let response = engine
        .set_region_role_state_gracefully(region_id, state)
        .await
        .unwrap();

    let SetRegionRoleStateResponse::InvalidTransition(error) = response else {
        panic!("a fenced region reported a downgrade: {response:?}");
    };
    assert!(error.retry_hint().is_retryable(), "{error:?}");
}

#[tokio::test]
async fn test_fenced_region_refuses_upgrade() {
    let mut env = TestEnv::with_prefix("upgrade-fenced-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    let region = engine.get_region(region_id).unwrap();
    fence(&region).await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    let error = engine.handle_request(region_id, catchup).await.unwrap_err();

    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_follower());
}

/// While a catchup is about to reopen the region, a commit that fences the region makes the
/// catchup refuse the reopen with a retryable error, and a Leader lease does not promote the
/// region, which the catchup promotes when it ends.
#[rstest]
#[case::fence(false)]
#[case::lease(true)]
#[tokio::test]
async fn test_fence_or_lease_during_catchup_reopen(#[case] lease: bool) {
    let mut env = TestEnv::with_prefix("fence-during-catchup").await;
    let listener = Arc::new(CatchupReopenBlocker::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    // Rows left in the memtable make the catchup reopen the region.
    put_range(&engine, region_id, &schema, 0, 3).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    // The catchup passed its entry check.
    listener.entered.notified().await;
    if lease {
        let deadline = Instant::now() + Duration::from_secs(10);
        let promoted = engine
            .set_region_role_with_lease(
                region_id,
                RegionRole::Leader,
                Instant::now(),
                deadline,
                None,
            )
            .unwrap();
        assert!(!promoted);
        assert!(region.is_follower());
    } else {
        // A commit fences the region before the reopen.
        fence(&region).await;
    }
    listener.release.notify_one();

    let result = catchup.await.unwrap();
    if lease {
        result.unwrap();
        assert!(engine.get_region(region_id).unwrap().is_writable());
    } else {
        let error = result.unwrap_err();
        assert!(error.retry_hint().is_retryable(), "{error:?}");
        assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    }
}

/// A Leader lease that arrives while a catchup waits for its hand-off to become durable does not
/// promote the region the catchup reopened; the catchup promotes it when it ends.
#[tokio::test]
async fn test_leader_lease_during_handoff_does_not_promote() {
    let mut env = TestEnv::with_prefix("lease-during-handoff")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, table_dir, schema, deadline) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let old = engine.get_region(region_id).unwrap();
    // A version another writer published makes the catchup reopen the region.
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let reported_entry_id = old.version().flushed_entry_id;
    log_store.hold_creates();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(reported_entry_id),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    // The hand-off of the reopened region waits for the object that carries its record.
    log_store.wait_for_parked_creates(1).await.unwrap();
    assert!(!catchup.is_finished());
    assert!(is_replaced(&engine, &old));
    let region = engine.get_region(region_id).unwrap();
    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(!promoted);
    assert!(region.is_follower());

    log_store.release_creates();
    catchup.await.unwrap().unwrap();
    assert!(region.is_writable());
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// A catchup that makes a region writable first commits an empty edit as the version after the
/// manifest it read, as a Follower whose Leader deadline has passed.
#[tokio::test]
async fn test_catchup_commits_the_next_version_before_it_promotes() {
    let mut env = TestEnv::with_prefix("catchup-commits-next-version").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, deadline) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    engine.freeze_lease_clock(deadline);
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let files = region.version().ssts.levels()[0].files.len();
    let last_checkpoint_version = || async {
        let mut manager = region.manifest_ctx.manifest_manager.write().await;
        manager.wait_for_pending_checkpoint().await;
        manager.checkpointer().last_checkpoint_version()
    };
    let checkpoint = last_checkpoint_version().await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();

    assert!(region.is_writable());
    assert_eq!(version, next_manifest_version(&region).await - 1);
    assert_eq!(files, region.version().ssts.levels()[0].files.len());
    // Every commit checkpoints under this configuration, except the catchup's.
    assert_eq!(checkpoint, last_checkpoint_version().await);
}

/// When another writer committed other content as the version the catchup's empty edit takes,
/// the commit fails with a retryable error and leaves the region a Follower that is not fenced,
/// so the next catchup reopens it from the newer manifest and promotes it.
#[tokio::test]
async fn test_catchup_commit_conflict_keeps_the_region_a_follower() {
    let mut env = TestEnv::with_prefix("catchup-commit-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let other = RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit {
        timestamp_ms: Some(1),
        ..Default::default()
    }));
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(&store, &region_dir, version, encode_delta(other).await).await;

    let error = region
        .manifest_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(region.is_follower());
    assert!(!region.manifest_ctx.is_reload_pending());
    assert!(
        !region
            .manifest_ctx
            .manifest_manager
            .read()
            .await
            .is_stopped()
    );

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();
    assert!(is_replaced(&engine, &region));
    let region = engine.get_region(region_id).unwrap();
    assert!(region.is_writable());
    assert_eq!(version + 2, next_manifest_version(&region).await);
}

/// A checkpoint that covers the version the catchup's empty edit took means a writer that already
/// cleaned that version name up, so the commit fails as a conflict and applies nothing.
#[tokio::test]
async fn test_catchup_commit_covered_by_a_checkpoint_conflicts() {
    let mut env = TestEnv::with_prefix("catchup-commit-checkpointed").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let checkpoint = gen_path(
        &manifest_dir(&region_dir),
        &checkpoint_file(version),
        CompressionType::Gzip,
    );
    store.write(&checkpoint, Vec::<u8>::new()).await.unwrap();

    let error = region
        .manifest_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error, Error::ManifestVersionConflict { .. }),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
    assert!(region.is_follower());
}

/// A region that a stop already marked, while the stop still waits to stop its manifest manager,
/// commits nothing for its catchup.
#[tokio::test]
async fn test_catchup_commit_of_a_stopping_region_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-commit-stopping").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    region.manifest_ctx.mark_stopped_for_test();

    let error = region
        .manifest_ctx
        .commit_catchup(|| false)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::RegionStopped { .. }), "{error:?}");
    assert_eq!(version, next_manifest_version(&region).await);
}

/// A catchup whose hand-off fails returns a retryable error before it replays or commits, and
/// leaves the region a Follower; the next catchup makes the region writable.
#[tokio::test]
async fn test_catchup_whose_handoff_fails_can_be_retried() {
    let mut env = TestEnv::with_prefix("catchup-handoff-fails")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let catchup = || {
        RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(region.version().flushed_entry_id),
            ..Default::default()
        })
    };

    log_store.fail_creates();
    let error = engine
        .handle_request(region_id, catchup())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::HandoffWal { .. })
        ),
        "{error:?}"
    );
    assert!(error.retry_hint().is_retryable(), "{error:?}");
    assert!(region.is_follower());
    assert_eq!(version, next_manifest_version(&region).await);

    log_store.allow_creates();
    engine.handle_request(region_id, catchup()).await.unwrap();
    assert!(region.is_writable());
}

/// A region promoted directly while its catchup waits for the hand-off is no longer the Follower
/// the catchup commits for, so the catchup fails without committing.
#[tokio::test]
async fn test_catchup_of_a_region_promoted_meanwhile_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-promoted-meanwhile")
        .await
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, _, _) = create_leased_region(&mut env, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    log_store.hold_creates();
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: Some(region.version().flushed_entry_id),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    log_store.wait_for_parked_creates(1).await.unwrap();
    engine
        .set_region_role(region_id, RegionRole::Leader)
        .unwrap();

    log_store.release_creates();
    let error = catchup.await.unwrap().unwrap_err();
    assert!(
        matches!(
            error.as_any().downcast_ref::<Error>(),
            Some(Error::RegionState { .. })
        ),
        "{error:?}"
    );
    assert_eq!(version, next_manifest_version(&region).await);
}

/// Without conditional publication the catchup commits nothing.
#[tokio::test]
async fn test_catchup_without_conditional_publication_commits_nothing() {
    let mut env = TestEnv::with_prefix("catchup-unconditional").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    create_region(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;

    let catchup = RegionRequest::Catchup(RegionCatchupRequest {
        set_writable: true,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        ..Default::default()
    });
    engine.handle_request(region_id, catchup).await.unwrap();

    assert!(region.is_writable());
    assert_eq!(version, next_manifest_version(&region).await);
}

/// Fails every read of a manifest file.
struct FailedManifestReader;

impl oio::StreamRead for FailedManifestReader {
    async fn open(&self, _: BytesRange) -> mock::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Err(mock::Error::new(
            mock::ErrorKind::Unexpected,
            "mock manifest read failure",
        ))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum CatchupEnd {
    Failed,
    NotSetWritable,
    ReopenFails,
}

/// A catchup that ends without promoting the region, because it failed, its reopen failed or it
/// does not make the region writable, lets the next Leader lease promote it.
#[rstest]
#[case::failed(CatchupEnd::Failed)]
#[case::not_set_writable(CatchupEnd::NotSetWritable)]
#[case::reopen_fails(CatchupEnd::ReopenFails)]
#[tokio::test]
async fn test_leader_lease_after_catchup_without_promotion_promotes(#[case] end: CatchupEnd) {
    let fail_manifest_reads = Arc::new(AtomicBool::new(false));
    let armed = fail_manifest_reads.clone();
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new(move |path, _args, inner| {
            if armed.load(Ordering::Relaxed) && path.contains("/manifest/") {
                Box::new(oio::StreamReader::new(FailedManifestReader))
            } else {
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("lease-after-catchup")
        .await
        .with_mock_layer(layer)
        .with_node_id(1);
    let region_id = RegionId::new(1, 1);
    let (engine, log_store, _, schema, deadline) = create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    // Only `ReopenFails` leaves rows in the memtable, which makes the catchup reopen the region.
    if end != CatchupEnd::ReopenFails {
        flush_region(&engine, region_id, None).await;
    }
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    let flushed_entry_id = region.version().flushed_entry_id;
    let request = RegionCatchupRequest {
        set_writable: end != CatchupEnd::NotSetWritable,
        candidate_lease_id: Some(CANDIDATE_LEASE_ID),
        entry_id: match end {
            // The catchup cannot hand over the entry its unknown source reported.
            CatchupEnd::Failed => Some(flushed_entry_id + 1),
            // A catchup that does not make the region writable hands nothing over.
            CatchupEnd::NotSetWritable => Some(flushed_entry_id),
            CatchupEnd::ReopenFails => None,
        },
        ..Default::default()
    };
    fail_manifest_reads.store(end == CatchupEnd::ReopenFails, Ordering::Relaxed);
    // The failed catchup fails before the hand-off, which would fail with a storage error.
    if end == CatchupEnd::Failed {
        log_store.fail_creates();
    }
    let caught_up = engine
        .handle_request(region_id, RegionRequest::Catchup(request))
        .await;
    fail_manifest_reads.store(false, Ordering::Relaxed);
    log_store.allow_creates();
    match end {
        CatchupEnd::Failed => {
            let error = caught_up.unwrap_err();
            assert!(
                matches!(
                    error.as_any().downcast_ref::<crate::error::Error>(),
                    Some(crate::error::Error::InvalidRequest { .. })
                ),
                "{error:?}"
            );
        }
        CatchupEnd::ReopenFails => {
            let error = caught_up.unwrap_err();
            assert!(
                format!("{error:?}").contains("mock manifest read failure"),
                "{error:?}"
            );
        }
        CatchupEnd::NotSetWritable => {
            caught_up.unwrap();
        }
    }
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_follower());
    assert_eq!(version, next_manifest_version(&region).await);

    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(promoted);
    assert!(region.is_writable());
}

#[tokio::test]
async fn test_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("conflict-reloads-region").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    put_range(&engine, region_id, &schema, 3, 6).await;

    let old = flush_into_conflict(&engine, &env, &table_dir, region_id).await;

    assert!(old.manifest_ctx.manifest_manager.read().await.is_stopped());
    assert!(old.manifest_ctx.is_reload_pending());
    assert!(old.is_follower());
    wait_until(|| is_replaced(&engine, &old)).await;
    let region = engine.get_region(region_id).unwrap();
    assert!(region.is_follower());
    assert!(!region.manifest_ctx.is_reload_pending());
    assert_eq!(
        old.version_control.current().last_sequence,
        region.version_control.current().last_sequence
    );
    assert_eq!(6, count_rows(&engine, region_id).await);
    assert!(!engine.is_region_catching_up(region_id));
}

/// The persisting of backfilled metadata that the end of a wait for the Leader lease spawns
/// outside the worker asks the worker to reload the region it fenced on a newer manifest.
#[tokio::test]
async fn test_conflicting_backfill_asks_for_reload() {
    let region_id = RegionId::new(1, 1);
    let expr = r#"{"Expr":{"lhs":{"Column":"a"},"op":"GtEq","rhs":{"Value":{"UInt32":10}}}}"#;
    let mut env = TestEnv::with_prefix("backfill-conflict-reload")
        .await
        .with_partition_expr_fetcher(new_dummy_fetcher(region_id, expr.to_string()));
    let (engine, _log_store) = new_engine(&mut env).await;
    engine.require_write_lease();
    engine.freeze_lease_clock(Instant::now());
    let request = CreateRequestBuilder::new()
        .insert_option(WAL_OPTIONS_KEY, &wal_options()[WAL_OPTIONS_KEY])
        .partition_expr_json(None)
        .build();
    let table_dir = request.table_dir.clone();
    engine
        .handle_request(region_id, RegionRequest::Create(request))
        .await
        .unwrap();
    close_region(&engine, region_id).await;
    let open = RegionRequest::Open(open_request(table_dir.clone()));
    engine.handle_request(region_id, open).await.unwrap();
    let now = Instant::now();
    engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            now,
            now + Duration::from_secs(10),
            None,
        )
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&region).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);

    crate::worker::persist_backfilled_metadata_and_notify_if_fenced(&sender, &region).await;

    assert!(region.manifest_ctx.is_reload_pending());
    let request = receiver.try_recv().unwrap().request;
    assert!(matches!(
        request,
        WorkerRequest::Background {
            region_id: notified,
            notify: BackgroundNotify::RegionFenced,
        } if notified == region_id
    ));
}

/// A manifest sync and a follower's skip-WAL change are refused while the reload runs, which
/// reopens the region with the options it read when it began, and the reloaded instance accepts
/// the change.
#[tokio::test]
async fn test_reload_waits_for_held_upload() {
    let mut env = TestEnv::with_prefix("reload-waits-for-upload").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    let waits = log_store.wait_for_durability_waits(1);
    tokio::time::timeout(Duration::from_secs(10), waits)
        .await
        .unwrap()
        .unwrap();
    assert!(!is_replaced(&engine, &old));
    let version = old.manifest_ctx.manifest_version().await;
    let sync_error = sync_within_timeout(&engine, region_id, version)
        .await
        .unwrap_err();
    assert_eq!(
        StatusCode::RegionBusy,
        sync_error.status_code(),
        "{sync_error:?}"
    );
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, set_skip_wal_request(true)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(StatusCode::RegionBusy, error.status_code(), "{error:?}");
    log_store.seal_open_batch().await.unwrap();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
    engine
        .handle_request(region_id, set_skip_wal_request(true))
        .await
        .unwrap();
    assert!(
        engine
            .get_region(region_id)
            .unwrap()
            .version()
            .options
            .skip_wal
    );
}

#[tokio::test]
async fn test_reload_waits_for_running_checkpoint() {
    let (blocker, layer) = CheckpointTaskBlocker::block_last_checkpoint_write();
    let mut env = TestEnv::with_prefix("reload-waits-for-running-checkpoint")
        .await
        .with_mock_layer(layer);
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, _, schema, _) = create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    // The flush starts a checkpoint, which blocks after it has created `_last_checkpoint`
    // and before it has written the pointer.
    flush_region(&engine, region_id, None).await;
    blocker.wait_until_blocked().await;
    let old = engine.get_region(region_id).unwrap();
    let wait_started = old
        .manifest_ctx
        .manifest_manager
        .read()
        .await
        .checkpointer()
        .pending_checkpoint_wait_started();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    tokio::time::timeout(Duration::from_secs(10), wait_started.notified())
        .await
        .expect("the reload does not wait for the checkpoint");
    // The worker takes the manifest lock of the fenced instance, for example to close it,
    // while the reload waits.
    let manager = tokio::time::timeout(
        Duration::from_secs(10),
        old.manifest_ctx.manifest_manager.write(),
    )
    .await
    .expect("the reload holds the manifest lock while it waits");
    drop(manager);
    assert!(!is_replaced(&engine, &old));
    blocker.release();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_reload_waits_for_running_flush() {
    let mut env = TestEnv::with_prefix("reload-waits-for-flush").await;
    let listener = Arc::new(FlushCancellationListener::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let flush = tokio::spawn({
        let engine = engine.clone();
        let request = RegionRequest::Flush(RegionFlushRequest::default());
        async move { engine.handle_request(region_id, request).await }
    });
    listener.wait_flush_started().await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;

    notify_fenced(&engine, region_id).await;
    // The worker handles a background notification before the requests it receives with it.
    let catchup = RegionRequest::Catchup(RegionCatchupRequest::default());
    engine.handle_request(region_id, catchup).await.unwrap_err();
    assert!(!engine.is_region_catching_up(region_id));
    assert!(!is_replaced(&engine, &old));

    listener.resume_flush();
    flush.await.unwrap().unwrap_err();
    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

/// Holds the next manifest hook call after it is armed until released.
#[derive(Debug, Default)]
struct BlockingManifestHook {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
    /// The version and actions of the call it held last.
    held: Mutex<Option<(ManifestVersion, RegionMetaActionList)>>,
}

#[async_trait]
impl RegionHook for BlockingManifestHook {
    async fn on_manifest_updated(
        &self,
        _region_id: RegionId,
        action_list: &RegionMetaActionList,
        manifest_version: ManifestVersion,
    ) {
        if self.armed.swap(false, Ordering::Relaxed) {
            *self.held.lock().unwrap() = Some((manifest_version, action_list.clone()));
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

/// A catchup's edit fires the manifest hook after the manifest lock is released and before the
/// region is promoted: the empty edit of a replay, or a handover's floor in the closed case,
/// where a close while the hook runs leaves the region unpromoted. While the hook runs, the
/// catchup refuses a manifest sync and a follower's option change, and a follower opened after
/// the close accepts both.
#[rstest]
#[case::promoted(false)]
#[case::closed(true)]
#[tokio::test]
async fn test_catchup_commit_fires_the_hook_after_unlocking(#[case] close: bool) {
    let mut env = TestEnv::with_prefix("catchup-commit-hook")
        .await
        .with_node_id(1);
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, _, _) = create_leased_region_on(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        // The closed case hands the region over, with a reported entry.
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: close.then_some(0),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    tokio::time::timeout(Duration::from_secs(10), hook.entered.notified())
        .await
        .unwrap();
    let (held_version, actions) = hook.held.lock().unwrap().take().unwrap();
    assert_eq!(version, held_version);
    if close {
        // The handover's edit records only this node's handoff floor.
        assert!(
            matches!(actions.actions.as_slice(), [RegionMetaAction::Edit(edit)]
                if edit.wal_recovery.handoff_floor.as_ref().is_some_and(|floor| floor.node_id == 1)
                    && edit.wal_recovery.pending_tails.is_none()
                    && edit.committed_sequence.is_none()),
            "{actions:?}"
        );
    } else {
        assert_eq!(
            RegionMetaActionList::with_action(RegionMetaAction::Edit(RegionEdit::default())),
            actions
        );
    }
    // The hook runs without the manifest lock, before the promotion.
    let manager = tokio::time::timeout(
        Duration::from_secs(10),
        region.manifest_ctx.manifest_manager.read(),
    )
    .await
    .unwrap();
    assert_eq!(version, manager.manifest().manifest_version);
    drop(manager);
    assert!(region.is_follower());
    let sync_error = sync_within_timeout(&engine, region_id, version)
        .await
        .unwrap_err();
    let alter_error = tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, set_skip_wal_request(true)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        StatusCode::RegionBusy,
        sync_error.status_code(),
        "{sync_error:?}"
    );
    assert_eq!(
        StatusCode::RegionBusy,
        alter_error.status_code(),
        "{alter_error:?}"
    );
    if close {
        close_region(&engine, region_id).await;
        // A follower opened after the close is not refused for the closed instance's catchup,
        // which is still registered.
        engine
            .handle_request(region_id, RegionRequest::Open(open_request(table_dir)))
            .await
            .unwrap();
        let worker = engine.inner.workers.worker(region_id);
        assert!(worker.catchup_regions().is_region_exists(region_id));
        let reopened = engine.get_region(region_id).unwrap();
        let current = reopened.manifest_ctx.manifest_version().await;
        sync_within_timeout(&engine, region_id, current)
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(region_id, set_skip_wal_request(true)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reopened.version().options.skip_wal);
    }

    hook.release.notify_one();
    let caught_up = catchup.await.unwrap();
    if close {
        let error = caught_up.unwrap_err();
        assert_eq!(StatusCode::RegionNotFound, error.status_code());
        assert!(region.is_follower());
    } else {
        caught_up.unwrap();
        assert!(region.is_writable());
    }
}

/// A catchup whose caller gives up after the catchup committed, here while the commit's hook runs,
/// still applies its edit and makes the region writable: the receiver is observed only before the
/// commit.
#[rstest]
#[case::replayed(false)]
#[case::handed_over(true)]
#[tokio::test]
async fn test_catchup_abandoned_after_its_commit_still_promotes(#[case] handover: bool) {
    let mut env = TestEnv::with_prefix("catchup-abandoned-after-commit")
        .await
        .with_node_id(1);
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    create_leased_region_on(&engine, region_id).await;
    engine
        .set_region_role(region_id, RegionRole::Follower)
        .unwrap();
    let region = engine.get_region(region_id).unwrap();
    let version = next_manifest_version(&region).await;
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            entry_id: handover.then_some(0),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };
    tokio::time::timeout(Duration::from_secs(10), hook.entered.notified())
        .await
        .unwrap();
    let (held_version, _) = hook.held.lock().unwrap().take().unwrap();
    assert_eq!(version, held_version);

    // The caller gives up, which drops the catchup's reply receiver.
    catchup.abort();
    assert!(catchup.await.unwrap_err().is_cancelled());
    hook.release.notify_one();

    wait_until(|| {
        !region.manifest_ctx.is_catching_up() && !engine.is_region_catching_up(region_id)
    })
    .await;
    assert!(Arc::ptr_eq(&region, &engine.get_region(region_id).unwrap()));
    assert!(region.is_writable());
    assert_eq!(version + 1, next_manifest_version(&region).await);
}

/// A catchup again fires the hook of its commit once it holds no manifest lock, so a hook that
/// reads the manifest is not queued behind a writer that waits for the old instance's lock, and
/// no Leader lease promotes the replacement while the hook runs.
#[tokio::test]
async fn test_catchup_again_fires_the_hook_without_manifest_locks() {
    let mut env = TestEnv::with_prefix("catchup-again-commit-hook").await;
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig::default(),
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, _, deadline) = create_leased_region_on(&engine, region_id).await;
    promote_to_await_leader_lease(&engine, region_id).await;
    let old = engine.get_region(region_id).unwrap();
    hook.armed.store(true, Ordering::Relaxed);
    let catchup = {
        let engine = engine.clone();
        let request = RegionRequest::Catchup(RegionCatchupRequest {
            set_writable: true,
            candidate_lease_id: Some(CANDIDATE_LEASE_ID),
            ..Default::default()
        });
        tokio::spawn(async move { engine.handle_request(region_id, request).await })
    };

    let wait = Duration::from_secs(10);
    tokio::time::timeout(wait, hook.entered.notified())
        .await
        .unwrap();
    // While the hook runs, a writer of the old instance and a reader of the registered one get
    // their locks.
    drop(
        tokio::time::timeout(wait, old.manifest_ctx.manifest_manager.write())
            .await
            .unwrap(),
    );
    let registered = engine.get_region(region_id).unwrap();
    drop(
        tokio::time::timeout(wait, registered.manifest_ctx.manifest_manager.read())
            .await
            .unwrap(),
    );
    // Nor does a Leader lease promote the registered replacement before its catchup ends.
    let promoted = engine
        .set_region_role_with_lease(
            region_id,
            RegionRole::Leader,
            Instant::now(),
            deadline,
            None,
        )
        .unwrap();
    assert!(!promoted);
    assert!(registered.is_follower());
    hook.release.notify_one();
    catchup.await.unwrap().unwrap();
    assert!(!Arc::ptr_eq(&old, &registered));
    assert!(registered.is_writable());
}

fn edit_files(files_to_add: Vec<FileMeta>, files_to_remove: Vec<FileMeta>) -> RegionEdit {
    RegionEdit {
        files_to_add,
        files_to_remove,
        ..Default::default()
    }
}

#[tokio::test]
async fn test_edit_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("edit-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    put_range(&engine, region_id, &schema, 3, 6).await;
    let old = engine.get_region(region_id).unwrap();
    let flushed = old
        .manifest_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let added = FileMeta {
        file_id: FileId::random(),
        ..flushed.as_ref().clone()
    };
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;

    let edit = edit_files(vec![added], vec![]);
    engine.edit_region(region_id, edit).await.unwrap_err();

    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(6, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_reload_ignores_edit_of_replaced_instance() {
    let mut env = TestEnv::with_prefix("reload-stale-edit").await;
    let hook = Arc::new(BlockingManifestHook::default());
    let plugins = Plugins::new();
    plugins.insert::<RegionHookRef>(hook.clone());
    let engine = env
        .create_engine_with_log_store_and_plugins(
            MitoConfig {
                num_workers: 1,
                ..Default::default()
            },
            new_log_store().await,
            plugins,
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let old = engine.get_region(region_id).unwrap();
    let flushed = old
        .manifest_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    let file = |file_id| FileMeta {
        file_id,
        ..flushed.as_ref().clone()
    };
    let added = file(FileId::random());

    let barrier_region_id = RegionId::new(1, 2);
    create_leased_region_on(&engine, barrier_region_id).await;
    hook.armed.store(true, Ordering::Relaxed);
    let committed = {
        let engine = engine.clone();
        let edit = edit_files(vec![added.clone()], vec![]);
        tokio::spawn(async move { engine.edit_region(region_id, edit).await })
    };
    hook.entered.notified().await;
    let (sender, queued) = oneshot::channel();
    let edit = edit_files(vec![file(FileId::random())], vec![]);
    let request = WorkerRequest::EditRegion(RegionEditRequest::new(region_id, edit, true, sender));
    engine
        .inner
        .workers
        .submit_to_worker(region_id, request)
        .await
        .unwrap();
    // An empty flush on the same worker acknowledges receipt without waiting for this edit.
    flush_region(&engine, barrier_region_id, None).await;
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let removal = RegionMetaActionList::with_action(RegionMetaAction::Edit(edit_files(
        vec![],
        vec![added.clone()],
    )));
    let store = env.get_object_store().unwrap();
    publish_delta(&store, &region_dir, version, encode_delta(removal).await).await;
    fence(&old).await;
    notify_fenced(&engine, region_id).await;
    wait_until(|| is_replaced(&engine, &old)).await;
    // The swap rejects it as a close does, not as an edit sent to a Follower.
    let error = queued.await.unwrap().unwrap_err();
    assert_eq!(StatusCode::RegionNotFound, error.status_code());

    hook.release.notify_one();
    committed.await.unwrap().unwrap_err();
    let region = engine.get_region(region_id).unwrap();
    let ssts = region.version().ssts.clone();
    assert!(
        !ssts
            .levels()
            .iter()
            .any(|level| level.files.contains_key(&added.file_id))
    );
}

#[tokio::test]
async fn test_reload_ignores_leases_sent_before_swap() {
    let mut env = TestEnv::with_prefix("reload-lease-fence").await;
    let listener = Arc::new(ReloadSwapBlocker::default());
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            Arc::new(StdTimeProvider),
            Some(listener.clone()),
        )
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, deadline) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    fence(&old).await;
    notify_fenced(&engine, region_id).await;

    // The reloaded instance exists and waits for the swap.
    listener.entered.notified().await;
    let sent_before_swap = Instant::now();
    listener.release.notify_one();
    wait_until(|| is_replaced(&engine, &old)).await;

    let lease = |sent_at| {
        engine.set_region_role_with_lease(region_id, RegionRole::Leader, sent_at, deadline, None)
    };
    assert!(!lease(sent_before_swap).unwrap());
    assert!(engine.get_region(region_id).unwrap().is_follower());
    assert!(lease(Instant::now()).unwrap());
    assert!(engine.get_region(region_id).unwrap().is_writable());
}

#[rstest]
#[case::close(false)]
#[case::reopen(true)]
#[tokio::test]
async fn test_region_change_during_reload_drops_reloaded_instance(#[case] reopen: bool) {
    let mut env = TestEnv::with_prefix("region-change-during-reload").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    fence(&engine.get_region(region_id).unwrap()).await;
    notify_fenced(&engine, region_id).await;
    wait_until(|| engine.is_region_catching_up(region_id)).await;

    close_region(&engine, region_id).await;
    let reopened = if reopen {
        let open = RegionRequest::Open(open_request(table_dir));
        engine.handle_request(region_id, open).await.unwrap();
        engine.get_region(region_id)
    } else {
        None
    };
    log_store.seal_open_batch().await.unwrap();
    wait_until(|| !engine.is_region_catching_up(region_id)).await;

    let registered = engine.get_region(region_id);
    match (reopened, registered) {
        (None, None) => {}
        (Some(reopened), Some(registered)) => assert!(Arc::ptr_eq(&reopened, &registered)),
        (reopened, registered) => panic!("reopened {reopened:?}, registered {registered:?}"),
    }
}

#[tokio::test]
async fn test_failed_reload_waits_for_backstop() {
    let region_id = RegionId::new(1, 1);
    // The region is created at version 0, so the conflicting flush commits version 1.
    let delta_name = format!("{}.gz", delta_file(1));
    let delta_reads = Arc::new(AtomicUsize::new(0));
    let layer = MockLayerBuilder::default()
        .reader_factory(Arc::new({
            let delta_reads = delta_reads.clone();
            move |path, _args, inner| {
                if path.ends_with(&delta_name) {
                    delta_reads.fetch_add(1, Ordering::Relaxed);
                }
                inner
            }
        }))
        .build()
        .unwrap();
    let mut env = TestEnv::with_prefix("failed-reload")
        .await
        .with_mock_layer(layer);
    let time_provider = Arc::new(MockTimeProvider::new(current_time_millis()));
    let engine = env
        .create_engine_with_log_store_and_time(
            MitoConfig::default(),
            new_log_store().await,
            time_provider.clone(),
            None,
        )
        .await;
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let old = engine.get_region(region_id).unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    publish_delta(&store, &region_dir, 1, b"not a delta".to_vec()).await;
    let flush = RegionRequest::Flush(RegionFlushRequest::default());
    engine.handle_request(region_id, flush).await.unwrap_err();

    // The commit read the delta back, and the reload failed to decode it.
    wait_until(|| {
        delta_reads.load(Ordering::Relaxed) >= 2 && !engine.is_region_catching_up(region_id)
    })
    .await;
    let reads = delta_reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(reads, delta_reads.load(Ordering::Relaxed));
    assert!(!is_replaced(&engine, &old));
    assert!(old.manifest_ctx.is_reload_pending());

    publish_delta(&store, &region_dir, 1, encode_delta(nop_action()).await).await;
    let interval = CHECK_REGION_INTERVAL.as_millis() as i64;
    time_provider.set_elapsed(interval);
    wait_until(|| is_replaced(&engine, &old)).await;
    assert_eq!(3, count_rows(&engine, region_id).await);
}

#[tokio::test]
async fn test_end_of_staging_conflict_reloads_region() {
    let mut env = TestEnv::with_prefix("staging-conflict").await;
    let region_id = RegionId::new(1, 1);
    let (engine, _log_store, table_dir, schema, _) =
        create_leased_region(&mut env, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    flush_region(&engine, region_id, None).await;
    let old = engine.get_region(region_id).unwrap();
    let file = old
        .manifest_ctx
        .manifest()
        .await
        .files
        .values()
        .next()
        .unwrap()
        .clone();
    engine
        .handle_request(region_id, enter_staging_request())
        .await
        .unwrap();
    let partition_expr = old
        .manifest_ctx
        .staging_partition_info()
        .unwrap()
        .partition_expr()
        .unwrap()
        .to_string();
    let (sender, receiver) = oneshot::channel();
    engine
        .inner
        .workers
        .submit_to_worker(
            region_id,
            WorkerRequest::EditRegion(
                RegionEditRequest::new(
                    region_id,
                    edit_files(vec![file.as_ref().clone()], vec![]),
                    false,
                    sender,
                )
                .for_staging(partition_expr),
            ),
        )
        .await
        .unwrap();
    receiver.await.unwrap().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    let version = next_manifest_version(&old).await;
    let store = env.get_object_store().unwrap();
    publish_delta(
        &store,
        &region_dir,
        version,
        encode_delta(nop_action()).await,
    )
    .await;

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Leader)
        .await
        .unwrap();

    assert!(response.is_invalid_transition(), "{response:?}");
    wait_until(|| is_replaced(&engine, &old)).await;
}

/// A downgrade's flush of a region whose manifest is published conditionally writes the memtable
/// only if it holds rows that are not in the WAL, also once its options skip the WAL, and the
/// region reports its last entry once the WAL holds it.
#[rstest]
#[case::logged(false, false)]
#[case::skip_wal(true, false)]
#[case::logged_then_skip_wal_option(false, true)]
#[tokio::test]
async fn test_downgrade_flushes_only_with_skip_wal_rows(
    #[case] skip_wal: bool,
    #[case] skip_wal_option: bool,
) {
    let mut env = TestEnv::with_prefix("downgrade-flushes-skip-wal-rows").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema, _) = create_leased_region_on(&engine, region_id).await;
    let put = RegionPutRequest {
        skip_wal,
        rows: Rows {
            schema,
            rows: build_rows(0, 3),
        },
        hint: None,
        partition_expr_version: None,
    };
    engine
        .handle_request(region_id, RegionRequest::Put(put))
        .await
        .unwrap();
    if skip_wal_option {
        engine
            .handle_request(region_id, set_skip_wal_request(true))
            .await
            .unwrap();
    }
    assert_eq!(skip_wal, engine.has_skip_wal_writes(region_id));

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    // A flush of the logged rows would wait for the held upload.
    tokio::time::timeout(
        Duration::from_secs(10),
        engine.handle_request(region_id, RegionRequest::Flush(flush)),
    )
    .await
    .unwrap()
    .unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert_eq!(usize::from(skip_wal), count_ssts(&store, &region_dir).await);
    assert!(!engine.has_skip_wal_writes(region_id));

    let region = engine.get_region(region_id).unwrap();
    let last_entry_id = region.version_control.current().last_entry_id;
    let to_follower = || {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        })
    };
    let wait_for_durability_waits = |count| {
        tokio::time::timeout(
            Duration::from_secs(10),
            log_store.wait_for_durability_waits(count),
        )
    };
    let mut followers = vec![to_follower()];
    if !skip_wal {
        wait_for_durability_waits(1).await.unwrap().unwrap();
        // The wait holds no worker, which still answers the region's requests.
        tokio::time::timeout(
            Duration::from_secs(10),
            engine.handle_request(region_id, RegionRequest::Flush(Default::default())),
        )
        .await
        .unwrap()
        .unwrap_err();
        // A region that is already a Follower waits as well.
        followers.push(to_follower());
        wait_for_durability_waits(2).await.unwrap().unwrap();
        assert!(followers.iter().all(|follower| !follower.is_finished()));
        log_store.seal_open_batch().await.unwrap();
        assert_eq!(
            vec![last_entry_id],
            stored_entry_ids(&log_store, region_id).await
        );
    }
    for follower in followers {
        let response = follower.await.unwrap().unwrap();
        let SetRegionRoleStateResponse::Success(success) = response else {
            panic!("{response:?}");
        };
        assert_eq!(Some(last_entry_id), success.last_entry_id());
    }
}

/// A change to Follower whose last entry cannot become durable fails, and the region stays a
/// Follower.
#[tokio::test]
async fn test_follower_change_fails_if_its_last_entry_cannot_become_durable() {
    let mut env = TestEnv::with_prefix("follower-change-wal-crash").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    let follower = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        }
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        log_store.wait_for_durability_waits(1),
    )
    .await
    .unwrap()
    .unwrap();
    log_store.crash().await;

    let response = follower.await.unwrap().unwrap();
    assert!(response.is_invalid_transition(), "{response:?}");
    assert_eq!(Some(RegionRole::Follower), engine.role(region_id));
}

/// A downgrade's flush of a memtable that holds logged and skip-WAL rows persists both.
#[tokio::test]
async fn test_downgrade_flush_persists_logged_and_skip_wal_rows() {
    let mut env = TestEnv::with_prefix("downgrade-flush-mixed-rows").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    for (skip_wal, start) in [(false, 0), (true, 3)] {
        let put = RegionPutRequest {
            skip_wal,
            rows: Rows {
                schema: schema.clone(),
                rows: build_rows(start, start + 3),
            },
            hint: None,
            partition_expr_version: None,
        };
        engine
            .handle_request(region_id, RegionRequest::Put(put))
            .await
            .unwrap();
    }

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Flush(flush))
        .await
        .unwrap();
    let version = engine.get_region(region_id).unwrap().version();
    assert!(version.memtables.is_empty());
    let rows: u64 = version.ssts.levels()[0]
        .files()
        .map(|file| file.meta_ref().num_rows)
        .sum();
    assert_eq!(6, rows);
}

/// A region on the object store WAL whose writes need no lease publishes its manifest
/// unconditionally, so its downgrade still flushes the rows it logged.
#[tokio::test]
async fn test_downgrade_without_write_leases_flushes_logged_rows() {
    let mut env = TestEnv::with_prefix("downgrade-unleased-flush").await;
    let (engine, _log_store) = new_engine(&mut env).await;
    let region_id = RegionId::new(1, 1);
    let (table_dir, schema) = create_region(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;

    let response = engine
        .set_region_role_state_gracefully(region_id, SettableRegionRoleState::DowngradingLeader)
        .await
        .unwrap();
    assert!(
        matches!(response, SetRegionRoleStateResponse::Success(_)),
        "{response:?}"
    );
    let flush = RegionFlushRequest {
        reason: Some(RegionFlushReason::Downgrading),
        ..Default::default()
    };
    engine
        .handle_request(region_id, RegionRequest::Flush(flush))
        .await
        .unwrap();
    let store = env.get_object_store().unwrap();
    let region_dir = region_dir_from_table_dir(&table_dir, region_id, PathType::Bare);
    assert_eq!(1, count_ssts(&store, &region_dir).await);
}

/// A change to Follower waits for its last entry to become durable without holding the region,
/// and stops waiting once nobody waits for its reply; the change, made under the manifest lock
/// while its caller still waited, stays complete.
#[tokio::test]
async fn test_abandoned_follower_change_stops_waiting() {
    let mut env = TestEnv::with_prefix("abandoned-follower-change").await;
    let (engine, log_store) = env
        .create_engine_with_object_store_wal(MitoConfig::default(), &held_wal_config())
        .await;
    let region_id = RegionId::new(1, 1);
    let (_, schema, _) = create_leased_region_on(&engine, region_id).await;
    put_range(&engine, region_id, &schema, 0, 3).await;
    let region = engine.get_region(region_id).unwrap();
    let region_references = Arc::strong_count(&region);
    // The durability barrier and its wait each hold the log store.
    let references = Arc::strong_count(&log_store);

    let follower = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .set_region_role_state_gracefully(region_id, SettableRegionRoleState::Follower)
                .await
        }
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        log_store.wait_for_durability_waits(1),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(Arc::strong_count(&log_store) > references);
    wait_until(|| Arc::strong_count(&region) <= region_references).await;
    follower.abort();

    wait_until(|| Arc::strong_count(&log_store) <= references).await;
    assert_eq!(Some(RegionRole::Follower), engine.role(region_id));
}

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
