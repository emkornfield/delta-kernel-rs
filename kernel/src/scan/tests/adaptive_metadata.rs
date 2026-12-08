//! Scans of adaptiveMetadata (AMT) tables, whose state at or below the latest `checkpoint` action
//! is read from that action's content tree.

use std::iter;
use std::sync::Arc;

use futures::executor::block_on;
use itertools::Itertools as _;
use rstest::rstest;
use serde_json::json;
use test_utils::delta_path_for_version;
use url::Url;

use super::get_files_for_scan;
use crate::actions::{DomainMetadata, LOG_DOMAIN_METADATA_SCHEMA};
use crate::arrow::array::{Array as _, AsArray as _, StringArray};
use crate::arrow::datatypes::Int64Type;
use crate::checkpoint::STANDALONE_CHECKPOINT_ACTIONS_SCHEMA;
use crate::content_tree::test_utils::{
    added_data_entry, data_manifest_entry, test_dv_info, write_manifest, write_manifest_with_stats,
    x_full_stats, x_stats,
};
use crate::content_tree::{
    ContentTreeNodeEntry, TrackingInfo, TrackingStatus, read_standalone_checkpoint_file_actions,
};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::sync::SyncEngine;
use crate::expressions::{Predicate as Pred, Scalar, col, lit};
use crate::log_segment::CheckpointActionSource;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::scan::{Scan, ScanMetadata};
use crate::schema::{SchemaRef, StructType, schema_ref};
use crate::table_features::ColumnMappingMode;
use crate::transaction::BASE_ADD_FILES_SCHEMA;
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    checkpoint_action_with_root, commit_file_changes, commit_files, commit_root_manifest,
    commit_root_manifest_file, create_adaptive_metadata_table, protocol_and_metadata_lines,
    setup_adaptive_metadata_table, write_commit_after_manifest_commit,
    write_manifest_commit_keeping_pm, write_sidecar,
};
use crate::unit_test_utils::{
    assert_result_error_with_message, parse_json_batch, string_array_to_engine_data,
    test_schema_flat_with_column_mapping,
};
use crate::{Engine, EngineData, FileMeta, KernelResult, Result, Snapshot, Version};

const TABLE_ROOT: &str = "memory:///";

/// The manifest commit that the standalone chain tests build on.
const MANIFEST_VERSION: Version = 1;

fn table_root() -> Url {
    Url::parse(TABLE_ROOT).unwrap()
}

fn deleted_entry(path: &str) -> ContentTreeNodeEntry {
    let mut entry = added_data_entry(path, 1, 1, 0, 0);
    entry.tracking.status = TrackingStatus::Deleted;
    entry
}

/// A table whose log is:
/// - v0: protocol and metadata;
/// - v1: an add of `stale.parquet`, which no tree lists;
/// - v2: a checkpoint action whose tree lists `a`, `b`, and a deleted `gone`;
/// - v3: an add of `g` and a remove of `a`;
/// - v4: a checkpoint action whose tree lists `b`, `g`, and `h`.
fn two_checkpoint_table() -> SyncEngine {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_files(&engine, &table_root(), &["stale.parquet"], &[]);
    let tree1 = [
        added_data_entry("a.parquet", 1, 1, 0, 0),
        deleted_entry("gone.parquet"),
        added_data_entry("b.parquet", 1, 1, 1, 0),
    ];
    commit_root_manifest(&engine, &table_root(), "metadata/root-2.parquet", &tree1);
    commit_files(&engine, &table_root(), &["g.parquet"], &["a.parquet"]);

    // A root commit refuses commits pending since the last checkpoint action, so the second
    // checkpoint action, which folds in v3, is written directly.
    let tree2 = [
        added_data_entry("b.parquet", 1, 1, 1, 0),
        added_data_entry("g.parquet", 1, 1, 2, 2),
        added_data_entry("h.parquet", 1, 1, 3, 3),
    ];
    let root_path = "metadata/root-4.parquet";
    let root = write_manifest(&engine, table_root().join(root_path).unwrap(), &tree2);
    let checkpoint = checkpoint_action_with_root(root_path, root.size as i64, 4).unwrap();
    write_manifest_commit_keeping_pm(&engine, &table_root(), 4, checkpoint).unwrap();
    engine
}

fn snapshot_at(engine: &SyncEngine, version: Version) -> Arc<Snapshot> {
    Snapshot::builder_for(TABLE_ROOT)
        .at_version(version)
        .build(engine)
        .unwrap()
}

fn scan_paths(engine: &SyncEngine, snapshot: Arc<Snapshot>) -> Vec<String> {
    let scan = snapshot.scan_builder().build().unwrap();
    get_files_for_scan(scan, engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect()
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

#[rstest]
#[case::at_first_checkpoint(2, &["a.parquet", "b.parquet"])]
#[case::commits_after_first_checkpoint(3, &["b.parquet", "g.parquet"])]
#[case::at_second_checkpoint(4, &["b.parquet", "g.parquet", "h.parquet"])]
fn scan_reads_latest_tree_then_later_commits(#[case] version: Version, #[case] expected: &[&str]) {
    let engine = two_checkpoint_table();
    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, version)),
        strings(expected)
    );
}

/// A table whose log is:
/// - v0: protocol and metadata;
/// - v1: a checkpoint action whose tree lists `a` and `b`;
/// - v2: a standalone checkpoint whose inline rows add `c` and remove `a`;
/// - v3: an add of `e`;
/// - v4: an add of `f` and a remove of `b`.
fn standalone_checkpoint_table() -> SyncEngine {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[
            added_data_entry("a.parquet", 1, 1, 0, 0),
            added_data_entry("b.parquet", 1, 1, 1, 0),
        ],
    );
    commit_files(&engine, &table_root(), &["c.parquet"], &["a.parquet"]);
    let snapshot = Snapshot::builder_for(TABLE_ROOT).build(&engine).unwrap();
    snapshot.checkpoint(&engine, None).unwrap();
    commit_files(&engine, &table_root(), &["e.parquet"], &[]);
    commit_files(&engine, &table_root(), &["f.parquet"], &["b.parquet"]);
    engine
}

#[rstest]
#[case::at_standalone_checkpoint(2, &["b.parquet", "c.parquet"])]
#[case::commit_after_standalone_checkpoint(3, &["b.parquet", "c.parquet", "e.parquet"])]
#[case::commit_removes_tree_file(4, &["c.parquet", "e.parquet", "f.parquet"])]
fn scan_chains_standalone_checkpoint_file_actions_then_tree(
    #[case] version: Version,
    #[case] expected: &[&str],
) {
    let engine = standalone_checkpoint_table();
    let snapshot = snapshot_at(&engine, version);
    assert_eq!(
        snapshot
            .latest_checkpoint_action(&engine)
            .unwrap()
            .map(|action| action.version()),
        Some(2)
    );
    assert_eq!(scan_paths(&engine, snapshot), strings(expected));
}

#[test]
fn incremental_update_reads_standalone_checkpoint_written_after_snapshot() {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[
            added_data_entry("a.parquet", 1, 1, 0, 0),
            added_data_entry("b.parquet", 1, 1, 1, 0),
        ],
    );
    let before = snapshot_at(&engine, 1);
    commit_files(&engine, &table_root(), &["c.parquet"], &["a.parquet"]);
    commit_files(&engine, &table_root(), &["d.parquet"], &[]);
    let latest = Snapshot::builder_for(TABLE_ROOT).build(&engine).unwrap();
    latest.checkpoint(&engine, None).unwrap();

    let updated = Snapshot::builder_from(before).build(&engine).unwrap();

    assert_eq!(updated.log_segment().checkpoint_version, Some(3));
    assert_eq!(
        scan_paths(&engine, updated),
        strings(&["b.parquet", "c.parquet", "d.parquet"])
    );
}

#[test]
fn scan_of_standalone_checkpoint_skips_inline_add_outside_predicate() {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[added_data_entry("tree.parquet", 1, 1, 0, 0)],
    );
    let adds = adds_with_id_ranges(
        &engine,
        &[("low.parquet", 1, 5), ("high.parquet", 200, 300)],
    );
    commit_file_changes(&engine, &table_root(), Some(adds), &[]);
    Snapshot::builder_for(TABLE_ROOT)
        .build(&engine)
        .unwrap()
        .checkpoint(&engine, None)
        .unwrap();

    let scan = snapshot_at(&engine, 2)
        .scan_builder()
        .with_predicate(Arc::new(Pred::gt(col!("id"), lit(100i64))))
        .build()
        .unwrap();
    let paths: Vec<_> = get_files_for_scan(scan, &engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect();
    assert_eq!(paths, strings(&["high.parquet", "tree.parquet"]));
}

/// A manifest commit after a standalone checkpoint supersedes it, so the scan reads only that
/// commit's tree.
#[test]
fn scan_after_manifest_commit_superseding_standalone_checkpoint_reads_its_tree() {
    let engine = standalone_checkpoint_table();
    // The write path refuses a manifest commit on a standalone checkpoint, so the commit is
    // written directly.
    write_manifest(
        &engine,
        table_root().join("metadata/root-5.parquet").unwrap(),
        &[added_data_entry("x.parquet", 1, 1, 0, 5)],
    );
    write_manifest_commit_keeping_pm(
        &engine,
        &table_root(),
        5,
        checkpoint_action_with_root("metadata/root-5.parquet", 1024, 5).unwrap(),
    )
    .unwrap();
    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, 5)),
        strings(&["x.parquet"])
    );
}

/// An inline remove of a deletion-vector tree entry cancels it, so only the kept entry remains.
#[test]
fn inline_remove_cancels_tree_entry_with_deletion_vector() {
    let (engine, _) = setup_adaptive_metadata_table();
    let dv_entry = ContentTreeNodeEntry {
        deletion_vector: Some(test_dv_info()),
        ..added_data_entry("dv.parquet", 1, 1, 0, 0)
    };
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[dv_entry, added_data_entry("keep.parquet", 1, 1, 1, 0)],
    );
    commit_files(&engine, &table_root(), &[], &["dv.parquet"]);
    Snapshot::builder_for(TABLE_ROOT)
        .build(&engine)
        .unwrap()
        .checkpoint(&engine, None)
        .unwrap();

    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, 2)),
        strings(&["keep.parquet"])
    );
}

/// The inline remove names the tree entry by its URI-encoded Delta path, which is how the reader
/// matches it against the entry's location.
#[test]
#[ignore = "tree Add.path is the raw location, not its encoded form (#3319)"]
fn inline_remove_with_percent_encoded_path_cancels_tree_entry() {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[
            added_data_entry("my file.parquet", 1, 1, 0, 0),
            added_data_entry("keep.parquet", 1, 1, 1, 0),
        ],
    );
    let remove = json!({ "remove": { "path": "my%20file.parquet", "dataChange": true } });
    write_commit_after_manifest_commit(
        &engine,
        &table_root(),
        2,
        1,
        parse_json_batch(StringArray::from(vec![remove.to_string()])),
    )
    .unwrap();
    Snapshot::builder_for(TABLE_ROOT)
        .build(&engine)
        .unwrap()
        .checkpoint(&engine, None)
        .unwrap();

    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, 2)),
        strings(&["keep.parquet"])
    );
}

#[test]
fn inline_remove_cancels_leaf_manifest_entry() {
    let (engine, _) = setup_adaptive_metadata_table();
    let leaf_path = "metadata/leaf.parquet";
    let leaf = write_manifest(
        &engine,
        table_root().join(leaf_path).unwrap(),
        &[
            added_data_entry("l1.parquet", 1, 1, 0, 0),
            added_data_entry("l2.parquet", 1, 1, 1, 0),
        ],
    );
    let mut leaf_entry = data_manifest_entry(leaf_path, leaf.size as i64, TrackingStatus::Added);
    leaf_entry.tracking = TrackingInfo {
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: Some(10),
        ..leaf_entry.tracking
    };
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[leaf_entry, added_data_entry("r.parquet", 1, 1, 2, 0)],
    );
    commit_files(&engine, &table_root(), &[], &["l1.parquet"]);
    Snapshot::builder_for(TABLE_ROOT)
        .build(&engine)
        .unwrap()
        .checkpoint(&engine, None)
        .unwrap();

    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, 2)),
        strings(&["l2.parquet", "r.parquet"])
    );
}

#[test]
fn scan_reads_leaf_manifests() {
    let (engine, _) = setup_adaptive_metadata_table();
    let leaf_path = "metadata/leaf.parquet";
    let leaf = write_manifest(
        &engine,
        table_root().join(leaf_path).unwrap(),
        &[
            added_data_entry("l1.parquet", 1, 1, 0, 0),
            added_data_entry("l2.parquet", 1, 1, 1, 0),
        ],
    );
    let mut leaf_entry = data_manifest_entry(leaf_path, leaf.size as i64, TrackingStatus::Added);
    leaf_entry.tracking = TrackingInfo {
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        first_row_id: Some(10),
        ..leaf_entry.tracking
    };
    let root = [added_data_entry("r.parquet", 1, 1, 0, 1), leaf_entry];
    let version = commit_root_manifest(&engine, &table_root(), "metadata/root.parquet", &root);

    assert_eq!(
        scan_paths(&engine, snapshot_at(&engine, version)),
        strings(&["l1.parquet", "l2.parquet", "r.parquet"])
    );
}

#[test]
fn scan_of_partitioned_table_with_checkpoint_action_is_unsupported() {
    let engine = SyncEngine::in_memory();
    create_adaptive_metadata_table(&engine, &table_root(), &["id"]);
    let version = commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root.parquet",
        &[added_data_entry("a.parquet", 1, 1, 0, 0)],
    );
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(
        scan.scan_metadata(&engine).map(|_| ()),
        r#"partition columns: ["id"]"#,
    );
}

/// A scan entry point that does not yet read the checkpoint action.
type EntryPoint = fn(&Scan, Arc<dyn Engine>) -> KernelResult<()>;

#[rstest]
#[case::parallel(
    "parallel_scan_metadata",
    (|scan, engine| scan.parallel_scan_metadata(engine).map(|_| ())) as EntryPoint
)]
#[cfg_attr(
    feature = "declarative-plans",
    case::declarative(
        "declarative_metadata_scan_plan",
        (|scan, engine| scan.declarative_metadata_scan_plan(engine.as_ref()).map(|_| ())) as EntryPoint
    )
)]
fn scan_entry_point_without_checkpoint_action_support_is_unsupported(
    #[case] name: &str,
    #[case] entry_point: EntryPoint,
) {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let version = commit_root_manifest(
        &engine,
        &table_root,
        "metadata/root.parquet",
        &[added_data_entry("a.parquet", 1, 1, 0, 0)],
    );
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(
        entry_point(&scan, Arc::new(engine)),
        &format!(
            "{name} does not yet read the adaptiveMetadata checkpoint action at version {version}"
        ),
    );
}

#[cfg(feature = "declarative-plans")]
#[test]
fn declarative_scan_without_checkpoint_action_does_not_require_checkpoint_info_support() {
    // Given: an adaptive-metadata snapshot without a checkpoint action or usable CRC.
    let (engine, table_root) = setup_adaptive_metadata_table();
    let version = commit_files(&engine, &table_root, &["a.parquet"], &[]);
    let loaded = snapshot_at(&engine, version);
    // Force commit replay even when the writer provided an allFiles CRC.
    let snapshot = Arc::new(
        Snapshot::new(
            loaded.log_segment().clone(),
            loaded.table_configuration().clone(),
        )
        .unwrap(),
    );
    assert!(snapshot.base_crc().is_none());
    assert!(
        snapshot
            .latest_checkpoint_action(&engine)
            .unwrap()
            .is_none()
    );
    let scan = snapshot.clone().scan_builder().build().unwrap();
    assert_result_error_with_message(
        snapshot.reader().get_checkpoint_info(&engine),
        "Checkpoint info does not support adaptive metadata",
    );

    // When: declarative scan planning resolves checkpoint state internally.
    let plan = scan.declarative_metadata_scan_plan(&engine).unwrap();

    // Then: planning succeeds while the complete-metadata getter remains unsupported.
    assert!(plan.is_some());
    assert_result_error_with_message(
        snapshot.reader().get_checkpoint_info(&engine),
        "Checkpoint info does not support adaptive metadata",
    );
}

#[test]
fn scan_with_missing_root_manifest_names_it() {
    let (engine, _) = setup_adaptive_metadata_table();
    let file = FileMeta {
        location: table_root().join("metadata/root.parquet").unwrap(),
        last_modified: 0,
        size: 1,
    };
    let version = commit_root_manifest_file(&engine, &table_root(), file);
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    assert_result_error_with_message(get_files_for_scan(scan, &engine), "metadata/root.parquet");
}

/// Add-file write metadata for each `(path, min, max)`, with stats bounding the `id` column
/// (physical name `phys_id`) to `[min, max]`.
fn adds_with_id_ranges(engine: &SyncEngine, files: &[(&str, i64, i64)]) -> Box<dyn EngineData> {
    let schema = schema_ref! {
        ..(BASE_ADD_FILES_SCHEMA.fields().filter(|f| f.name() != "stats")),
        nullable "stats": {
            nullable "numRecords": LONG,
            nullable "nullCount": { nullable "phys_id": LONG },
            nullable "minValues": { nullable "phys_id": LONG },
            nullable "maxValues": { nullable "phys_id": LONG },
            nullable "tightBounds": BOOLEAN,
        },
    };
    let lines: StringArray = files
        .iter()
        .map(|(path, min, max)| {
            json!({
                "path": path,
                "partitionValues": {},
                "size": 1,
                "modificationTime": 1,
                "stats": {
                    "numRecords": 1,
                    "nullCount": { "phys_id": 0 },
                    "minValues": { "phys_id": min },
                    "maxValues": { "phys_id": max },
                    "tightBounds": true,
                },
            })
            .to_string()
        })
        .collect::<Vec<_>>()
        .into();
    engine
        .json_handler()
        .parse_json(string_array_to_engine_data(lines), schema)
        .unwrap()
}

#[test]
fn data_skipping_prunes_commit_files_but_keeps_tree_files_without_stats() {
    let (engine, _) = setup_adaptive_metadata_table();
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root.parquet",
        &[added_data_entry("tree.parquet", 1, 1, 0, 0)],
    );
    let adds = adds_with_id_ranges(
        &engine,
        &[("low.parquet", 1, 5), ("high.parquet", 200, 300)],
    );
    let version = commit_file_changes(&engine, &table_root(), Some(adds), &[]);

    let predicate = Arc::new(Pred::gt(col!("id"), lit(100i64)));
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let paths: Vec<_> = get_files_for_scan(scan, &engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect();
    assert_eq!(paths, strings(&["high.parquet", "tree.parquet"]));
}

/// Tree files are pruned by their `content_stats`, which are matched to the table's columns by
/// field ID, so a schema change after the checkpoint action still prunes them.
#[rstest]
#[case::checkpoint_schema(false)]
#[case::schema_changed_after_checkpoint(true)]
fn data_skipping_prunes_tree_files_by_content_stats(#[case] change_schema: bool) {
    let (engine, _) = setup_adaptive_metadata_table();
    let entries = [
        added_data_entry("low.parquet", 1, 1, 0, 0),
        added_data_entry("high.parquet", 1, 1, 1, 0),
    ];
    // `id` (field ID 1) is in `[1, 9]` in `low` and `[200, 300]` in `high`, never null.
    let stats = vec![
        x_stats(&x_full_stats(), &[1, 9, 1, 0]),
        x_stats(&x_full_stats(), &[200, 300, 1, 0]),
    ];
    let location = table_root().join("metadata/root.parquet").unwrap();
    let root = write_manifest_with_stats(&engine, location, &entries, &x_full_stats(), stats);
    let mut version = commit_root_manifest_file(&engine, &table_root(), root);
    if change_schema {
        // Drops `name`, keeping `id` and its field ID.
        let id = test_schema_flat_with_column_mapping()
            .field("id")
            .unwrap()
            .clone();
        let lines = protocol_and_metadata_lines(Arc::new(StructType::new_unchecked([id])), &[]);
        let data = parse_json_batch(lines.lines().collect::<Vec<_>>().into());
        write_commit_after_manifest_commit(&engine, &table_root(), version + 1, version, data)
            .unwrap();
        version += 1;
    }

    let predicate = Arc::new(Pred::gt(col!("id"), lit(100i64)));
    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate)
        .build()
        .unwrap();
    let paths: Vec<_> = get_files_for_scan(scan, &engine)
        .unwrap()
        .into_iter()
        .sorted()
        .collect();
    assert_eq!(paths, strings(&["high.parquet"]));
}

/// What scanning the table of `data_skipping_skips_leaf_manifests_by_root_content_stats` yields.
#[derive(Debug)]
enum LeafScan {
    /// The missing leaf is skipped, and the scan returns these paths.
    Paths(&'static [&'static str]),
    /// The missing leaf is read, which fails the scan.
    ReadsMissingLeaf,
}

/// Leaf manifests are skipped by their root entries' `content_stats`. The leaf ruled out by the
/// predicate does not exist, so reading it fails the scan: without a predicate, no leaf is skipped.
#[rstest]
#[case::predicate(
    Some(Pred::gt(col!("id"), lit(100i64))),
    LeafScan::Paths(&["high.parquet"])
)]
#[case::no_predicate(None, LeafScan::ReadsMissingLeaf)]
fn data_skipping_skips_leaf_manifests_by_root_content_stats(
    #[case] predicate: Option<Pred>,
    #[case] expected: LeafScan,
) {
    let (engine, _) = setup_adaptive_metadata_table();
    let mut low = data_manifest_entry("metadata/missing.parquet", 1, TrackingStatus::Added);
    low.tracking.first_row_id = Some(0);
    let high_path = "metadata/high.parquet";
    let high_leaf = write_manifest(
        &engine,
        table_root().join(high_path).unwrap(),
        &[added_data_entry("high.parquet", 1, 1, 0, 0)],
    );
    let mut high = data_manifest_entry(high_path, high_leaf.size as i64, TrackingStatus::Added);
    high.tracking.first_row_id = Some(10);
    // `id` (field ID 1) is in `[1, 9]` under `low` and `[200, 300]` under `high`, never null.
    let stats = vec![
        x_stats(&x_full_stats(), &[1, 9, 1, 0]),
        x_stats(&x_full_stats(), &[200, 300, 1, 0]),
    ];
    let location = table_root().join("metadata/root.parquet").unwrap();
    let root = write_manifest_with_stats(&engine, location, &[low, high], &x_full_stats(), stats);
    let version = commit_root_manifest_file(&engine, &table_root(), root);

    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .with_predicate(predicate.map(Arc::new))
        .build()
        .unwrap();
    let paths: Result<Vec<String>> =
        get_files_for_scan(scan, &engine).map(|paths| paths.into_iter().sorted().collect());
    match expected {
        LeafScan::Paths(expected) => assert_eq!(paths.unwrap(), strings(expected)),
        LeafScan::ReadsMissingLeaf => assert!(
            paths.is_err(),
            "reading the missing leaf should fail: {paths:?}"
        ),
    }
}

/// The scan metadata of `snapshot`, with selection vectors applied, as cached by a caller of
/// `scan_metadata_from`.
fn cached_scan_metadata(engine: &SyncEngine, snapshot: Arc<Snapshot>) -> Vec<Box<dyn EngineData>> {
    let scan = snapshot.scan_builder().build().unwrap();
    scan.scan_metadata(engine)
        .unwrap()
        .map(|metadata| {
            let ScanMetadata { scan_files, .. } = metadata.unwrap();
            scan_files.apply_selection_vector().unwrap()
        })
        .collect()
}

#[rstest]
// From before the checkpoint action, the cached rows (here deliberately empty) are discarded and
// the table is fully rescanned: advancing commit by commit would miss `b`.
#[case::before_checkpoint_action(1, true, &["b.parquet", "g.parquet"])]
#[case::at_checkpoint_action(2, false, &["b.parquet", "g.parquet"])]
fn scan_metadata_from_hint_before_checkpoint_action_rescans(
    #[case] existing_version: Version,
    #[case] empty_cache: bool,
    #[case] expected: &[&str],
) {
    let engine = two_checkpoint_table();
    let existing_data = if empty_cache {
        vec![]
    } else {
        cached_scan_metadata(&engine, snapshot_at(&engine, existing_version))
    };
    let scan = snapshot_at(&engine, 3).scan_builder().build().unwrap();
    let mut paths = vec![];
    for metadata in scan
        .scan_metadata_from(&engine, existing_version, existing_data, None)
        .unwrap()
    {
        paths = metadata
            .unwrap()
            .visit_scan_files(paths, |paths: &mut Vec<String>, file| {
                paths.push(file.path.to_string())
            })
            .unwrap();
    }
    paths.sort();
    assert_eq!(paths, strings(expected));
}

/// Tree locations are decoded paths, so a data file literally named `c%20d.parquet` is found only
/// if `add.path` encodes its `%`: `Scan::execute` joins each scan file's path onto the table root.
#[test]
fn scan_execute_reads_files_whose_locations_need_encoding() {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let physical_schema: SchemaRef = Arc::new(
        test_schema_flat_with_column_mapping()
            .make_physical(ColumnMappingMode::Id)
            .unwrap(),
    );
    let files = [
        ("a b.parquet", 1, "first"),
        ("dir/c%20d.parquet", 2, "second"),
    ];
    let entries: Vec<_> = files
        .iter()
        .enumerate()
        .map(|(row_id, (location, id, name))| {
            let data = engine
                .evaluation_handler()
                .create_many(
                    physical_schema.clone(),
                    vec![vec![Scalar::from(*id as i64), Scalar::from(*name)]],
                )
                .unwrap();
            // Escape each segment independently of the code under test.
            let mut url = table_root.clone();
            url.path_segments_mut()
                .unwrap()
                .pop_if_empty()
                .extend(location.split('/'));
            let size = engine
                .parquet_handler()
                .write_parquet_file(url, Box::new(iter::once(Ok(data))))
                .unwrap();
            added_data_entry(location, size as i64, 1, row_id as i64, 0)
        })
        .collect();
    let version = commit_root_manifest(&engine, &table_root, "metadata/root.parquet", &entries);

    let scan = snapshot_at(&engine, version)
        .scan_builder()
        .build()
        .unwrap();
    let rows: Vec<(i64, String)> = scan
        .execute(Arc::new(engine))
        .unwrap()
        .flat_map(|data| {
            let batch = data.unwrap().try_into_record_batch().unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>();
            let names = batch.column_by_name("name").unwrap().as_string::<i32>();
            ids.values()
                .iter()
                .zip(names.iter().flatten())
                .map(|(id, name)| (*id, name.to_string()))
                .collect::<Vec<_>>()
        })
        .sorted()
        .collect();

    assert_eq!(
        rows,
        vec![(1, "first".to_string()), (2, "second".to_string())]
    );
}

/// A raw commit line adding `path`.
fn add_line(path: &str) -> serde_json::Value {
    json!({ "add": { "path": path, "partitionValues": {}, "size": 1,
                     "modificationTime": 0, "dataChange": true } })
}

/// A raw commit line removing `path`.
fn remove_line(path: &str) -> serde_json::Value {
    json!({ "remove": { "path": path, "dataChange": true } })
}

/// A raw commit line setting the transaction `app_id` to `version`.
fn txn_line(app_id: &str, version: i64) -> serde_json::Value {
    json!({ "txn": { "appId": app_id, "version": version } })
}

/// Writes `lines` as the commit at `version`, which follows the manifest commit at
/// [`MANIFEST_VERSION`] and so carries its pointer.
fn write_raw_commit(engine: &SyncEngine, version: Version, lines: &[serde_json::Value]) {
    let lines: Vec<String> = lines.iter().map(ToString::to_string).collect();
    write_commit_after_manifest_commit(
        engine,
        &table_root(),
        version,
        MANIFEST_VERSION,
        parse_json_batch(StringArray::from(lines)),
    )
    .unwrap();
}

/// The `(adds, removes)` paths inline in the standalone checkpoint file that `snapshot`'s latest
/// checkpoint action is read from.
fn inline_paths(engine: &SyncEngine, snapshot: &Snapshot) -> (Vec<String>, Vec<String>) {
    let Some(resolved) = snapshot.resolved_checkpoint_action(engine).unwrap() else {
        panic!("latest checkpoint action is not read from a standalone file");
    };
    let CheckpointActionSource::Standalone { file, .. } = &resolved.source else {
        panic!("latest checkpoint action is not read from a standalone file");
    };
    let (mut adds, mut removes) = (vec![], vec![]);
    let batches = read_standalone_checkpoint_file_actions(
        engine,
        &file.location,
        STANDALONE_CHECKPOINT_ACTIONS_SCHEMA.clone(),
    )
    .unwrap();
    for batch in batches {
        let data = ArrowEngineData::try_from_engine_data(batch.unwrap().actions).unwrap();
        let record_batch = data.record_batch();
        let add = record_batch.column_by_name("add").unwrap().as_struct();
        let remove = record_batch.column_by_name("remove").unwrap().as_struct();
        let add_paths = add.column_by_name("path").unwrap().as_string::<i32>();
        let remove_paths = remove.column_by_name("path").unwrap().as_string::<i32>();
        for row in 0..record_batch.num_rows() {
            if add.is_valid(row) {
                adds.push(add_paths.value(row).to_string());
            } else if remove.is_valid(row) {
                removes.push(remove_paths.value(row).to_string());
            }
        }
    }
    adds.sort();
    removes.sort();
    (adds, removes)
}

/// Writes the chain of standalone checkpoints on `store`:
/// - v0: protocol and metadata;
/// - v1: a manifest commit whose tree lists `a`, `b`, and the tree file `t`;
/// - v2: an add of `c`, a remove of `t`, and txn `app` at 1; then standalone checkpoint S1;
/// - v3: an add of `d` and a remove of `c`, which is an inline add of S1;
/// - v4: txn `app` at 2.
///
/// Before the standalone checkpoint S2 at v4 is written, the commits at or below S1 are deleted
/// when `cleanup` is set, as a table cleaner would.
fn standalone_chain_table(store: Arc<InMemory>, cleanup: bool) -> SyncEngine {
    let engine = SyncEngine::new_with_store(store.clone());
    create_adaptive_metadata_table(&engine, &table_root(), &[]);
    commit_root_manifest(
        &engine,
        &table_root(),
        "metadata/root-1.parquet",
        &[
            added_data_entry("a.parquet", 1, 1, 0, 0),
            added_data_entry("b.parquet", 1, 1, 1, 0),
            added_data_entry("t.parquet", 1, 1, 2, 0),
        ],
    );
    write_raw_commit(
        &engine,
        2,
        &[
            add_line("c.parquet"),
            remove_line("t.parquet"),
            txn_line("app", 1),
        ],
    );
    snapshot_at(&engine, 2).checkpoint(&engine, None).unwrap();
    write_raw_commit(
        &engine,
        3,
        &[add_line("d.parquet"), remove_line("c.parquet")],
    );
    write_raw_commit(&engine, 4, &[txn_line("app", 2)]);

    if cleanup {
        for version in 0..=2 {
            let path = delta_path_for_version(version, "json");
            block_on(store.delete(&path)).unwrap();
        }
    }
    snapshot_at(&engine, 4).checkpoint(&engine, None).unwrap();
    engine
}

#[rstest]
#[case::commits_at_or_below_standalone_kept(false)]
#[case::commits_at_or_below_standalone_cleaned_up(true)]
fn standalone_checkpoint_chains_into_next_standalone_checkpoint(#[case] cleanup: bool) {
    let engine = standalone_chain_table(Arc::new(InMemory::new()), cleanup);
    let snapshot = snapshot_at(&engine, 4);

    // Reloaded from storage, the latest action is the one in S2's file.
    let resolved = snapshot
        .resolved_checkpoint_action(&engine)
        .unwrap()
        .unwrap();
    assert_eq!(resolved.action.version(), 4);
    let CheckpointActionSource::Standalone { file, .. } = &resolved.source else {
        panic!("latest checkpoint action is not read from a standalone file");
    };
    assert_eq!(file.version, 4);
    // S2's inline rows cover (R, S2]: the window's adds, and removes that survive reconciliation.
    assert_eq!(
        inline_paths(&engine, &snapshot),
        (
            strings(&["d.parquet"]),
            strings(&["c.parquet", "t.parquet"])
        )
    );
    let app_versions = snapshot.get_app_id_versions(&engine).unwrap();
    assert_eq!(app_versions.get("app").map(|txn| txn.version), Some(2));
    assert_eq!(
        scan_paths(&engine, snapshot),
        strings(&["a.parquet", "b.parquet", "d.parquet"])
    );
}

#[test]
fn standalone_chain_reuses_untouched_domain_metadata_sidecar() {
    let (engine, table_root) = setup_adaptive_metadata_table();
    let root_path = "metadata/root-1.parquet";
    let root = write_manifest(
        &engine,
        table_root.join(root_path).unwrap(),
        &[added_data_entry("a.parquet", 1, 1, 0, 0)],
    );
    let dm_sidecar = write_sidecar(
        &engine,
        &table_root,
        "dms.parquet",
        LOG_DOMAIN_METADATA_SCHEMA.clone(),
        vec![DomainMetadata::new("user.sidecar".to_string(), "cfg".to_string()).into()],
    );
    let mut checkpoint = checkpoint_action_with_root(root_path, root.size as i64, 1).unwrap();
    checkpoint.domain_metadata_sidecars = vec![dm_sidecar.clone()];
    write_manifest_commit_keeping_pm(&engine, &table_root, 1, checkpoint).unwrap();
    write_raw_commit(&engine, 2, &[add_line("b.parquet")]);
    snapshot_at(&engine, 2).checkpoint(&engine, None).unwrap();
    write_raw_commit(&engine, 3, &[add_line("c.parquet")]);
    snapshot_at(&engine, 3).checkpoint(&engine, None).unwrap();

    let action = snapshot_at(&engine, 3)
        .latest_checkpoint_action(&engine)
        .unwrap()
        .unwrap();
    assert_eq!(action.version(), 3);
    assert_eq!(action.domain_metadata_sidecars, vec![dm_sidecar]);
}
