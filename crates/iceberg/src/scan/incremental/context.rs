// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::channel::mpsc::Sender;

use crate::Result;
use crate::arrow::caching_delete_file_loader::CachingDeleteFileLoader;
use crate::delete_file_index::DeleteFileIndex;
use crate::io::object_cache::ObjectCache;
use crate::scan::ExpressionEvaluatorCache;
use crate::scan::context::{ManifestEntryContext, ManifestEntryFilterFn, ManifestFileContext};
use crate::spec::{
    ManifestContentType, ManifestEntryRef, ManifestFile, NameMapping, SchemaRef, SnapshotRef,
    SortOrderRef, StructType, TableMetadataRef,
};

#[derive(Debug)]
pub(crate) struct IncrementalPlanContext {
    /// The snapshots involved in the incremental scan.
    pub snapshots: Vec<SnapshotRef>,

    /// The snapshot to start the incremental scan from.
    pub from_snapshot: SnapshotRef,

    /// The user-provided from_snapshot_id (None means "scan from the beginning").
    /// Used to distinguish a true "from beginning" scan (full scan semantics) from
    /// an incremental scan with an explicit starting snapshot.
    pub from_snapshot_id: Option<i64>,

    /// The metadata of the table being scanned.
    pub table_metadata: TableMetadataRef,

    /// The schema of the snapshot to end the incremental scan at.
    pub to_snapshot_schema: SchemaRef,

    /// The object cache to use for the scan.
    pub object_cache: Arc<ObjectCache>,

    /// The field IDs to scan.
    pub field_ids: Arc<Vec<i32>>,

    /// The expression evaluator cache to use for the scan.
    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,

    /// The caching delete file loader to use for the scan.
    pub caching_delete_file_loader: CachingDeleteFileLoader,

    /// Whether to match column names case-sensitively.
    pub case_sensitive: bool,

    /// Name mapping from table metadata (property: schema.name-mapping.default), used to
    /// resolve field IDs from column names when Parquet files lack field IDs.
    pub name_mapping: Option<Arc<NameMapping>>,

    /// The unified partition type across all partition specs involved in the scan, computed
    /// only when the `_partition` metadata column is projected.
    pub unified_partition_type: Option<Arc<StructType>>,

    /// The table's sort orders keyed by id, precomputed once so each
    /// [`ManifestFileContext`] carries only this narrow map rather than the full table
    /// metadata. Mirrors how `unified_partition_type` carries a precomputed value.
    pub sort_orders: Arc<HashMap<i64, SortOrderRef>>,
}

impl IncrementalPlanContext {
    pub(crate) async fn build_manifest_file_contexts(
        &self,
        tx_data: Sender<ManifestEntryContext>,
        delete_file_idx: DeleteFileIndex,
        delete_file_tx: Sender<ManifestEntryContext>,
    ) -> Result<Box<impl Iterator<Item = Result<ManifestFileContext>> + 'static>> {
        // Separate delete and data manifests to ensure deletes are processed first.
        // This prevents deadlock by ensuring delete processing completes
        // (and builds the delete filter) before data manifests are fetched.
        let (delete_manifests, data_manifests, filter_fn) = if self.from_snapshot_id.is_none() {
            // When from=None, use full-scan semantics: read ALL manifests from to_snapshot's
            // manifest list without filtering by added_snapshot_id. This handles tables where
            // older snapshots have been expired — their data files appear as EXISTING entries
            // in later manifests and would otherwise be silently dropped.
            let to_snapshot = self.snapshots.first().expect("snapshots is non-empty");
            let manifest_list = self
                .object_cache
                .get_manifest_list(to_snapshot, &self.table_metadata)
                .await?;

            let mut delete_manifests = HashSet::<ManifestFile>::new();
            let mut data_manifests = HashSet::<ManifestFile>::new();
            for entry in manifest_list.entries() {
                if entry.content == ManifestContentType::Deletes {
                    delete_manifests.insert(entry.clone());
                } else {
                    data_manifests.insert(entry.clone());
                }
            }

            // No entry-level filtering: include entries from expired snapshots too.
            (
                delete_manifests,
                data_manifests,
                None::<Arc<ManifestEntryFilterFn>>,
            )
        } else {
            // Collect all snapshot IDs (all operation types are supported)
            let snapshot_ids: HashSet<i64> =
                self.snapshots.iter().map(|s| s.snapshot_id()).collect();

            let mut delete_manifests = HashSet::<ManifestFile>::new();
            let mut data_manifests = HashSet::<ManifestFile>::new();

            for snapshot in self.snapshots.iter() {
                let manifest_list = self
                    .object_cache
                    .get_manifest_list(snapshot, &self.table_metadata)
                    .await?;
                for entry in manifest_list.entries() {
                    if !snapshot_ids.contains(&entry.added_snapshot_id) {
                        continue;
                    }
                    if entry.content == ManifestContentType::Deletes {
                        delete_manifests.insert(entry.clone());
                    } else {
                        data_manifests.insert(entry.clone());
                    }
                }
            }

            let filter_fn: Option<Arc<ManifestEntryFilterFn>> =
                Some(Arc::new(move |entry: &ManifestEntryRef| {
                    entry
                        .snapshot_id()
                        .map(|id| snapshot_ids.contains(&id))
                        .unwrap_or(true) // Include entries without `snapshot_id`.
                }));

            (delete_manifests, data_manifests, filter_fn)
        };

        let mut mfcs = vec![];
        // Process delete manifests first, then data manifests
        for manifest_file in delete_manifests.into_iter().chain(data_manifests) {
            let tx = if manifest_file.content == ManifestContentType::Deletes {
                delete_file_tx.clone()
            } else {
                tx_data.clone()
            };

            let mfc = ManifestFileContext {
                manifest_file: manifest_file.clone(),
                bound_predicates: None,
                sender: tx,
                object_cache: self.object_cache.clone(),
                snapshot_schema: self.to_snapshot_schema.clone(),
                field_ids: self.field_ids.clone(),
                expression_evaluator_cache: self.expression_evaluator_cache.clone(),
                delete_file_index: delete_file_idx.clone(),
                name_mapping: self.name_mapping.clone(),
                case_sensitive: self.case_sensitive,
                partition_spec: self
                    .table_metadata
                    .partition_spec_by_id(manifest_file.partition_spec_id)
                    .cloned(),
                unified_partition_type: self.unified_partition_type.clone(),
                sort_orders: self.sort_orders.clone(),
                filter_fn: filter_fn.clone(),
                column_stats_columns: None,
                include_deleted_entries: true,
            };

            mfcs.push(Ok(mfc));
        }

        Ok(Box::new(mfcs.into_iter()))
    }
}
