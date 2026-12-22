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

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{
    DataContentType, DataFile, FormatVersion, Manifest, ManifestContentType, ManifestEntry,
    ManifestFile, ManifestWriterBuilder, Operation,
};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::simple::validated_added_data_files;
use crate::transaction::snapshot::{
    SnapshotCommitInput, generate_snapshot_id, manifest_list_path, manifest_path,
    validate_files_not_live, write_added_manifest, write_snapshot_commit,
};
use crate::transaction::{ActionCommit, Transaction, TransactionAction};
use crate::{Error, ErrorKind, TableRequirement};

/// OverwriteAction is a transaction action for overwriting data files in the table.
///
/// Creates a snapshot with `Operation::Overwrite` semantics — adds new data files and
/// optionally removes existing data files by rewriting affected manifests with those
/// entries marked as `ManifestStatus::Deleted`.
#[derive(Clone)]
pub struct OverwriteAction {
    check_duplicate: bool,
    commit_uuid: Option<Uuid>,
    key_metadata: Option<Vec<u8>>,
    snapshot_properties: HashMap<String, String>,
    extra_requirements: Vec<TableRequirement>,
    added_data_files: Vec<DataFile>,
    added_paths: HashSet<String>,
    deleted_data_files: Vec<DataFile>,
}

impl OverwriteAction {
    pub(crate) fn new() -> Self {
        Self {
            check_duplicate: true,
            commit_uuid: None,
            key_metadata: None,
            snapshot_properties: HashMap::default(),
            extra_requirements: vec![],
            added_data_files: vec![],
            added_paths: HashSet::new(),
            deleted_data_files: vec![],
        }
    }

    /// Set whether to check duplicate files.
    pub fn with_check_duplicate(mut self, v: bool) -> Self {
        self.check_duplicate = v;
        self
    }

    /// Add data files to the snapshot. A file whose path was already added is ignored, as in
    /// `FastAppendAction::add_data_files`.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for data_file in data_files {
            if self.added_paths.insert(data_file.file_path.clone()) {
                self.added_data_files.push(data_file);
            }
        }
        self
    }

    /// Specify data files to be removed from the table in this overwrite.
    pub fn delete_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.deleted_data_files.extend(data_files);
        self
    }

    /// Set commit UUID for the snapshot.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set key metadata for manifest files.
    pub fn set_key_metadata(mut self, key_metadata: Vec<u8>) -> Self {
        self.key_metadata = Some(key_metadata);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    /// Assert additional table requirements before this commit is attempted, alongside the
    /// ones this action derives automatically from the table it's applied to (currently:
    /// `UuidMatch`, and a `RefSnapshotIdMatch` for the branch this commit targets).
    ///
    /// A supplied requirement of the same kind as one this action would otherwise derive
    /// automatically replaces the derived one, rather than producing a duplicate — e.g. to
    /// assert a pinned base snapshot id that differs from whatever `Transaction::commit`'s
    /// internal retry loop has rebased this action's `Table` onto by the time it runs, supply
    /// your own `TableRequirement::RefSnapshotIdMatch` here. Any other requirement kind (schema id,
    /// partition spec id, sort order id, ...) is added alongside the derived ones. Calling
    /// this more than once accumulates requirements rather than replacing the whole set.
    ///
    /// Supplied requirements are not checked against the in-memory table, only against the
    /// catalog's: the catalog checks them on every try, and once it has answered with a
    /// commit conflict, [`Transaction::commit`] checks them before each retry against the
    /// table it loads, if that table is newer than the one the conflicting commit was based
    /// on, stopping once one no longer holds, since no retry could satisfy it.
    /// They take precedence over any requirement another action in the same transaction
    /// derives for the same value.
    pub fn assert_requirements(
        mut self,
        requirements: impl IntoIterator<Item = TableRequirement>,
    ) -> Self {
        self.extra_requirements.extend(requirements);
        self
    }

    fn validate(&self, table: &Table) -> Result<()> {
        if self.added_data_files.is_empty()
            && self.snapshot_properties.is_empty()
            && self.deleted_data_files.is_empty()
        {
            // A delete-only overwrite (no added files, no properties, but with deleted files)
            // is valid per the Iceberg spec: the affected manifests are rewritten with those
            // entries marked deleted.
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added data files, deleted data files or snapshot properties found for an overwrite",
            ));
        }
        if !self.deleted_data_files.is_empty() && table.metadata().current_snapshot().is_none() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot delete data files from a table with no current snapshot",
            ));
        }
        if let Some(data_file) = self
            .added_data_files
            .iter()
            .chain(&self.deleted_data_files)
            .find(|f| f.content_type() != DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only data content type is allowed for overwrite, got {:?} for {}",
                data_file.content_type(),
                data_file.file_path()
            ));
        }
        Ok(())
    }
}

/// State an [`OverwriteAction`] keeps across the attempts of one `Transaction::commit`.
///
/// The snapshot id and commit UUID stay the same across attempts, while each attempt writes
/// its manifests and manifest list under fresh names, since a retry rebuilds them against the
/// refreshed table.
pub(crate) struct OverwriteState {
    commit_uuid: Uuid,
    snapshot_id: Option<i64>,
    attempt: u64,
    manifest_counter: u64,
}

impl OverwriteState {
    fn next_manifest_path(&mut self, table: &Table) -> Result<String> {
        let path = manifest_path(table, self.commit_uuid, self.manifest_counter)?;
        self.manifest_counter += 1;
        Ok(path)
    }
}

#[async_trait]
impl TransactionAction for OverwriteAction {
    type State = OverwriteState;

    fn new_state(&self) -> OverwriteState {
        OverwriteState {
            commit_uuid: self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            snapshot_id: None,
            attempt: 0,
            manifest_counter: 0,
        }
    }

    async fn commit(&self, state: &mut OverwriteState, table: &Table) -> Result<ActionCommit> {
        self.validate(table)?;
        let added_groups = validated_added_data_files(table, &self.added_data_files)?;
        if self.check_duplicate {
            validate_files_not_live(table, &self.added_data_files).await?;
        }

        let snapshot_id = *state
            .snapshot_id
            .get_or_insert_with(|| generate_snapshot_id(table));

        let deleted_file_paths: HashSet<&str> = self
            .deleted_data_files
            .iter()
            .map(|f| f.file_path())
            .collect();
        let (mut manifests, removed_files) =
            existing_manifests(table, state, snapshot_id, &deleted_file_paths).await?;

        for group in added_groups {
            let path = state.next_manifest_path(table)?;
            manifests.push(
                write_added_manifest(
                    table,
                    path,
                    snapshot_id,
                    ManifestContentType::Data,
                    group.partition_spec.spec_id(),
                    group.data_files.iter().copied(),
                )
                .await?,
            );
        }

        let manifest_list_path =
            manifest_list_path(table, snapshot_id, state.attempt, state.commit_uuid)?;
        state.attempt += 1;

        let mut action_commit = write_snapshot_commit(table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path,
            operation: Operation::Overwrite,
            properties: self.snapshot_properties.clone(),
            added_files: &self.added_data_files,
            removed_files: &removed_files,
            // Overwrite removes data files only.
            removed_delete_files: &[],
            manifests,
            // The added and removed files are exact, so the summary's computed counts are
            // already correct: never replace them with "everything in the previous snapshot
            // was removed".
            truncate_full_table: false,
        })
        .await?;

        // Caller-supplied requirements are intentionally *not* locally checked against
        // `table`: the whole reason to supply one is that it may assert a base other than
        // whatever this in-memory `Table` currently reports (e.g. a pinned base that a retry
        // must keep asserting even though a fresher load of the table has since moved past
        // it). Only the derived requirements, which are read straight off `table` and so can
        // never disagree with it, are locally checked; that check is a self-consistency
        // safeguard across the actions of one transaction, not a substitute for the
        // catalog's own requirement check. A supplied requirement replaces a derived one on
        // the same value.
        let updates = action_commit.take_updates();
        let derived_requirements = action_commit
            .take_requirements()
            .into_iter()
            .filter(|derived| {
                !self
                    .extra_requirements
                    .iter()
                    .any(|supplied| Transaction::asserts_same_value(supplied, derived))
            })
            .collect();
        Ok(ActionCommit::new(updates, derived_requirements)
            .with_unchecked_requirements(self.extra_requirements.clone()))
    }

    async fn cleanup(self, _state: OverwriteState, _table: &Table, _status: CommitStatus) {
        // TODO(#3417): remove the uncommitted manifests and manifest lists once terminal
        // cleanup is wired up, as for `FastAppendAction`.
    }
}

/// The current snapshot's manifests, with every manifest that holds a live entry for one of
/// `deleted_file_paths` rewritten to mark those entries deleted, and the data files this
/// actually removes.
///
/// Only files that are live in the current snapshot are removed and reported, so the summary
/// counts what this commit deleted rather than what the caller asked for.
async fn existing_manifests(
    table: &Table,
    state: &mut OverwriteState,
    snapshot_id: i64,
    deleted_file_paths: &HashSet<&str>,
) -> Result<(Vec<ManifestFile>, Vec<DataFile>)> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok((vec![], vec![]));
    };

    let manifest_list = table.manifest_list_reader(snapshot).load().await?;
    let mut manifests = Vec::new();
    let mut removed_files = Vec::new();

    for manifest_file in manifest_list.entries() {
        // Keep delete-only manifests too: they record which files were removed and must
        // persist across snapshots until `expire_snapshots` cleans them up.
        if !manifest_file.has_added_files()
            && !manifest_file.has_existing_files()
            && !manifest_file.has_deleted_files()
        {
            continue;
        }

        if deleted_file_paths.is_empty() {
            manifests.push(manifest_file.clone());
            continue;
        }

        let manifest = table.manifest_reader().read(manifest_file).await?;
        let has_deletes = manifest
            .entries()
            .iter()
            .any(|entry| entry.is_alive() && deleted_file_paths.contains(entry.file_path()));

        if has_deletes {
            let path = state.next_manifest_path(table)?;
            manifests.push(
                rewrite_manifest(
                    table,
                    path,
                    snapshot_id,
                    manifest_file,
                    &manifest,
                    deleted_file_paths,
                    &mut removed_files,
                )
                .await?,
            );
        } else {
            manifests.push(manifest_file.clone());
        }
    }

    Ok((manifests, removed_files))
}

/// Rewrite a manifest, marking live entries whose file paths are in `deleted_file_paths`
/// as `ManifestStatus::Deleted` and appending their data files to `removed_files`.
///
/// Entries an earlier snapshot already deleted are dropped rather than carried forward, as
/// Java's manifest filter does: a manifest written by this commit records only this commit's
/// deletions, which keeps its deleted-files count equal to what this commit removed.
#[allow(clippy::too_many_arguments)]
async fn rewrite_manifest(
    table: &Table,
    path: String,
    snapshot_id: i64,
    manifest_file: &ManifestFile,
    manifest: &Manifest,
    deleted_file_paths: &HashSet<&str>,
    removed_files: &mut Vec<DataFile>,
) -> Result<ManifestFile> {
    let output_file = table.file_io().new_output(&path)?;
    // Derive schema and partition spec from the manifest being rewritten itself, not the
    // table's current/default ones: if the table has since undergone schema or partition
    // evolution, stamping the current schema-id/partition-spec-id onto entries written under
    // an older one would misrepresent them and cause implementations that respect the
    // manifest's own schema-id (e.g. Java, PyIceberg) to misread them.
    let partition_spec = manifest.metadata().partition_spec().clone();
    let schema = manifest.metadata().schema().clone();

    // Preserve the original manifest's own encryption key when rewriting it, rather than
    // generating a new one, so the rewritten manifest stays decryptable the same way the
    // original was.
    let builder = match &manifest_file.key_metadata {
        Some(key_metadata_bytes) => {
            let key_metadata = crate::encryption::StandardKeyMetadata::decode(key_metadata_bytes)?;
            let encrypted_output =
                crate::encryption::EncryptedOutputFile::new(output_file, key_metadata);
            ManifestWriterBuilder::new_from_encrypted(
                encrypted_output,
                Some(snapshot_id),
                schema,
                partition_spec,
            )?
        }
        None => ManifestWriterBuilder::new(output_file, Some(snapshot_id), schema, partition_spec),
    };

    let mut writer = match table.metadata().format_version() {
        FormatVersion::V1 => builder.build_v1(),
        FormatVersion::V2 => match manifest_file.content {
            ManifestContentType::Data => builder.build_v2_data(),
            ManifestContentType::Deletes => builder.build_v2_deletes(),
        },
        FormatVersion::V3 => match manifest_file.content {
            ManifestContentType::Data => builder.build_v3_data(),
            ManifestContentType::Deletes => builder.build_v3_deletes(),
        },
    };

    for entry in manifest.entries() {
        if !entry.is_alive() {
            continue;
        }
        let entry: ManifestEntry = (**entry).clone();
        if deleted_file_paths.contains(entry.file_path()) {
            removed_files.push(entry.data_file().clone());
            let mut deleted = entry;
            deleted.snapshot_id = Some(snapshot_id);
            writer.add_deleted_entry(deleted)?;
        } else {
            writer.add_existing_entry(entry)?;
        }
    }

    writer.write_manifest_file().await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, MAIN_BRANCH, ManifestStatus,
        Operation, SnapshotRef, Struct,
    };
    use crate::table::Table;
    use crate::transaction::tests::make_v2_minimal_table;
    use crate::transaction::{ActionCommit, OverwriteAction, Transaction, TransactionAction};
    use crate::{TableRequirement, TableUpdate};

    async fn commit_once(action: &OverwriteAction, table: &Table) -> crate::Result<ActionCommit> {
        let mut state = action.new_state();
        action.commit(&mut state, table).await
    }

    fn test_data_file(path: &str, partition_spec_id: i32) -> crate::spec::DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(partition_spec_id)
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_empty_data_overwrite_action() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx.overwrite().add_data_files(vec![]);
        assert!(commit_once(&action, &table).await.is_err());
    }

    #[tokio::test]
    async fn test_overwrite_snapshot_properties() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let mut snapshot_properties = HashMap::new();
        snapshot_properties.insert("key".to_string(), "val".to_string());

        let data_file = test_data_file(
            "test/1.parquet",
            table.metadata().default_partition_spec_id(),
        );

        let action = tx
            .overwrite()
            .set_snapshot_properties(snapshot_properties)
            .add_data_files(vec![data_file]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            snapshot
        } else {
            unreachable!()
        };
        assert_eq!(
            new_snapshot
                .summary()
                .additional_properties
                .get("key")
                .unwrap(),
            "val"
        );
    }

    #[tokio::test]
    async fn test_overwrite_incompatible_partition_value() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/3.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::string("test"))]))
            .build()
            .unwrap();

        let action = tx.overwrite().add_data_files(vec![data_file]);
        assert!(commit_once(&action, &table).await.is_err());
    }

    #[tokio::test]
    async fn test_overwrite_basic() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let data_file = test_data_file(
            "test/3.parquet",
            table.metadata().default_partition_spec_id(),
        );

        let action = tx.overwrite().add_data_files(vec![data_file.clone()]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();

        assert!(
            matches!((&updates[0],&updates[1]), (TableUpdate::AddSnapshot { snapshot },TableUpdate::SetSnapshotRef { reference,ref_name }) if snapshot.snapshot_id() == reference.snapshot_id && ref_name == MAIN_BRANCH)
        );

        assert_eq!(
            vec![
                TableRequirement::UuidMatch {
                    uuid: table.metadata().uuid()
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: table.metadata().current_snapshot_id
                }
            ],
            requirements
        );

        let new_snapshot: SnapshotRef = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            SnapshotRef::new(snapshot.clone())
        } else {
            unreachable!()
        };
        assert_eq!(new_snapshot.summary().operation, Operation::Overwrite);

        let manifest_list = table
            .manifest_list_reader(&new_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(1, manifest_list.entries().len());
        assert_eq!(
            manifest_list.entries()[0].sequence_number,
            new_snapshot.sequence_number()
        );

        let manifest = table
            .manifest_reader()
            .read(&manifest_list.entries()[0])
            .await
            .unwrap();
        assert_eq!(1, manifest.entries().len());
        assert_eq!(
            new_snapshot.sequence_number(),
            manifest.entries()[0]
                .sequence_number()
                .expect("Inherit sequence number by load manifest")
        );
        assert_eq!(
            new_snapshot.snapshot_id(),
            manifest.entries()[0].snapshot_id().unwrap()
        );
        assert_eq!(data_file, *manifest.entries()[0].data_file());
    }

    #[tokio::test]
    async fn test_overwrite_assert_requirements_overrides_ref_snapshot_id_match() {
        let table = make_v2_minimal_table();

        let data_file = test_data_file(
            "test/override.parquet",
            table.metadata().default_partition_spec_id(),
        );

        // Deliberately different from the table's actual current snapshot id, to prove this
        // is what gets asserted, not what `SnapshotProducer` would derive on its own.
        let overridden_base = table
            .metadata()
            .current_snapshot_id()
            .map(|id| id + 1)
            .unwrap_or(1);

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file])
            .assert_requirements(vec![TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: Some(overridden_base),
            }]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let mut requirements = action_commit.take_requirements();
        requirements.extend(action_commit.take_unchecked_requirements());

        // Exactly one ref-snapshot-id requirement for `main`, and it's the override -- not
        // duplicated, and not the table's real current snapshot id.
        let ref_requirements: Vec<_> = requirements
            .iter()
            .filter(|r| matches!(r, TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == MAIN_BRANCH))
            .collect();
        assert_eq!(ref_requirements.len(), 1);
        assert_eq!(ref_requirements[0], &TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(overridden_base),
        });

        // The other auto-derived requirement is untouched.
        assert!(
            requirements
                .iter()
                .any(|r| matches!(r, TableRequirement::UuidMatch { uuid } if *uuid == table.metadata().uuid()))
        );
        assert_eq!(requirements.len(), 2);
    }

    #[tokio::test]
    async fn test_overwrite_assert_requirements_adds_new_requirement_kind() {
        let table = make_v2_minimal_table();

        let data_file = test_data_file(
            "test/extra.parquet",
            table.metadata().default_partition_spec_id(),
        );

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file])
            .assert_requirements(vec![TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: table.metadata().current_schema_id(),
            }]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let mut requirements = action_commit.take_requirements();
        requirements.extend(action_commit.take_unchecked_requirements());

        // Both auto-derived requirements are still present, plus the supplied one -- nothing
        // replaced, since `CurrentSchemaIdMatch` isn't one of the kinds this action derives.
        assert_eq!(requirements.len(), 3);
        assert!(
            requirements
                .iter()
                .any(|r| matches!(r, TableRequirement::UuidMatch { .. }))
        );
        assert!(requirements.iter().any(
            |r| matches!(r, TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == MAIN_BRANCH)
        ));
        assert!(requirements.iter().any(|r| matches!(
            r,
            TableRequirement::CurrentSchemaIdMatch { current_schema_id } if *current_schema_id == table.metadata().current_schema_id()
        )));
    }

    #[tokio::test]
    async fn test_overwrite_assert_requirements_accumulates_across_calls() {
        let table = make_v2_minimal_table();

        let data_file = test_data_file(
            "test/accumulate.parquet",
            table.metadata().default_partition_spec_id(),
        );

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file])
            .assert_requirements(vec![TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: table.metadata().current_schema_id(),
            }])
            .assert_requirements(vec![TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: table.metadata().last_column_id(),
            }]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let mut requirements = action_commit.take_requirements();
        requirements.extend(action_commit.take_unchecked_requirements());

        // Both calls' requirements survive, alongside the two auto-derived ones: 4 total.
        assert_eq!(requirements.len(), 4);
        assert!(
            requirements
                .iter()
                .any(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
        );
        assert!(
            requirements
                .iter()
                .any(|r| matches!(r, TableRequirement::LastAssignedFieldIdMatch { .. }))
        );
    }

    /// A pinned base must reach the catalog even when an earlier action in the same
    /// transaction derives a `RefSnapshotIdMatch` for `main` from the current table: the
    /// transaction keeps only one requirement per value, and the pinned one must be it.
    #[tokio::test]
    async fn test_assert_requirements_takes_precedence_over_earlier_action() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;
        use crate::{Catalog, ErrorKind};

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![test_data_file("test/base.parquet", spec_id)])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();
        let current = table.metadata().current_snapshot_id().unwrap();

        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![test_data_file("test/appended.parquet", spec_id)])
            .apply(tx)
            .unwrap();
        let tx = tx
            .overwrite()
            .add_data_files(vec![test_data_file("test/pinned.parquet", spec_id)])
            .assert_requirements(vec![TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: Some(current + 1),
            }])
            .apply(tx)
            .unwrap();

        let err = tx.commit(&catalog).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts, "{err}");

        // Nothing was committed: the table is still at the base snapshot.
        let reloaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), Some(current));
    }

    /// Two pins on the same value that disagree reach the catalog together, so the commit
    /// fails instead of silently keeping one of them.
    #[tokio::test]
    async fn test_conflicting_pins_are_all_sent() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;
        use crate::{Catalog, ErrorKind};

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();
        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![test_data_file("test/base.parquet", spec_id)])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();
        let current = table.metadata().current_snapshot_id().unwrap();
        let pin = |snapshot_id| TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: Some(snapshot_id),
        };

        // The first pin holds and the second does not.
        let tx = Transaction::new(&table);
        let tx = tx
            .overwrite()
            .add_data_files(vec![test_data_file("test/one.parquet", spec_id)])
            .assert_requirements(vec![pin(current)])
            .apply(tx)
            .unwrap();
        let tx = tx
            .overwrite()
            .add_data_files(vec![test_data_file("test/two.parquet", spec_id)])
            .assert_requirements(vec![pin(current + 1)])
            .apply(tx)
            .unwrap();

        let err = tx.commit(&catalog).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::CatalogCommitConflicts, "{err}");
        let reloaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), Some(current));
    }

    #[tokio::test]
    async fn test_overwrite_rejects_deleting_a_delete_file() {
        let table = make_v2_minimal_table();
        let delete_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("test/deletes.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();
        let action = Transaction::new(&table)
            .overwrite()
            .add_data_files(vec![test_data_file(
                "test/new.parquet",
                table.metadata().default_partition_spec_id(),
            )])
            .delete_data_files(vec![delete_file]);
        assert!(commit_once(&action, &table).await.is_err());
    }

    /// A file added twice is added once, as with `FastAppendAction`.
    #[tokio::test]
    async fn test_overwrite_dedupes_added_files() {
        let table = make_v2_minimal_table();
        let data_file = test_data_file(
            "test/twice.parquet",
            table.metadata().default_partition_spec_id(),
        );
        let action = Transaction::new(&table)
            .overwrite()
            .add_data_files(vec![data_file.clone()])
            .add_data_files(vec![data_file]);
        let mut action_commit = commit_once(&action, &table).await.unwrap();
        let updates = action_commit.take_updates();
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!()
        };
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-data-files")
                .map(String::as_str),
            Some("1")
        );
    }

    #[tokio::test]
    async fn test_overwrite_with_deleted_files() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        let original_file = test_data_file("test/original.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![original_file.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        assert_eq!(1, manifest_list.entries().len());

        let replacement_file = test_data_file("test/replacement.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![replacement_file.clone()])
            .delete_data_files(vec![original_file.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);

        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        assert_eq!(2, manifest_list.entries().len());

        let mut all_entries = vec![];
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                all_entries.push((entry.status(), entry.file_path().to_string()));
            }
        }

        assert!(
            all_entries
                .iter()
                .any(|(status, path)| *status == ManifestStatus::Deleted
                    && path == "test/original.parquet"),
            "Original file should be marked as Deleted, entries: {all_entries:?}",
        );

        assert!(
            all_entries
                .iter()
                .any(|(status, path)| *status == ManifestStatus::Added
                    && path == "test/replacement.parquet"),
            "Replacement file should be marked as Added, entries: {all_entries:?}",
        );

        // Verify snapshot summary reports the deleted file.
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("deleted-data-files")
                .map(|s| s.as_str()),
            Some("1")
        );
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("deleted-records")
                .map(|s| s.as_str()),
            Some("1")
        );

        // Step 3: Fast append after overwrite — delete-only manifest must survive.
        let appended_file = test_data_file("test/appended.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![appended_file.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        // 3 manifests: rewritten (deleted entry), overwrite added, fast_append added.
        assert_eq!(3, manifest_list.entries().len());

        let mut all_entries = vec![];
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                all_entries.push((entry.status(), entry.file_path().to_string()));
            }
        }

        // The deleted entry must still be present after fast_append.
        assert!(
            all_entries
                .iter()
                .any(|(status, path)| *status == ManifestStatus::Deleted
                    && path == "test/original.parquet"),
            "Deleted entry should survive fast_append, entries: {all_entries:?}",
        );
    }

    #[tokio::test]
    async fn test_overwrite_unaffected_manifest_passthrough() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        // Commit file A in its own manifest.
        let file_a = test_data_file("test/a.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![file_a.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Commit file B in a second manifest.
        let file_b = test_data_file("test/b.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![file_b.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Record the manifest paths before the overwrite.
        let pre_snapshot = table.metadata().current_snapshot().unwrap();
        let pre_manifest_list = table
            .manifest_list_reader(pre_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(2, pre_manifest_list.entries().len());

        // Find which manifest contains file B (the unaffected one).
        let mut manifest_b_path = None;
        for mf in pre_manifest_list.entries() {
            let manifest = table.manifest_reader().read(mf).await.unwrap();
            if manifest
                .entries()
                .iter()
                .any(|e| e.file_path() == "test/b.parquet")
            {
                manifest_b_path = Some(mf.manifest_path.clone());
            }
        }
        let manifest_b_path = manifest_b_path.expect("manifest for file B not found");

        // Overwrite: delete file A only, no adds (delete-only overwrite).
        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_a.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let post_snapshot = table.metadata().current_snapshot().unwrap();
        let post_manifest_list = table
            .manifest_list_reader(post_snapshot)
            .load()
            .await
            .unwrap();

        // Should still have 2 manifests: one rewritten (A deleted), one passed through (B unchanged).
        assert_eq!(
            2,
            post_manifest_list.entries().len(),
            "Expected 2 manifests after delete-only overwrite, got {}",
            post_manifest_list.entries().len()
        );

        // The manifest containing file B should be the same path (passthrough).
        let passthrough = post_manifest_list
            .entries()
            .iter()
            .find(|mf| mf.manifest_path == manifest_b_path);
        assert!(
            passthrough.is_some(),
            "Manifest for file B should be passed through unchanged, post manifests: {:?}",
            post_manifest_list
                .entries()
                .iter()
                .map(|e| &e.manifest_path)
                .collect::<Vec<_>>()
        );

        // File A should be marked deleted, file B should still be alive.
        let mut all_entries = vec![];
        for mf in post_manifest_list.entries() {
            let manifest = table.manifest_reader().read(mf).await.unwrap();
            for entry in manifest.entries() {
                all_entries.push((entry.status(), entry.file_path().to_string()));
            }
        }
        assert!(
            all_entries
                .iter()
                .any(|(s, p)| *s == ManifestStatus::Deleted && p == "test/a.parquet"),
            "File A should be Deleted, entries: {all_entries:?}"
        );
        assert!(
            all_entries
                .iter()
                .any(|(s, p)| *s != ManifestStatus::Deleted && p == "test/b.parquet"),
            "File B should still be alive, entries: {all_entries:?}"
        );
    }

    #[tokio::test]
    async fn test_delete_only_overwrite_summary() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        // Append 3 files.
        let file1 = test_data_file("test/f1.parquet", spec_id);
        let file2 = test_data_file("test/f2.parquet", spec_id);
        let file3 = test_data_file("test/f3.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action =
            tx.fast_append()
                .add_data_files(vec![file1.clone(), file2.clone(), file3.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Delete one file with a delete-only overwrite (no adds).
        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file1.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);

        let props = &snapshot.summary().additional_properties;

        // OverwriteAction always works from an explicit, exact file list, so a partial
        // (delete-only) overwrite must report exactly what was removed (1), not the
        // previous snapshot's total (3) -- `truncate_full_table()` returning `false`
        // for OverwriteOperation is what keeps `update_snapshot_summaries` from
        // overwriting these already-correct computed counts with "replace all"
        // semantics.
        assert_eq!(
            props.get("deleted-data-files").map(|s| s.as_str()),
            Some("1"),
            "Expected deleted-data-files=1 (only the explicitly deleted file), got: {props:?}"
        );

        // total-data-files should be 2 after deleting 1 of the 3 previously-appended files.
        assert_eq!(
            props.get("total-data-files").map(|s| s.as_str()),
            Some("2"),
            "Expected total-data-files=2 (3 appended - 1 deleted), got: {props:?}"
        );
    }

    #[tokio::test]
    async fn test_second_overwrite_does_not_resurrect_deleted_file() {
        use crate::memory::tests::new_memory_catalog;
        use crate::transaction::ApplyTransactionAction;
        use crate::transaction::tests::make_v3_minimal_table_in_catalog;

        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        // Append files A and B together so they land in the same manifest.
        let file_a = test_data_file("test/a.parquet", spec_id);
        let file_b = test_data_file("test/b.parquet", spec_id);
        let tx = Transaction::new(&table);
        let action = tx
            .fast_append()
            .add_data_files(vec![file_a.clone(), file_b.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // First overwrite: delete A. Rewrites the shared manifest: A -> Deleted, B ->
        // Existing (carried forward via add_existing_entry).
        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_a.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Second overwrite: delete B. This forces the *same* manifest (which already
        // holds A as a Deleted tombstone) to be rewritten again. A rewrite must never
        // turn A's tombstone into a live entry (add_existing_entry resets the status to
        // Existing). The rewrite drops it instead, as Java's manifest filter does: the
        // first overwrite's own manifest still records A's deletion.
        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_b.clone()]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        let mut all_entries = vec![];
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                all_entries.push((entry.status(), entry.file_path().to_string()));
            }
        }

        assert!(
            !all_entries.iter().any(
                |(status, path)| *status != ManifestStatus::Deleted && path == "test/a.parquet"
            ),
            "File A must not be resurrected by the second overwrite: {all_entries:?}",
        );
        assert!(
            all_entries.iter().any(
                |(status, path)| *status == ManifestStatus::Deleted && path == "test/b.parquet"
            ),
            "File B must be Deleted after being targeted by the second overwrite: {all_entries:?}",
        );
        // The summary counts only what this commit removed: B, not A again.
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("deleted-data-files")
                .map(String::as_str),
            Some("1")
        );
    }
}
