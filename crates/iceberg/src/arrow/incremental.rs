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

use std::pin::Pin;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::Schema as ArrowSchema;
use futures::channel::mpsc::channel;
use futures::stream::select;
use futures::{Stream, StreamExt, TryStreamExt};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ParquetRecordBatchStreamBuilder};

use crate::arrow::reader::{
    PRUNABLE_METADATA_FIELDS, ParquetReadOptions, process_record_batch_stream,
};
use crate::arrow::scan_metrics::ScanMetrics;
use crate::arrow::{ArrowReader, StreamsInto};
use crate::delete_vector::DeleteVector;
use crate::expr::Bind;
use crate::io::FileIO;
use crate::metadata_columns::{RESERVED_FIELD_ID_POS, RESERVED_FIELD_ID_ROW_ID, row_pos_field};
use crate::runtime::Runtime;
use crate::scan::ArrowRecordBatchStream;
use crate::scan::incremental::{
    AppendedFileScanTask, DeleteScanTask, EqualityDeleteScanTask, IncrementalFileScanTaskStreams,
};
use crate::{Error, ErrorKind, Result};

/// Default batch size for incremental delete operations.
const DEFAULT_BATCH_SIZE: usize = 1024;

/// The type of incremental batch: appended data or deleted records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrementalBatchType {
    /// Appended records.
    Append,
    /// Deleted records.
    Delete,
}

/// Inner stream type for [`CombinedIncrementalScanResult`].
pub type CombinedIncrementalBatchStream =
    Pin<Box<dyn Stream<Item = Result<(IncrementalBatchType, RecordBatch)>> + Send + 'static>>;

/// The stream of incremental Arrow `RecordBatch`es with batch type, together with scan metrics.
pub struct CombinedIncrementalScanResult {
    /// Combined stream of appended and deleted record batches, each tagged with its type.
    pub stream: CombinedIncrementalBatchStream,
    /// Metrics collected during the incremental scan (e.g. bytes read from storage).
    pub metrics: ScanMetrics,
}

/// Separate streams for appended and deleted record batches, together with scan metrics.
pub struct UnzippedIncrementalScanResult {
    /// Stream of appended record batches.
    pub appends: ArrowRecordBatchStream,
    /// Stream of deleted record batches.
    pub deletes: ArrowRecordBatchStream,
    /// Metrics collected during the incremental scan (e.g. bytes read from storage).
    pub metrics: ScanMetrics,
}

async fn process_incremental_append_task(
    task: AppendedFileScanTask,
    batch_size: Option<usize>,
    file_io: FileIO,
    parquet_read_options: ParquetReadOptions,
    scan_metrics: ScanMetrics,
    bloom_filter_enabled: bool,
    runtime: Runtime,
) -> Result<ArrowRecordBatchStream> {
    let AppendedFileScanTask {
        base,
        positional_deletes,
        equality_delete_predicate,
    } = task;

    let equality_delete_bound = equality_delete_predicate
        .map(|p| p.bind(base.schema.clone(), base.case_sensitive))
        .transpose()?;

    let project_pos = base.project_field_ids.contains(&RESERVED_FIELD_ID_POS);
    let project_row_id = base.project_field_ids.contains(&RESERVED_FIELD_ID_ROW_ID);
    // See the equivalent comment in `FileScanTaskReader::process` (pipeline.rs): the
    // RowNumber virtual column is also the per-row positional fallback `_row_id` synthesis
    // needs (`first_row_id + pos`), so request it whenever `_row_id` is synthesized -- not
    // just when `_pos` is itself projected.
    let need_row_number = project_row_id && base.first_row_id.is_some();

    // See the equivalent comment in `FileScanTaskReader::process` (pipeline.rs): a
    // projection with no data columns (only prunable metadata fields, or none at all)
    // needs the RowNumber virtual column so the row count survives the mask downgrade.
    let no_data_columns_projected = base
        .project_field_ids
        .iter()
        .all(|id| PRUNABLE_METADATA_FIELDS.contains(id));

    let mut virtual_columns = ArrowReader::build_virtual_columns(&base.project_field_ids);
    if (need_row_number || no_data_columns_projected) && !project_pos {
        virtual_columns.push(Arc::clone(row_pos_field()));
    }

    let (file_reader, arrow_metadata) = ArrowReader::open_parquet_file(
        &base.data_file_path,
        &file_io,
        base.file_size_in_bytes,
        parquet_read_options,
        Some(scan_metrics.bytes_read_counter()),
        base.key_metadata.as_deref(),
    )
    .await?;

    // Check if Parquet file has embedded field IDs.
    // Corresponds to Java's ParquetSchemaUtil.hasIds()
    let has_missing_field_ids = arrow_metadata
        .schema()
        .fields()
        .iter()
        .next()
        .is_some_and(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY).is_none());

    let arrow_metadata = ArrowReader::configure_arrow_reader_metadata(
        arrow_metadata,
        has_missing_field_ids,
        None, // name_mapping not yet supported in incremental scan
        &base.schema,
        virtual_columns,
    )?;

    let mut builder =
        ParquetRecordBatchStreamBuilder::new_with_metadata(file_reader, arrow_metadata);
    if let Some(batch_size) = batch_size {
        builder = builder.with_batch_size(batch_size);
    }

    let builder = ArrowReader::apply_parquet_filters(
        builder,
        base.start,
        base.length,
        &base.schema,
        base.partition_spec.as_deref(),
        base.partition.as_ref(),
        equality_delete_bound.as_ref(),
        positional_deletes.as_deref(),
        true, // row_group_filtering_enabled
        true, // row_selection_enabled
        bloom_filter_enabled,
        false, // use_predicate_projection: projection applied separately via build_projected_record_batch_stream
        has_missing_field_ids,
        &runtime,
    )
    .await?;

    ArrowReader::build_projected_record_batch_stream(
        builder,
        &base.project_field_ids,
        base.schema,
        has_missing_field_ids,
        &base.data_file_path,
        base.partition_spec,
        base.partition,
        base.first_row_id,
        base.data_sequence_number,
        base.unified_partition_type,
    )
}

/// Helper function to create a RecordBatch from a chunk of position values.
/// Creates a batch with file_path column first, then pos column (Int64).
fn create_delete_batch(
    schema: &Arc<ArrowSchema>,
    file_path: &str,
    chunk: Vec<u64>,
) -> Result<RecordBatch> {
    let num_rows = chunk.len();

    // Create file path array (repeated for each row)
    let file_array = arrow_array::StringArray::from(vec![file_path; num_rows]);

    // Create Int64 array for positions
    let pos_array = Int64Array::from_iter(chunk.iter().map(|&i| Some(i as i64)));

    RecordBatch::try_new(Arc::clone(schema), vec![
        Arc::new(file_array),
        Arc::new(pos_array),
    ])
    .map_err(|_| {
        Error::new(
            ErrorKind::Unexpected,
            "Failed to create RecordBatch for delete positions",
        )
    })
}

fn process_incremental_delete_task(
    file_path: String,
    delete_vector: DeleteVector,
    batch_size: Option<usize>,
) -> Result<ArrowRecordBatchStream> {
    let batch_size = batch_size.unwrap_or(DEFAULT_BATCH_SIZE);

    // Create schema with file_path column first, then pos (Int64)
    let schema = Arc::new(ArrowSchema::new(vec![
        Arc::clone(crate::metadata_columns::file_path_field()),
        Arc::clone(crate::metadata_columns::pos_field_arrow()),
    ]));

    let treemap = delete_vector.inner;

    let stream = futures::stream::iter(treemap)
        .chunks(batch_size)
        .map(move |chunk| create_delete_batch(&schema, &file_path, chunk));

    Ok(Box::pin(stream) as ArrowRecordBatchStream)
}

fn process_incremental_deleted_file_task(
    file_path: String,
    total_records: u64,
    batch_size: Option<usize>,
) -> Result<ArrowRecordBatchStream> {
    let batch_size = batch_size.unwrap_or(DEFAULT_BATCH_SIZE);

    // Create schema with file_path column first, then pos (Int64)
    let schema = Arc::new(ArrowSchema::new(vec![
        Arc::clone(crate::metadata_columns::file_path_field()),
        Arc::clone(crate::metadata_columns::pos_field_arrow()),
    ]));

    // Create a stream of position values from 0 to total_records-1 (0-indexed)
    let stream = futures::stream::iter(0..total_records)
        .chunks(batch_size)
        .map(move |chunk| create_delete_batch(&schema, &file_path, chunk));

    Ok(Box::pin(stream) as ArrowRecordBatchStream)
}

/// Process equality delete task by reading the data file with equality delete predicates applied
/// as a row filter, and emitting record batches containing matching row positions.
async fn process_equality_delete_task(
    task: EqualityDeleteScanTask,
    batch_size: Option<usize>,
    file_io: FileIO,
    parquet_read_options: ParquetReadOptions,
    scan_metrics: ScanMetrics,
    bloom_filter_enabled: bool,
    runtime: Runtime,
) -> Result<ArrowRecordBatchStream> {
    let file_path = task.data_file_path().to_string();

    // Create output schema with file_path column first, then pos (Int64)
    let output_schema = Arc::new(ArrowSchema::new(vec![
        Arc::clone(crate::metadata_columns::file_path_field()),
        Arc::clone(crate::metadata_columns::pos_field_arrow()),
    ]));

    let bound_predicate = task
        .combined_predicate
        .bind(task.schema_ref(), task.base.case_sensitive)?;

    let (file_reader, arrow_metadata) = ArrowReader::open_parquet_file(
        &task.base.data_file_path,
        &file_io,
        task.base.file_size_in_bytes,
        parquet_read_options,
        Some(scan_metrics.bytes_read_counter()),
        task.base.key_metadata.as_deref(),
    )
    .await?;

    // Check if Parquet file has embedded field IDs.
    // Corresponds to Java's ParquetSchemaUtil.hasIds()
    let has_missing_field_ids = arrow_metadata
        .schema()
        .fields()
        .iter()
        .next()
        .is_some_and(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY).is_none());

    let arrow_metadata = ArrowReader::configure_arrow_reader_metadata(
        arrow_metadata,
        has_missing_field_ids,
        None, // name_mapping not yet supported in incremental scan
        &task.base.schema,
        vec![Arc::clone(row_pos_field())],
    )?;

    let mut builder =
        ParquetRecordBatchStreamBuilder::new_with_metadata(file_reader, arrow_metadata);
    if let Some(batch_size) = batch_size {
        builder = builder.with_batch_size(batch_size);
    }

    let builder = ArrowReader::apply_parquet_filters(
        builder,
        task.base.start,
        task.base.length,
        &task.base.schema,
        task.base.partition_spec.as_deref(),
        task.base.partition.as_ref(),
        Some(&bound_predicate),
        None,  // no positional deletes for equality delete tasks
        true,  // row_group_filtering_enabled
        false, // row_selection_enabled
        bloom_filter_enabled,
        true, // use_predicate_projection: project to predicate columns only
        has_missing_field_ids,
        &runtime,
    )
    .await?;

    // Build the stream of filtered records
    let record_batch_stream = builder.build()?;

    // Extract positions from the _pos column and emit delete batches
    let output_schema_clone = output_schema.clone();
    let file_path_clone = file_path.clone();

    let stream = record_batch_stream
        .then(move |batch_result| {
            let schema = output_schema_clone.clone();
            let path = file_path_clone.clone();
            async move {
                match batch_result {
                    Ok(batch) => {
                        // Extract _pos column (last column due to virtual_columns).
                        // _pos is always non-null: it is a virtual column representing the
                        // physical row position, produced by the Parquet reader for every row.
                        let pos_col = batch
                            .column(batch.num_columns() - 1)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorKind::Unexpected,
                                    "Failed to extract _pos column from equality delete batch",
                                )
                            })?;

                        let num_rows = pos_col.len();
                        if num_rows == 0 {
                            return Ok(RecordBatch::new_empty(Arc::clone(&schema)));
                        }

                        // Reuse the Int64Array directly as the pos column.
                        // Build a matching file_path StringArray.
                        let file_array = Arc::new(arrow_array::StringArray::from(vec![
                            path.as_str(
                            );
                            num_rows
                        ]));
                        RecordBatch::try_new(Arc::clone(&schema), vec![
                            file_array,
                            Arc::clone(batch.column(batch.num_columns() - 1)),
                        ])
                        .map_err(|e| {
                            Error::new(
                                ErrorKind::Unexpected,
                                format!("Failed to create equality delete batch: {e}"),
                            )
                        })
                    }
                    Err(e) => Err(e.into()),
                }
            }
        })
        .boxed();

    Ok(Box::pin(stream) as ArrowRecordBatchStream)
}

impl StreamsInto<ArrowReader, CombinedIncrementalScanResult> for IncrementalFileScanTaskStreams {
    /// Takes separate streams of appended and deleted file scan tasks and reads all the files.
    /// Returns a [`CombinedIncrementalScanResult`] containing a combined stream of Arrow
    /// `RecordBatch`es and scan metrics.
    fn stream(self, reader: ArrowReader) -> Result<CombinedIncrementalScanResult> {
        let UnzippedIncrementalScanResult {
            appends,
            deletes,
            metrics,
        } = StreamsInto::<ArrowReader, UnzippedIncrementalScanResult>::stream(self, reader)?;

        let left = appends.map(|res| res.map(|batch| (IncrementalBatchType::Append, batch)));
        let right = deletes.map(|res| res.map(|batch| (IncrementalBatchType::Delete, batch)));

        Ok(CombinedIncrementalScanResult {
            stream: Box::pin(select(left, right)),
            metrics,
        })
    }
}

impl StreamsInto<ArrowReader, UnzippedIncrementalScanResult> for IncrementalFileScanTaskStreams {
    /// Takes separate streams of appended and deleted file scan tasks and reads all the files.
    /// Returns an [`UnzippedIncrementalScanResult`] containing separate streams of appended and
    /// deleted record batches together with scan metrics.
    fn stream(self, reader: ArrowReader) -> Result<UnzippedIncrementalScanResult> {
        let concurrency_limit_data_files = reader
            .options
            .data_file_concurrency_limit()
            .expect("reader construction sets concurrency")
            .max(1);
        let (appends_tx, appends_rx) = channel::<Result<RecordBatch>>(concurrency_limit_data_files);
        let (deletes_tx, deletes_rx) = channel::<Result<RecordBatch>>(concurrency_limit_data_files);

        let batch_size = reader.options.batch_size();
        let parquet_read_options = reader.options.parquet_options().clone();
        let bloom_filter_enabled = reader.options.bloom_filter_enabled();
        let scan_metrics = ScanMetrics::new();
        let runtime = reader.runtime.clone();

        let (append_stream, delete_stream) = self;

        // Process append tasks
        let file_io_append = reader.file_io.clone();
        let parquet_read_options_append = parquet_read_options.clone();
        let scan_metrics_append = scan_metrics.clone();
        let outer_runtime = runtime.clone();
        let rt = runtime.clone();
        outer_runtime.io().spawn(async move {
            let _ = append_stream
                .try_for_each_concurrent(concurrency_limit_data_files, |append_task| {
                    let file_io = file_io_append.clone();
                    let appends_tx = appends_tx.clone();
                    let scan_metrics = scan_metrics_append.clone();
                    let parquet_read_options = parquet_read_options_append.clone();
                    let rt = rt.clone();
                    let task_runtime = rt.clone();
                    async move {
                        // Inner spawn: each file's IO runs on its own tokio task for true
                        // parallelism. Awaiting it keeps the concurrency slot occupied until
                        // the file is fully read, matching the full-scan reader pattern.
                        let _ = rt
                            .cpu()
                            .spawn(async move {
                                let should_load_page_index =
                                    append_task.equality_delete_predicate.is_some()
                                        || append_task.positional_deletes.is_some();
                                let append_read_options = parquet_read_options
                                    .clone()
                                    .with_preload_page_index(should_load_page_index);
                                let record_batch_stream = process_incremental_append_task(
                                    append_task,
                                    batch_size,
                                    file_io,
                                    append_read_options,
                                    scan_metrics,
                                    bloom_filter_enabled,
                                    task_runtime,
                                )
                                .await;

                                process_record_batch_stream(
                                    record_batch_stream,
                                    appends_tx,
                                    "failed to read appended record batch",
                                )
                                .await;
                            })
                            .await;

                        Ok(())
                    }
                })
                .await;
        });

        // Process delete tasks
        let file_io_delete = reader.file_io.clone();
        let parquet_read_options_delete = parquet_read_options.clone();
        let scan_metrics_delete = scan_metrics.clone();
        let outer_runtime = runtime.clone();
        let rt = runtime.clone();
        outer_runtime.io().spawn(async move {
            let _ = delete_stream
                .try_for_each_concurrent(concurrency_limit_data_files, |delete_task| {
                    let deletes_tx = deletes_tx.clone();
                    let file_io = file_io_delete.clone();
                    let scan_metrics = scan_metrics_delete.clone();
                    let parquet_read_options = parquet_read_options_delete.clone();
                    let rt = rt.clone();
                    let task_runtime = rt.clone();
                    async move {
                        // Inner spawn: same pattern as full-scan reader — spawn for parallelism,
                        // await to keep the concurrency slot occupied until the task completes.
                        let _ = rt
                            .cpu()
                            .spawn(async move {
                                match delete_task {
                                    DeleteScanTask::DeletedFile(deleted_file_task) => {
                                        let file_path =
                                            deleted_file_task.data_file_path().to_string();
                                        let total_records =
                                            deleted_file_task.base.record_count.unwrap_or(0);

                                        let record_batch_stream =
                                            process_incremental_deleted_file_task(
                                                file_path,
                                                total_records,
                                                batch_size,
                                            );

                                        process_record_batch_stream(
                                            record_batch_stream,
                                            deletes_tx,
                                            "failed to read deleted file record batch",
                                        )
                                        .await;
                                    }
                                    DeleteScanTask::PositionalDeletes(file_path, delete_vector) => {
                                        let record_batch_stream = process_incremental_delete_task(
                                            file_path,
                                            delete_vector,
                                            batch_size,
                                        );

                                        process_record_batch_stream(
                                            record_batch_stream,
                                            deletes_tx,
                                            "failed to read deleted record batch",
                                        )
                                        .await;
                                    }
                                    DeleteScanTask::EqualityDeletes(equality_delete_task) => {
                                        // equality delete tasks always need the page index: we always have a predicate
                                        let eq_read_options = parquet_read_options
                                            .clone()
                                            .with_preload_page_index(true);
                                        let record_batch_stream = process_equality_delete_task(
                                            equality_delete_task,
                                            batch_size,
                                            file_io.clone(),
                                            eq_read_options,
                                            scan_metrics,
                                            bloom_filter_enabled,
                                            task_runtime,
                                        )
                                        .await;

                                        process_record_batch_stream(
                                            record_batch_stream,
                                            deletes_tx,
                                            "failed to read equality delete record batch",
                                        )
                                        .await;
                                    }
                                }
                            })
                            .await;

                        Ok(())
                    }
                })
                .await;
        });

        Ok(UnzippedIncrementalScanResult {
            appends: Box::pin(appends_rx) as ArrowRecordBatchStream,
            deletes: Box::pin(deletes_rx) as ArrowRecordBatchStream,
            metrics: scan_metrics,
        })
    }
}
