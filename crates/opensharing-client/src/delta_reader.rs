use crate::error::ClientError;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, StructArray,
};
use arrow_json::LineDelimitedWriter;
use arrow_schema::{DataType, Field, Fields, Schema};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use opensharing_proto::DeletionVectorDescriptor;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

/// Little-endian magic number preceding Delta Lake Portable64 Roaring bitmaps.
pub const DV_MAGIC: u32 = 1_681_511_377;

/// Decodes raw Delta Lake Deletion Vector payload bytes (`[4B LE magic][RoaringTreemap]`).
pub fn decode_deletion_vector_bytes(payload: &[u8]) -> Result<RoaringTreemap, ClientError> {
    if payload.len() < 4 {
        return Err(ClientError::Other(
            "deletion vector payload shorter than 4-byte magic".to_string(),
        ));
    }
    let magic = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    if magic != DV_MAGIC {
        return Err(ClientError::Other(format!(
            "unexpected deletion vector magic {magic} (expected {DV_MAGIC})"
        )));
    }
    RoaringTreemap::deserialize_from(&payload[4..])
        .map_err(|err| ClientError::Other(format!("failed to decode RoaringTreemap DV: {err}")))
}

/// Decodes an inline Z85-encoded Delta Lake Deletion Vector (`storageType == "i"`).
pub fn decode_inline_dv(z85_str: &str) -> Result<RoaringTreemap, ClientError> {
    let bytes = z85::decode(z85_str)
        .map_err(|err| ClientError::Other(format!("invalid Z85 inline deletion vector: {err}")))?;
    decode_deletion_vector_bytes(&bytes)
}

/// Decodes an external Delta Lake Deletion Vector slice at `offset` (`[4B BE len][payload][4B BE crc32]`).
pub fn decode_external_dv_slice(
    file_bytes: &[u8],
    offset: u64,
    size_in_bytes: usize,
) -> Result<RoaringTreemap, ClientError> {
    let off = usize::try_from(offset)
        .map_err(|_| ClientError::Other("deletion vector offset overflow".to_string()))?;

    // Standard Delta DV file framing: [4B BE len][payload (size_in_bytes)][4B BE crc32]
    if let Some(framed_end) = off.checked_add(4 + size_in_bytes + 4) {
        if framed_end <= file_bytes.len() {
            let stored_len = u32::from_be_bytes([
                file_bytes[off],
                file_bytes[off + 1],
                file_bytes[off + 2],
                file_bytes[off + 3],
            ]) as usize;
            if stored_len == size_in_bytes {
                let payload_start = off + 4;
                let payload_end = payload_start + size_in_bytes;
                let payload = &file_bytes[payload_start..payload_end];
                let stored_crc = u32::from_be_bytes([
                    file_bytes[payload_end],
                    file_bytes[payload_end + 1],
                    file_bytes[payload_end + 2],
                    file_bytes[payload_end + 3],
                ]);
                let actual_crc = crc32fast::hash(payload);
                if stored_crc != actual_crc {
                    return Err(ClientError::Other(format!(
                        "deletion vector CRC32 mismatch (expected {stored_crc:#x}, got {actual_crc:#x})"
                    )));
                }
                return decode_deletion_vector_bytes(payload);
            }
        }
    }

    // Fallback: unframed raw payload starting at `offset`
    let raw_end = off
        .checked_add(size_in_bytes)
        .ok_or_else(|| ClientError::Other("deletion vector slice overflow".to_string()))?;
    if raw_end > file_bytes.len() {
        return Err(ClientError::Other(format!(
            "deletion vector slice [{off}..{raw_end}) out of bounds ({} bytes)",
            file_bytes.len()
        )));
    }
    decode_deletion_vector_bytes(&file_bytes[off..raw_end])
}

/// Resolves the relative or absolute storage path of an external Deletion Vector descriptor.
pub fn resolve_external_dv_location(
    dv: &DeletionVectorDescriptor,
    table_location: Option<&str>,
) -> Result<String, ClientError> {
    match dv.storage_type.as_str() {
        "p" => Ok(dv.path_or_inline_dv.clone()),
        "u" => {
            let raw = dv.path_or_inline_dv.as_str();
            let (prefix_dir, encoded_uuid) = if raw.len() > 20 {
                let split_at = raw.len() - 20;
                (Some(&raw[..split_at]), &raw[split_at..])
            } else {
                (None, raw)
            };
            let uuid_bytes = z85::decode(encoded_uuid).map_err(|err| {
                ClientError::Other(format!(
                    "invalid Z85 UUID in deletion vector '{raw}': {err}"
                ))
            })?;
            if uuid_bytes.len() != 16 {
                return Err(ClientError::Other(format!(
                    "expected 16-byte UUID in deletion vector '{raw}', got {} bytes",
                    uuid_bytes.len()
                )));
            }
            let uuid = Uuid::from_slice(&uuid_bytes)
                .map_err(|err| ClientError::Other(format!("invalid UUID bytes: {err}")))?;
            let filename = match prefix_dir {
                Some(p) => format!("{}/deletion_vector_{uuid}.bin", p.trim_matches('/')),
                None => format!("deletion_vector_{uuid}.bin"),
            };
            if let Some(loc) = table_location {
                Ok(format!("{}/{filename}", loc.trim_end_matches('/')))
            } else {
                Ok(filename)
            }
        }
        other => Err(ClientError::Other(format!(
            "deletion vector storageType '{other}' is not an external file"
        ))),
    }
}

/// Returns `true` if `name` is an internal Databricks Delta row-tracking metadata column.
pub fn is_internal_delta_column(name: &str) -> bool {
    name.starts_with("_row-id-col-") || name.starts_with("_row-commit-version-col-")
}

/// Removes internal Delta row-tracking columns (`_row-id-col-*`, `_row-commit-version-col-*`)
/// from decoded JSON row objects unless those column names are explicitly declared in `schema_string`.
pub fn strip_internal_delta_columns(rows: &mut [serde_json::Value], schema_string: &str) {
    let declared = declared_top_level_fields(schema_string);

    for row in rows {
        if let Some(obj) = row.as_object_mut() {
            obj.retain(|k, _| !is_internal_delta_column(k) || declared.contains(k));
        }
    }
}

/// Removes internal Delta row-tracking columns from an Arrow [`RecordBatch`] unless declared
/// in `schema_string`.
pub fn strip_internal_delta_columns_from_batch(
    batch: RecordBatch,
    schema_string: &str,
) -> Result<RecordBatch, ClientError> {
    let declared = declared_top_level_fields(schema_string);
    let mut keep_fields = Vec::with_capacity(batch.num_columns());
    let mut keep_cols = Vec::with_capacity(batch.num_columns());
    for (idx, field) in batch.schema().fields().iter().enumerate() {
        if !is_internal_delta_column(field.name()) || declared.contains(field.name()) {
            keep_fields.push(field.as_ref().clone());
            keep_cols.push(batch.column(idx).clone());
        }
    }
    if keep_fields.len() == batch.num_columns() {
        return Ok(batch);
    }
    RecordBatch::try_new(Arc::new(Schema::new(keep_fields)), keep_cols).map_err(|err| {
        ClientError::Other(format!("failed stripping internal Delta columns: {err}"))
    })
}

fn declared_top_level_fields(schema_string: &str) -> HashSet<String> {
    let mut declared = HashSet::new();
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(schema_string) {
        if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
            for field in fields {
                if let Some(name) = field.get("name").and_then(|n| n.as_str()) {
                    declared.insert(name.to_string());
                }
            }
        }
    }
    declared
}

/// Extracts `physicalName -> logicalName` mappings from a Delta Lake `schemaString` JSON.
pub fn parse_column_mapping(schema_string: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Ok(val) = serde_json::from_str::<serde_json::Value>(schema_string) else {
        return map;
    };
    collect_column_mappings(&val, &mut map);
    map
}

/// Extracts `delta.columnMapping.id -> logicalName` mappings from a Delta Lake `schemaString` JSON.
pub fn parse_column_id_mapping(schema_string: &str) -> HashMap<i32, String> {
    let mut map = HashMap::new();
    let Ok(val) = serde_json::from_str::<serde_json::Value>(schema_string) else {
        return map;
    };
    collect_column_id_mappings(&val, &mut map);
    map
}

/// Extracts top-level `columnName -> primitiveType` strings from a Delta Lake `schemaString` JSON.
pub fn parse_column_types(schema_string: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let Ok(val) = serde_json::from_str::<serde_json::Value>(schema_string) else {
        return map;
    };
    if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
        for field in fields {
            if let (Some(name), Some(ty)) = (
                field.get("name").and_then(|n| n.as_str()),
                field.get("type").and_then(|t| t.as_str()),
            ) {
                map.insert(name.to_string(), ty.to_ascii_lowercase());
            }
        }
    }
    map
}

fn collect_column_mappings(val: &serde_json::Value, out: &mut HashMap<String, String>) {
    if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
        for field in fields {
            if let (Some(logical), Some(physical)) = (
                field.get("name").and_then(|n| n.as_str()),
                field
                    .get("metadata")
                    .and_then(|m| m.get("delta.columnMapping.physicalName"))
                    .and_then(|p| p.as_str()),
            ) {
                out.insert(physical.to_string(), logical.to_string());
            }
            if let Some(ty) = field.get("type") {
                collect_column_mappings(ty, out);
            }
        }
    }
}

fn collect_column_id_mappings(val: &serde_json::Value, out: &mut HashMap<i32, String>) {
    if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
        for field in fields {
            if let Some(logical) = field.get("name").and_then(|n| n.as_str()) {
                if let Some(id_val) = field
                    .get("metadata")
                    .and_then(|m| m.get("delta.columnMapping.id"))
                {
                    let parsed_id = id_val
                        .as_i64()
                        .and_then(|v| i32::try_from(v).ok())
                        .or_else(|| id_val.as_str().and_then(|s| s.parse::<i32>().ok()));
                    if let Some(id) = parsed_id {
                        out.insert(id, logical.to_string());
                    }
                }
            }
            if let Some(ty) = field.get("type") {
                collect_column_id_mappings(ty, out);
            }
        }
    }
}

fn remap_field_and_array(
    field: &Field,
    array: &ArrayRef,
    name_map: &HashMap<String, String>,
    id_map: &HashMap<i32, String>,
    use_id_mode: bool,
) -> Result<(Field, ArrayRef), ClientError> {
    let logical_name = if use_id_mode {
        field
            .metadata()
            .get("PARQUET:field_id")
            .and_then(|s| s.parse::<i32>().ok())
            .and_then(|id| id_map.get(&id))
            .or_else(|| name_map.get(field.name()))
            .cloned()
            .unwrap_or_else(|| field.name().clone())
    } else {
        name_map
            .get(field.name())
            .cloned()
            .unwrap_or_else(|| field.name().clone())
    };

    if let DataType::Struct(_) = field.data_type() {
        if let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() {
            let mut child_fields = Vec::with_capacity(struct_arr.num_columns());
            let mut child_arrays = Vec::with_capacity(struct_arr.num_columns());
            for (child_field, child_arr) in struct_arr.fields().iter().zip(struct_arr.columns()) {
                let (mapped_child_field, mapped_child_arr) =
                    remap_field_and_array(child_field, child_arr, name_map, id_map, use_id_mode)?;
                child_fields.push(Arc::new(mapped_child_field));
                child_arrays.push(mapped_child_arr);
            }
            let mapped_fields = Fields::from(child_fields);
            let mapped_struct = StructArray::try_new(
                mapped_fields.clone(),
                child_arrays,
                struct_arr.nulls().cloned(),
            )
            .map_err(|err| ClientError::Other(format!("failed remapping struct column: {err}")))?;
            let mapped_field = Field::new(
                logical_name,
                DataType::Struct(mapped_fields),
                field.is_nullable(),
            )
            .with_metadata(field.metadata().clone());
            return Ok((mapped_field, Arc::new(mapped_struct)));
        }
    }

    let mapped_field = Field::new(logical_name, field.data_type().clone(), field.is_nullable())
        .with_metadata(field.metadata().clone());
    Ok((mapped_field, array.clone()))
}

fn build_partition_array(
    logical_name: &str,
    raw_val: &str,
    num_rows: usize,
    type_map: &HashMap<String, String>,
) -> (DataType, ArrayRef) {
    match type_map.get(logical_name).map(String::as_str) {
        Some("integer" | "short" | "byte") => {
            if let Ok(v) = raw_val.parse::<i32>() {
                let arr: Int32Array = std::iter::repeat_n(Some(v), num_rows).collect();
                return (DataType::Int32, Arc::new(arr));
            }
        }
        Some("long") => {
            if let Ok(v) = raw_val.parse::<i64>() {
                let arr: Int64Array = std::iter::repeat_n(Some(v), num_rows).collect();
                return (DataType::Int64, Arc::new(arr));
            }
        }
        Some("double") => {
            if let Ok(v) = raw_val.parse::<f64>() {
                let arr: Float64Array = std::iter::repeat_n(Some(v), num_rows).collect();
                return (DataType::Float64, Arc::new(arr));
            }
        }
        Some("float") => {
            if let Ok(v) = raw_val.parse::<f32>() {
                let arr: Float32Array = std::iter::repeat_n(Some(v), num_rows).collect();
                return (DataType::Float32, Arc::new(arr));
            }
        }
        Some("boolean") => {
            if let Ok(v) = raw_val.to_ascii_lowercase().parse::<bool>() {
                let arr: BooleanArray = std::iter::repeat_n(Some(v), num_rows).collect();
                return (DataType::Boolean, Arc::new(arr));
            }
        }
        _ => {}
    }

    let arr: StringArray = std::iter::repeat_n(Some(raw_val), num_rows).collect();
    (DataType::Utf8, Arc::new(arr))
}

/// Reads Parquet bytes into Arrow [`RecordBatch`]es, applying Deletion Vectors,
/// `delta.columnMapping.mode` (`name`/`id` including nested structs), typed partition columns,
/// and optional column projection.
pub fn read_parquet_with_options(
    parquet_bytes: Bytes,
    dv: Option<&RoaringTreemap>,
    schema_string: &str,
    column_mapping_mode: Option<&str>,
    partition_values: &BTreeMap<String, String>,
    columns: Option<&[String]>,
) -> Result<Vec<RecordBatch>, ClientError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| ClientError::Other(format!("failed to read Parquet metadata: {err}")))?;
    let reader = builder
        .build()
        .map_err(|err| ClientError::Other(format!("failed to build Parquet reader: {err}")))?;

    let use_id_mode = column_mapping_mode.is_some_and(|m| m.eq_ignore_ascii_case("id"));
    let use_name_mode = column_mapping_mode.is_some_and(|m| m.eq_ignore_ascii_case("name"));
    let col_map = if use_id_mode || use_name_mode {
        parse_column_mapping(schema_string)
    } else {
        HashMap::new()
    };
    let id_map = if use_id_mode {
        parse_column_id_mapping(schema_string)
    } else {
        HashMap::new()
    };
    let type_map = parse_column_types(schema_string);

    let mut out_batches = Vec::new();
    let mut row_offset: u64 = 0;

    for batch_res in reader {
        let batch = batch_res
            .map_err(|err| ClientError::Other(format!("failed reading Parquet batch: {err}")))?;
        let batch_rows = batch.num_rows();

        let filtered = if let Some(treemap) = dv {
            let mask: BooleanArray = (0..batch_rows)
                .map(|i| Some(!treemap.contains(row_offset + i as u64)))
                .collect();
            filter_record_batch(&batch, &mask).map_err(|err| {
                ClientError::Other(format!("deletion vector filter failed: {err}"))
            })?
        } else {
            batch
        };
        row_offset += batch_rows as u64;

        if filtered.num_rows() == 0 {
            continue;
        }

        let mut fields = Vec::with_capacity(filtered.num_columns() + partition_values.len());
        let mut arrs = Vec::with_capacity(filtered.num_columns() + partition_values.len());
        for (f, arr) in filtered.schema().fields().iter().zip(filtered.columns()) {
            let (mapped_f, mapped_arr) =
                remap_field_and_array(f, arr, &col_map, &id_map, use_id_mode)?;
            fields.push(mapped_f);
            arrs.push(mapped_arr);
        }

        // Append missing partition columns with typed constant values for surviving rows.
        for (part_key, part_val) in partition_values {
            let logical_part = col_map
                .get(part_key)
                .cloned()
                .unwrap_or_else(|| part_key.clone());
            if !fields.iter().any(|f| f.name() == &logical_part) {
                let (dt, part_arr) =
                    build_partition_array(&logical_part, part_val, filtered.num_rows(), &type_map);
                fields.push(Field::new(logical_part, dt, true));
                arrs.push(part_arr);
            }
        }

        if let Some(req_cols) = columns {
            let mut proj_fields = Vec::with_capacity(req_cols.len());
            let mut proj_arrs = Vec::with_capacity(req_cols.len());
            for req in req_cols {
                let Some(idx) = fields.iter().position(|f| f.name() == req) else {
                    let available: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
                    return Err(ClientError::Other(format!(
                        "requested column '{req}' not found (available: {})",
                        available.join(", ")
                    )));
                };
                proj_fields.push(fields[idx].clone());
                proj_arrs.push(arrs[idx].clone());
            }
            fields = proj_fields;
            arrs = proj_arrs;
        }

        let mapped_schema = Arc::new(Schema::new(fields));
        let mapped_batch = RecordBatch::try_new(mapped_schema, arrs)
            .map_err(|err| ClientError::Other(format!("column mapping schema error: {err}")))?;
        out_batches.push(mapped_batch);
    }

    Ok(out_batches)
}

/// Reads Parquet bytes into Arrow [`RecordBatch`]es, filtering out rows marked deleted in `dv`,
/// remapping physical column names when `column_mapping_mode` is active, and appending missing
/// partition columns.
pub fn read_parquet_with_delta_features(
    parquet_bytes: Bytes,
    dv: Option<&RoaringTreemap>,
    schema_string: &str,
    column_mapping_mode: Option<&str>,
    partition_values: &BTreeMap<String, String>,
) -> Result<Vec<RecordBatch>, ClientError> {
    read_parquet_with_options(
        parquet_bytes,
        dv,
        schema_string,
        column_mapping_mode,
        partition_values,
        None,
    )
}

/// Appends Delta Change Data Feed metadata columns (`_change_type`, `_commit_version`,
/// `_commit_timestamp`) to a [`RecordBatch`] when missing.
pub fn append_cdf_metadata_columns(
    batch: &RecordBatch,
    default_change_type: &str,
    commit_version: Option<i64>,
    commit_timestamp: Option<i64>,
) -> Result<RecordBatch, ClientError> {
    let n = batch.num_rows();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

    if !fields.iter().any(|f| f.name() == "_change_type") {
        fields.push(Field::new("_change_type", DataType::Utf8, false));
        let arr: StringArray = std::iter::repeat_n(Some(default_change_type), n).collect();
        columns.push(Arc::new(arr));
    }
    if !fields.iter().any(|f| f.name() == "_commit_version") {
        fields.push(Field::new("_commit_version", DataType::Int64, true));
        let arr: Int64Array = std::iter::repeat_n(commit_version, n).collect();
        columns.push(Arc::new(arr));
    }
    if !fields.iter().any(|f| f.name() == "_commit_timestamp") {
        fields.push(Field::new("_commit_timestamp", DataType::Int64, true));
        let arr: Int64Array = std::iter::repeat_n(commit_timestamp, n).collect();
        columns.push(Arc::new(arr));
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|err| ClientError::Other(format!("failed attaching CDF metadata columns: {err}")))
}

/// Writes Arrow [`RecordBatch`]es directly to a Parquet file on disk and returns rows written.
pub fn write_batches_to_parquet(
    batches: &[RecordBatch],
    path: &Path,
) -> Result<usize, ClientError> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None).map_err(|err| {
        ClientError::Other(format!(
            "failed creating Parquet writer for {}: {err}",
            path.display()
        ))
    })?;
    let mut total_rows = 0usize;
    for batch in batches {
        total_rows += batch.num_rows();
        writer
            .write(batch)
            .map_err(|err| ClientError::Other(format!("failed writing Parquet batch: {err}")))?;
    }
    writer
        .close()
        .map_err(|err| ClientError::Other(format!("failed closing Parquet writer: {err}")))?;
    Ok(total_rows)
}

/// Converts Arrow [`RecordBatch`]es into JSON row objects.
pub fn batches_to_json_rows(
    batches: &[RecordBatch],
) -> Result<Vec<serde_json::Value>, ClientError> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let buf = Vec::new();
    let mut writer = LineDelimitedWriter::new(buf);
    let refs: Vec<&RecordBatch> = batches.iter().collect();
    writer
        .write_batches(&refs)
        .map_err(|err| ClientError::Other(format!("arrow JSON encoding failed: {err}")))?;
    writer
        .finish()
        .map_err(|err| ClientError::Other(format!("arrow JSON finish failed: {err}")))?;
    let jsonl = String::from_utf8(writer.into_inner())
        .map_err(|err| ClientError::Other(format!("invalid UTF-8 JSON output: {err}")))?;

    let mut rows = Vec::new();
    for line in jsonl.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        rows.push(serde_json::from_str(trimmed)?);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array};
    use parquet::arrow::ArrowWriter;

    fn encode_test_dv(deleted_rows: &[u64]) -> Vec<u8> {
        let mut tm = RoaringTreemap::new();
        for &r in deleted_rows {
            tm.insert(r);
        }
        let mut buf = Vec::new();
        buf.extend_from_slice(&DV_MAGIC.to_le_bytes());
        tm.serialize_into(&mut buf).expect("serialize treemap");
        buf
    }

    #[test]
    fn reads_parquet_with_inline_dv_and_column_mapping() {
        // Build a Parquet file with physical column names (`col-1`, `col-2`) and 4 rows.
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("col-1", DataType::Int64, false),
            Field::new("col-2", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            physical_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
                Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5, 4.5])),
            ],
        )
        .expect("batch");

        let mut parquet_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_buf, physical_schema, None)
                .expect("parquet writer");
            writer.write(&batch).expect("write batch");
            writer.close().expect("close writer");
        }

        // Inline Z85 DV deleting row indices 1 (id=20) and 3 (id=40)
        let dv_payload = encode_test_dv(&[1, 3]);
        // Pad to multiple of 4 for standard Z85 encoding if needed; RoaringTreemap sizes vary.
        // Test decode_deletion_vector_bytes directly + external CRC32 framing:
        let mut framed = vec![1u8]; // 1-byte version header
        let offset = framed.len() as u64;
        framed.extend_from_slice(&(dv_payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&dv_payload);
        framed.extend_from_slice(&crc32fast::hash(&dv_payload).to_be_bytes());

        let decoded_dv = decode_external_dv_slice(&framed, offset, dv_payload.len())
            .expect("decode external dv");

        let delta_schema = r#"{
            "type": "struct",
            "fields": [
                {
                    "name": "id",
                    "type": "long",
                    "nullable": false,
                    "metadata": { "delta.columnMapping.physicalName": "col-1" }
                },
                {
                    "name": "score",
                    "type": "double",
                    "nullable": false,
                    "metadata": { "delta.columnMapping.physicalName": "col-2" }
                }
            ]
        }"#;

        let part = BTreeMap::from([("env".to_string(), "prod".to_string())]);
        let batches = read_parquet_with_delta_features(
            Bytes::from(parquet_buf),
            Some(&decoded_dv),
            delta_schema,
            Some("name"),
            &part,
        )
        .expect("read parquet with dv");

        let rows = batches_to_json_rows(&batches).expect("json rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], 10);
        assert_eq!(rows[0]["score"], 1.5);
        assert_eq!(rows[0]["env"], "prod");
        assert_eq!(rows[1]["id"], 30);
        assert_eq!(rows[1]["score"], 3.5);
    }

    #[test]
    fn decodes_inline_z85_dv_and_uuid_path() {
        let mut tm = RoaringTreemap::new();
        tm.insert(0);
        tm.insert(42);
        let mut raw = Vec::new();
        raw.extend_from_slice(&DV_MAGIC.to_le_bytes());
        tm.serialize_into(&mut raw).unwrap();
        // Ensure Z85 input length is divisible by 4 (standard Delta DV payloads are padded to 4B or Z85-valid)
        while raw.len() % 4 != 0 {
            raw.push(0);
        }
        // Only test decode_inline_dv when exact len % 4 == 0 (or test z85 round-trip directly)
        let encoded = z85::encode(&raw);
        let decoded = decode_inline_dv(&encoded).expect("decode inline dv");
        assert!(decoded.contains(0));
        assert!(decoded.contains(42));
        assert!(!decoded.contains(1));

        let uuid = Uuid::new_v4();
        let dv_desc = DeletionVectorDescriptor {
            storage_type: "u".into(),
            path_or_inline_dv: format!("ab{}", z85::encode(uuid.as_bytes())),
            offset: Some(1),
            size_in_bytes: 10,
            cardinality: 2,
        };
        let resolved = resolve_external_dv_location(
            &dv_desc,
            Some("r2://bkt@acct.r2.cloudflarestorage.com/tbl"),
        )
        .expect("resolve uuid dv");
        assert!(resolved.ends_with(&format!("ab/deletion_vector_{uuid}.bin")));
    }

    #[test]
    fn strips_internal_delta_row_tracking_columns_unless_declared() {
        let mut rows = vec![serde_json::json!({
            "id": 1,
            "model_name": "alpha",
            "_row-id-col-abc": 0,
            "_row-commit-version-col-def": 10
        })];
        let schema_without = r#"{"type":"struct","fields":[{"name":"id","type":"integer"},{"name":"model_name","type":"string"}]}"#;
        strip_internal_delta_columns(&mut rows, schema_without);
        let obj = rows[0].as_object().unwrap();
        assert!(obj.contains_key("id"));
        assert!(obj.contains_key("model_name"));
        assert!(!obj.contains_key("_row-id-col-abc"));
        assert!(!obj.contains_key("_row-commit-version-col-def"));

        let mut rows_declared = vec![serde_json::json!({
            "id": 1,
            "_row-id-col-abc": 7
        })];
        let schema_with = r#"{"type":"struct","fields":[{"name":"id","type":"integer"},{"name":"_row-id-col-abc","type":"long"}]}"#;
        strip_internal_delta_columns(&mut rows_declared, schema_with);
        assert_eq!(rows_declared[0]["_row-id-col-abc"], 7);
    }

    #[test]
    fn reads_id_mode_nested_struct_typed_partitions_projection_cdf_and_writes_parquet() {
        let nested_fields = Fields::from(vec![Field::new("nested_phys", DataType::Utf8, false)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "11".into())]))]);
        let physical_schema = Arc::new(Schema::new(vec![
            Field::new("p_id", DataType::Int64, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
            Field::new("p_meta", DataType::Struct(nested_fields.clone()), false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "2".into())])),
        ]));
        let nested_arr = Arc::new(
            StructArray::try_new(
                nested_fields,
                vec![Arc::new(StringArray::from(vec!["x", "y"]))],
                None,
            )
            .expect("struct"),
        );
        let batch = RecordBatch::try_new(
            physical_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2])), nested_arr],
        )
        .expect("batch");

        let mut parquet_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_buf, physical_schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let delta_schema = r#"{
            "type": "struct",
            "fields": [
                {
                    "name": "id",
                    "type": "long",
                    "nullable": false,
                    "metadata": { "delta.columnMapping.id": 1 }
                },
                {
                    "name": "meta",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "name": "tag",
                                "type": "string",
                                "nullable": false,
                                "metadata": { "delta.columnMapping.id": 11 }
                            }
                        ]
                    },
                    "nullable": false,
                    "metadata": { "delta.columnMapping.id": 2 }
                },
                { "name": "year", "type": "integer", "nullable": true },
                { "name": "active", "type": "boolean", "nullable": true }
            ]
        }"#;
        let parts = BTreeMap::from([
            ("year".to_string(), "2026".to_string()),
            ("active".to_string(), "true".to_string()),
        ]);
        let batches = read_parquet_with_options(
            Bytes::from(parquet_buf.clone()),
            None,
            delta_schema,
            Some("id"),
            &parts,
            Some(&["id".into(), "year".into(), "active".into(), "meta".into()]),
        )
        .expect("read id mode");
        assert_eq!(batches[0].schema().field(1).data_type(), &DataType::Int32);
        assert_eq!(batches[0].schema().field(2).data_type(), &DataType::Boolean);

        let rows = batches_to_json_rows(&batches).unwrap();
        assert_eq!(rows[0]["id"], 1);
        assert_eq!(rows[0]["year"], 2026);
        assert_eq!(rows[0]["active"], true);
        assert_eq!(rows[0]["meta"]["tag"], "x");

        // Missing column projection produces an actionable error.
        assert!(read_parquet_with_options(
            Bytes::from(parquet_buf),
            None,
            delta_schema,
            Some("id"),
            &parts,
            Some(&["does_not_exist".into()]),
        )
        .is_err());

        // CDF columns & Parquet round-trip
        let cdf_batch =
            append_cdf_metadata_columns(&batches[0], "insert", Some(5), Some(1_700_000))
                .expect("cdf cols");
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let written = write_batches_to_parquet(&[cdf_batch], tmp.path()).expect("write parquet");
        assert_eq!(written, 2);
        let roundtrip_bytes = std::fs::read(tmp.path()).unwrap();
        let rt = read_parquet_with_options(
            Bytes::from(roundtrip_bytes),
            None,
            "",
            None,
            &BTreeMap::new(),
            None,
        )
        .unwrap();
        let rt_rows = batches_to_json_rows(&rt).unwrap();
        assert_eq!(rt_rows[0]["_change_type"], "insert");
        assert_eq!(rt_rows[0]["_commit_version"], 5);
    }
}
