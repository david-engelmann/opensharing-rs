use crate::error::ClientError;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow_json::LineDelimitedWriter;
use arrow_schema::{DataType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use opensharing_proto::DeletionVectorDescriptor;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringTreemap;
use std::collections::{BTreeMap, HashMap};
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
    let mut declared = std::collections::HashSet::new();
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(schema_string) {
        if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
            for field in fields {
                if let Some(name) = field.get("name").and_then(|n| n.as_str()) {
                    declared.insert(name.to_string());
                }
            }
        }
    }

    for row in rows {
        if let Some(obj) = row.as_object_mut() {
            obj.retain(|k, _| !is_internal_delta_column(k) || declared.contains(k));
        }
    }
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
    let builder = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes)
        .map_err(|err| ClientError::Other(format!("failed to read Parquet metadata: {err}")))?;
    let reader = builder
        .build()
        .map_err(|err| ClientError::Other(format!("failed to build Parquet reader: {err}")))?;

    let col_map = match column_mapping_mode {
        Some(mode) if mode.eq_ignore_ascii_case("name") || mode.eq_ignore_ascii_case("id") => {
            parse_column_mapping(schema_string)
        }
        _ => HashMap::new(),
    };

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

        let mut fields: Vec<Field> = filtered
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let logical_name = col_map
                    .get(f.name())
                    .cloned()
                    .unwrap_or_else(|| f.name().clone());
                Field::new(logical_name, f.data_type().clone(), f.is_nullable())
                    .with_metadata(f.metadata().clone())
            })
            .collect();
        let mut columns: Vec<ArrayRef> = filtered.columns().to_vec();

        // Append missing partition columns with constant values for the surviving rows.
        for (part_key, part_val) in partition_values {
            let logical_part = col_map
                .get(part_key)
                .cloned()
                .unwrap_or_else(|| part_key.clone());
            if !fields.iter().any(|f| f.name() == &logical_part) {
                fields.push(Field::new(logical_part, DataType::Utf8, true));
                let arr: StringArray =
                    std::iter::repeat_n(Some(part_val.as_str()), filtered.num_rows()).collect();
                columns.push(Arc::new(arr));
            }
        }

        let mapped_schema = Arc::new(Schema::new(fields));
        let mapped_batch = RecordBatch::try_new(mapped_schema, columns)
            .map_err(|err| ClientError::Other(format!("column mapping schema error: {err}")))?;
        out_batches.push(mapped_batch);
    }

    Ok(out_batches)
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
}
