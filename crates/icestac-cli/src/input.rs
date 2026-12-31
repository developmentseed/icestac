use std::fs::File;
use std::io::{Read, Seek};
use std::path::Path;
use std::sync::Arc;

use arrow_array::RecordBatchReader;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{Schema, extension::ExtensionType};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::LogicalType;
use parquet_geospatial::{WkbMetadata, WkbType};
use serde_json::Value;

/// Open one local input and inspect its schema without iterating batches.
pub(crate) fn open(path: &Path) -> Result<Box<dyn RecordBatchReader + Send>, &'static str> {
    if path == Path::new("-") {
        return Err("expected a local file, not stdin");
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A FIFO would otherwise block before we could check the open handle.
        options.custom_flags(libc::O_NONBLOCK);
    }
    let mut file = options.open(path).map_err(|_| "cannot open input file")?;
    let metadata = file.metadata().map_err(|_| "cannot inspect input file")?;
    if !metadata.is_file() {
        return Err("expected a regular input file");
    }
    let mut prefix = [0; 6];
    let len = metadata.len().min(6) as usize;
    file.read_exact(&mut prefix[..len])
        .and_then(|_| file.rewind())
        .map_err(|_| "cannot read input file")?;
    if prefix.starts_with(b"PAR1") {
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
            .map_err(|_| "cannot read Parquet schema")?;
        let reader =
            ParquetRecordBatchReaderBuilder::new_with_metadata(file, geoparquet(metadata)?)
                .build()
                .map_err(|_| "cannot read Parquet schema")?;
        Ok(Box::new(reader))
    } else if &prefix == b"ARROW1" {
        Ok(Box::new(
            FileReader::try_new(file, None).map_err(|_| "cannot read Arrow IPC file schema")?,
        ))
    } else {
        Ok(Box::new(StreamReader::try_new(file, None).map_err(
            |_| "expected Parquet or Arrow IPC; cannot read IPC stream schema",
        )?))
    }
}

/// Resolve only the top-level STAC footprint, before Arrow loses the distinction
/// between an absent GeoParquet CRS and an explicitly unknown one.
fn geoparquet(metadata: ArrowReaderMetadata) -> Result<ArrowReaderMetadata, &'static str> {
    const INVALID: &str = "invalid GeoParquet metadata";
    const CONFLICT: &str = "expected compatible planar OGC:CRS84 geometry metadata";
    let mut entries = metadata
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .filter(|entry| entry.key == "geo");
    let Some(entry) = entries.next() else {
        return Ok(metadata);
    };
    if entries.next().is_some() {
        return Err(INVALID);
    }
    let geo: Value =
        serde_json::from_str(entry.value.as_deref().ok_or(INVALID)?).map_err(|_| INVALID)?;
    if !matches!(geo["version"].as_str(), Some("1.0.0" | "1.1.0")) {
        return Err("unsupported GeoParquet version");
    }
    let columns = geo["columns"].as_object().ok_or(INVALID)?;
    if !columns.contains_key(geo["primary_column"].as_str().ok_or(INVALID)?) {
        return Err(INVALID);
    }
    let Some(geometry) = columns.get("geometry") else {
        return Ok(metadata);
    };
    if geometry["encoding"] != "WKB" || !geometry["geometry_types"].is_array() {
        return Err("expected GeoParquet WKB geometry");
    }
    if geometry.get("edges").is_some_and(|edges| edges != "planar") {
        return Err(CONFLICT);
    }
    let crs84 = |crs: &Value| crs["id"]["authority"] == "OGC" && crs["id"]["code"] == "CRS84";
    match geometry.get("crs") {
        None => (), // GeoParquet 1.x defaults to OGC:CRS84.
        Some(Value::Null) => return Err("GeoParquet geometry CRS is unknown (explicit null)"),
        Some(crs) if crs84(crs) => (),
        Some(_) => return Err(CONFLICT),
    }

    let schema = metadata.schema();
    let (index, field) = schema.column_with_name("geometry").ok_or(INVALID)?;
    // Don't overwrite contradictory native or embedded Arrow declarations.
    let compatible = |crs: &Value| crs == "OGC:CRS84" || crs84(crs);
    let physical = metadata
        .parquet_schema()
        .root_schema()
        .get_fields()
        .get(index)
        .ok_or(INVALID)?;
    match physical.get_basic_info().logical_type_ref() {
        None => (),
        Some(LogicalType::Geometry(native)) => {
            if let Some(crs) = native.crs.as_deref()
                && !WkbMetadata::new(Some(crs), None)
                    .crs
                    .as_ref()
                    .is_some_and(compatible)
            {
                return Err(CONFLICT);
            }
        }
        _ => return Err(CONFLICT),
    }
    if field
        .extension_type_name()
        .is_some_and(|name| name != WkbType::NAME)
    {
        return Err(CONFLICT);
    }
    if let Some(raw) = field.extension_type_metadata() {
        let ext: Value = serde_json::from_str(raw).map_err(|_| INVALID)?;
        if !ext.is_object()
            || ext.get("edges").is_some_and(|edges| edges != "planar")
            || ext.get("crs").is_some_and(|crs| !compatible(crs))
        {
            return Err(CONFLICT);
        }
        if ext.get("crs").is_some()
            && field.extension_type_name() == Some(WkbType::NAME)
            && ext.get("edges").is_none()
        {
            return Ok(metadata);
        }
    }
    let mut fields = schema.fields().to_vec();
    Arc::make_mut(&mut fields[index])
        .try_with_extension_type(WkbType::new(Some(WkbMetadata::new(
            Some("OGC:CRS84"),
            None,
        ))))
        .map_err(|_| CONFLICT)?;
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    ArrowReaderMetadata::try_new(
        metadata.metadata().clone(),
        ArrowReaderOptions::new().with_schema(Arc::new(schema)),
    )
    .map_err(|_| INVALID)
}
