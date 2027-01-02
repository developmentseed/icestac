//! Attempt-local, disk-backed storage for normalized input.

use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::Path;

use arrow_array::{RecordBatch, cast::AsArray};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, SchemaRef};
use rusqlite::{Connection, params};
use tempfile::{Builder, TempDir};

use crate::{Error, Result};

// Tests interpose on spool writes to hold or fail them. Production writes the file directly.
#[cfg(test)]
pub(crate) use spool::Spool;
#[cfg(not(test))]
use std::fs::File as Spool;

const IPC_NAME: &str = "rows.arrow";
const INDEX_NAME: &str = "ids.sqlite";
// Present only while SQLite has an open transaction or uses WAL mode.
const INDEX_SIDECARS: [&str; 2] = ["ids.sqlite-journal", "ids.sqlite-wal"];

/// A fresh spool and index owned by one attempt. Call `close` even after a failure.
pub(crate) struct Scratch {
    // Drop still releases handles before the directory if the attempt unwinds.
    ipc: Option<StreamWriter<Spool>>,
    db: Connection,
    dir: TempDir,
    storage: SchemaRef,
    id: usize,
    submitted: i64,
    ready_to_replay: bool,
}

mod rewrite;

impl Scratch {
    /// Create the spool and index under an existing private local root.
    pub(crate) fn new(root: &Path, storage: SchemaRef) -> Result<Self> {
        let id = storage
            .index_of("id")
            .map_err(|_| Error::MissingField("id".into()))?;
        let id_type = storage.field(id).data_type();
        if id_type != &DataType::Utf8 {
            return Err(Error::SchemaMismatch {
                field: "id".into(),
                expected: DataType::Utf8.to_string(),
                actual: id_type.to_string(),
            });
        }

        let builder = Builder::new();
        #[cfg(unix)]
        let builder = {
            use std::fs::Permissions;
            use std::os::unix::fs::PermissionsExt;

            let mut builder = builder;
            builder.permissions(Permissions::from_mode(0o700));
            builder
        };
        let dir = builder
            .tempdir_in(root)
            .map_err(|source| Error::ScratchIo {
                operation: "create scratch directory",
                path: root.to_path_buf(),
                source,
            })?;
        let setup = || {
            let ipc_path = dir.path().join(IPC_NAME);
            let file = File::create(&ipc_path).map_err(|source| Error::ScratchIo {
                operation: "create IPC stream",
                path: ipc_path.clone(),
                source,
            })?;
            #[cfg(test)]
            let file = Spool::new(file);
            let ipc =
                StreamWriter::try_new(file, &storage).map_err(|source| Error::ScratchIpc {
                    operation: "initialize IPC stream",
                    path: ipc_path,
                    source,
                })?;
            let db = Connection::open(dir.path().join(INDEX_NAME))
                .map_err(|source| index_error(dir.path(), "open scratch index", source))?;
            db.execute_batch(
                "PRAGMA cache_size=-4096;
                 PRAGMA mmap_size=0;
                 CREATE TABLE ids (
                   id TEXT COLLATE BINARY PRIMARY KEY,
                   input_row INTEGER NOT NULL,
                   row_id INTEGER,
                   matched_path TEXT,
                   consumed INTEGER NOT NULL DEFAULT 0
                 ) WITHOUT ROWID;
                 CREATE TABLE affected (
                   path TEXT COLLATE BINARY PRIMARY KEY,
                   expected INTEGER,
                   scanned INTEGER NOT NULL DEFAULT 0
                 ) WITHOUT ROWID;
                 CREATE TABLE scan_ranges (
                   path TEXT COLLATE BINARY NOT NULL,
                   start_row INTEGER NOT NULL,
                   end_row INTEGER NOT NULL,
                   PRIMARY KEY (path, start_row)
                 ) WITHOUT ROWID;",
            )
            .map_err(|source| index_error(dir.path(), "initialize scratch index", source))?;
            Ok((ipc, db))
        };
        let (ipc, db) = match setup() {
            Ok(resources) => resources,
            Err(source) => {
                // Setup's local handles are gone before we remove any files.
                return Err(match close_dir(dir) {
                    Ok(()) => source,
                    Err(cleanup) => Error::ScratchSetupCleanup {
                        source: Box::new(source),
                        cleanup: Box::new(cleanup),
                    },
                });
            }
        };
        Ok(Self {
            ipc: Some(ipc),
            db,
            dir,
            storage,
            id,
            submitted: 0,
            ready_to_replay: false,
        })
    }

    /// Add one normalized batch. On error, the spool can only be closed.
    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        // Restore the writer only on success. An error can leave one side of
        // the spool ahead of the other, and that spool cannot be finalized.
        let mut ipc = self.ipc.take().ok_or(Error::ScratchNotSpooling)?;
        if batch.schema_ref() != &self.storage {
            return Err(Error::SchemaMismatch {
                field: "<batch>".into(),
                expected: format!("storage schema {:?}", self.storage),
                actual: format!("emitted schema {:?}", batch.schema_ref()),
            });
        }
        if batch.num_rows() == 0 {
            self.ipc = Some(ipc);
            return Ok(());
        }
        let submitted = i64::try_from(batch.num_rows())
            .ok()
            .and_then(|len| self.submitted.checked_add(len))
            .ok_or(Error::ScratchRowOverflow)?;
        let dir = self.dir.path();
        let tx = self
            .db
            .transaction()
            .map_err(|source| index_error(dir, "begin scratch batch", source))?;
        let mut insert = tx
            .prepare_cached(
                "INSERT INTO ids (id, input_row) VALUES (?1, ?2) ON CONFLICT(id) DO NOTHING",
            )
            .map_err(|source| index_error(dir, "prepare scratch index insert", source))?;
        let ids = batch.column(self.id).as_string::<i32>();
        for (batch_row, (row, id)) in (self.submitted..submitted).zip(ids.iter()).enumerate() {
            let id = id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| Error::InvalidValue {
                    field: "id".into(),
                    row: batch_row,
                    input_row: row as u64,
                    item_id: None,
                    reason: "null or empty normalized Item ID",
                })?;
            if insert
                .execute(params![id, row])
                .map_err(|source| index_error(dir, "index input ID", source))?
                == 0
            {
                let first_row = tx
                    .query_row("SELECT input_row FROM ids WHERE id = ?1", [id], |r| {
                        r.get(0)
                    })
                    .map_err(|source| index_error(dir, "look up duplicate input offset", source))?;
                return Err(Error::DuplicateId { row, first_row });
            }
        }
        drop(insert);
        ipc.write(batch).map_err(|source| Error::ScratchIpc {
            operation: "write IPC batch",
            path: dir.join(IPC_NAME),
            source,
        })?;
        tx.commit()
            .map_err(|source| index_error(dir, "commit scratch batch", source))?;
        self.submitted = submitted;
        self.ipc = Some(ipc);
        Ok(())
    }

    /// Complete the stream for replay and return the submitted row count.
    pub(crate) fn finish(&mut self) -> Result<u64> {
        let mut ipc = self.ipc.take().ok_or(Error::ScratchNotSpooling)?;
        if self.submitted == 0 {
            return Err(Error::EmptySubmission);
        }
        ipc.finish().map_err(|source| Error::ScratchIpc {
            operation: "finish IPC stream",
            path: self.path().join(IPC_NAME),
            source,
        })?;
        // This isn't a recovery log. Sync once to catch delayed allocation
        // errors before the attempt can advance to matching or publication.
        ipc.get_ref()
            .sync_data()
            .map_err(|source| Error::ScratchIo {
                operation: "sync IPC stream",
                path: self.path().join(IPC_NAME),
                source,
            })?;
        self.ready_to_replay = true;
        u64::try_from(self.submitted).map_err(|_| Error::ScratchRowOverflow)
    }

    /// The directory owned by this attempt, not the caller's scratch root.
    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Current length of the IPC stream and index files, including any journal or WAL.
    ///
    /// Reads file metadata for this attempt's own files only. Bytes that SQLite
    /// still holds in its page cache are not counted until written.
    pub(crate) fn bytes(&self) -> Result<u64> {
        let dir = self.path();
        let mut total = 0_u64;
        for name in [IPC_NAME, INDEX_NAME].into_iter().chain(INDEX_SIDECARS) {
            let path = dir.join(name);
            match fs::metadata(&path) {
                Ok(metadata) => total = total.saturating_add(metadata.len()),
                Err(source) if source.kind() == ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(Error::ScratchIo {
                        operation: "measure scratch size",
                        path,
                        source,
                    });
                }
            }
        }
        Ok(total)
    }

    /// Release the handles and remove the owned directory, even if unfinished.
    pub(crate) fn close(self) -> Result<()> {
        let Self { ipc, db, dir, .. } = self;
        drop(ipc);
        if let Err((_db, source)) = db.close() {
            // Do not unlink index files if closing the connection failed.
            return Err(index_error(&dir.keep(), "close scratch index", source));
        }
        close_dir(dir)
    }
}

#[cfg(test)]
impl Scratch {
    /// The attempt's index connection, for fault injection.
    pub(crate) fn index(&self) -> &Connection {
        &self.db
    }

    /// The spool file wrapper, for holding or failing writes.
    pub(crate) fn spool_mut(&mut self) -> &mut Spool {
        self.ipc.as_mut().expect("spool is open").get_mut()
    }
}

fn index_error(dir: &Path, operation: &'static str, source: rusqlite::Error) -> Error {
    Error::ScratchIndex {
        operation,
        path: dir.join(INDEX_NAME),
        source: Box::new(source),
    }
}

fn close_dir(dir: TempDir) -> Result<()> {
    let path = dir.path().to_path_buf();
    dir.close().map_err(|source| Error::ScratchIo {
        operation: "remove scratch directory",
        path,
        source,
    })
}

#[cfg(test)]
pub(crate) mod spool;
#[cfg(test)]
mod tests;
