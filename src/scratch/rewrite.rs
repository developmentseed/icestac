//! Disk-backed matching, coverage and single-pass replay of a finished spool.

use std::fs::File;
use std::io::BufReader;
use std::ops::Range;

use arrow_array::{Int64Array, RecordBatch, cast::AsArray};
use arrow_ipc::reader::StreamReader;
use rusqlite::{OptionalExtension, params};

use super::{IPC_NAME, Scratch, index_error};
use crate::{Error, Result};

impl Scratch {
    /// Count input rows only after IPC and index writes completed successfully.
    pub(crate) fn submitted(&self) -> Result<u64> {
        if !self.ready_to_replay {
            return Err(Error::rewrite_coverage(
                None,
                "scratch is not ready for rewrite",
            ));
        }
        u64::try_from(self.submitted).map_err(|_| Error::ScratchRowOverflow)
    }

    /// Index one projected key batch and count its first matches, transactionally.
    pub(crate) fn record_matches<'a>(
        &mut self,
        keys: impl Iterator<Item = (Option<&'a str>, Option<&'a str>, Option<i64>)>,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<u64> {
        let dir = self.dir.path();
        let index = |source| index_error(dir, "index live Item matches", source);
        let tx = self.db.transaction().map_err(index)?;
        let mut lookup = tx
            .prepare_cached("SELECT input_row, row_id FROM ids WHERE id = ?1")
            .map_err(index)?;
        let mut update = tx
            .prepare_cached("UPDATE ids SET row_id = ?2, matched_path = ?3 WHERE id = ?1")
            .map_err(index)?;
        let mut affect = tx
            .prepare_cached("INSERT INTO affected (path) VALUES (?1) ON CONFLICT(path) DO NOTHING")
            .map_err(index)?;
        let mut matched = 0_u64;
        for (id, path, lineage) in keys {
            check()?;
            let path = path
                .filter(|p| !p.is_empty())
                .ok_or_else(|| Error::rewrite_coverage(None, "missing live row file path"))?;
            let id = id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| Error::rewrite_coverage(Some(path), "null or empty live Item ID"))?;
            let previous: Option<(i64, Option<i64>)> = lookup
                .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
                .map_err(index)?;
            let Some((input_row, previous)) = previous else {
                continue;
            };
            if previous.is_some() {
                return Err(Error::DuplicateLiveMatch {
                    input_row,
                    path: path.to_owned(),
                });
            }
            let lineage = lineage.filter(|id| *id >= 0).ok_or_else(|| {
                Error::rewrite_coverage(Some(path), "missing or invalid matched row ID")
            })?;
            update.execute(params![id, lineage, path]).map_err(index)?;
            affect.execute([path]).map_err(index)?;
            matched = matched.checked_add(1).ok_or(Error::ScratchRowOverflow)?;
        }
        drop((lookup, update, affect));
        check()?;
        tx.commit().map_err(index)?;
        Ok(matched)
    }

    /// Register an exact live descriptor once if its path was matched.
    pub(crate) fn register_removal(&self, path: &str, records: u64) -> Result<bool> {
        let index = |source| index_error(self.path(), "register affected file descriptor", source);
        let previous: Option<Option<i64>> = self
            .db
            .prepare_cached("SELECT expected FROM affected WHERE path = ?1")
            .map_err(index)?
            .query_row([path], |row| row.get(0))
            .optional()
            .map_err(index)?;
        match previous {
            None => Ok(false),
            Some(Some(_)) => Err(Error::rewrite_coverage(
                Some(path),
                "duplicate live file descriptor",
            )),
            Some(None) => {
                let records = i64::try_from(records).map_err(|_| {
                    Error::rewrite_coverage(Some(path), "file record count exceeds position range")
                })?;
                self.db
                    .prepare_cached("UPDATE affected SET expected = ?2 WHERE path = ?1")
                    .map_err(index)?
                    .execute(params![path, records])
                    .map_err(index)?;
                Ok(true)
            }
        }
    }

    /// Return the expected record count for an affected path, not for other files.
    pub(crate) fn affected_records(&self, path: &str) -> Result<Option<i64>> {
        let index = |source| index_error(self.path(), "look up affected file descriptor", source);
        let expected: Option<Option<i64>> = self
            .db
            .prepare_cached("SELECT expected FROM affected WHERE path = ?1")
            .map_err(index)?
            .query_row([path], |row| row.get(0))
            .optional()
            .map_err(index)?;
        match expected {
            Some(None) => Err(Error::rewrite_coverage(
                Some(path),
                "missing live file descriptor",
            )),
            expected => Ok(expected.flatten()),
        }
    }

    /// Consume exact ID/path/lineage matches and return the survivors' mask for one batch.
    pub(crate) fn consume_matches<'a>(
        &mut self,
        path: &str,
        keys: impl ExactSizeIterator<Item = (Option<&'a str>, Option<i64>)>,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Vec<bool>> {
        let dir = self.dir.path();
        let index = |source| index_error(dir, "consume matched live rows", source);
        let tx = self.db.transaction().map_err(index)?;
        let mut lookup = tx
            .prepare_cached("SELECT row_id, matched_path = ?2, consumed FROM ids WHERE id = ?1")
            .map_err(index)?;
        let mut consume = tx
            .prepare_cached("UPDATE ids SET consumed = 1 WHERE id = ?1")
            .map_err(index)?;
        let mut keep = Vec::with_capacity(keys.len());
        for (id, row_id) in keys {
            check()?;
            let id = id
                .filter(|id| !id.is_empty())
                .ok_or_else(|| Error::rewrite_coverage(Some(path), "null or empty live Item ID"))?;
            let row_id = row_id.filter(|id| *id >= 0).ok_or_else(|| {
                Error::rewrite_coverage(Some(path), "missing or invalid source row ID")
            })?;
            let expected: Option<(Option<i64>, Option<bool>, bool)> = lookup
                .query_row(params![id, path], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .optional()
                .map_err(index)?;
            match expected {
                None => keep.push(true),
                Some((Some(expected), Some(true), false)) if expected == row_id => {
                    consume.execute([id]).map_err(index)?;
                    keep.push(false);
                }
                Some((_, _, true)) => {
                    return Err(Error::rewrite_coverage(
                        Some(path),
                        "live match consumed more than once",
                    ));
                }
                Some(_) => {
                    return Err(Error::rewrite_coverage(
                        Some(path),
                        "live match disagrees on file path or row ID",
                    ));
                }
            }
        }
        drop((lookup, consume));
        check()?;
        tx.commit().map_err(index)?;
        Ok(keep)
    }

    /// Record a completed task's contiguous physical row range. Splits may arrive out of order.
    pub(crate) fn record_scan_range(
        &mut self,
        path: &str,
        expected: i64,
        rows: Range<i64>,
    ) -> Result<()> {
        if rows.start < 0 || rows.start >= rows.end || rows.end > expected {
            return Err(Error::rewrite_coverage(
                Some(path),
                "scanned positions outside file record count",
            ));
        }
        let dir = self.dir.path();
        let index = |source| index_error(dir, "record affected file scan coverage", source);
        let tx = self.db.transaction().map_err(index)?;
        // With previously disjoint ranges, only the last range starting before
        // this one's end can overlap. The primary key supports this lookup.
        let previous_end: Option<i64> = tx
            .prepare_cached(
                "SELECT end_row FROM scan_ranges WHERE path = ?1 AND start_row < ?2
             ORDER BY start_row DESC LIMIT 1",
            )
            .map_err(index)?
            .query_row(params![path, rows.end], |row| row.get(0))
            .optional()
            .map_err(index)?;
        if previous_end.is_some_and(|end| end > rows.start) {
            return Err(Error::rewrite_coverage(
                Some(path),
                "overlapping affected file scan tasks",
            ));
        }
        tx.prepare_cached("INSERT INTO scan_ranges VALUES (?1, ?2, ?3)")
            .map_err(index)?
            .execute(params![path, rows.start, rows.end])
            .map_err(index)?;
        tx.prepare_cached("UPDATE affected SET scanned = scanned + ?2 WHERE path = ?1")
            .map_err(index)?
            .execute(params![path, rows.end - rows.start])
            .map_err(index)?;
        tx.commit().map_err(index)?;
        Ok(())
    }

    /// Verify that every affected file and matched live row was handled exactly once.
    pub(crate) fn verify_removals(&self, check: &dyn Fn() -> Result<()>) -> Result<()> {
        let index = |source| {
            index_error(
                self.path(),
                "verify affected files and matched rows",
                source,
            )
        };
        check()?;
        let incomplete: Option<String> = self
            .db
            .query_row(
                "SELECT path FROM affected WHERE expected IS NULL OR scanned <> expected LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(index)?;
        check()?;
        if let Some(path) = incomplete {
            return Err(Error::rewrite_coverage(
                Some(&path),
                "incomplete affected file scan or missing descriptor",
            ));
        }
        let unconsumed: Option<String> = self.db.query_row(
            "SELECT matched_path FROM ids WHERE matched_path IS NOT NULL AND consumed = 0 LIMIT 1",
            [], |row| row.get(0)
        ).optional().map_err(index)?;
        check()?;
        if let Some(path) = unconsumed {
            return Err(Error::rewrite_coverage(
                Some(&path),
                "expected match was not removed",
            ));
        }
        Ok(())
    }

    /// Open the completed IPC stream once, with the index available for lineage lookup.
    pub(crate) fn replay(&mut self, check: &dyn Fn() -> Result<()>) -> Result<Replay<'_>> {
        self.submitted()?;
        self.ready_to_replay = false;
        let path = self.path().join(IPC_NAME);
        check()?;
        let file = File::open(&path).map_err(|source| Error::ScratchIo {
            operation: "open IPC for replay",
            path: path.clone(),
            source,
        })?;
        check()?;
        let reader = StreamReader::try_new(BufReader::new(file), None).map_err(|source| {
            Error::ScratchIpc {
                operation: "open IPC stream",
                path,
                source,
            }
        })?;
        check()?;
        if reader.schema() != self.storage {
            return Err(Error::rewrite_coverage(
                None,
                "IPC schema differs from the spool schema",
            ));
        }
        Ok(Replay {
            scratch: self,
            reader,
            offset: 0,
        })
    }
}

/// A single pass over the normalized IPC batches in indexed input order.
pub(crate) struct Replay<'a> {
    scratch: &'a Scratch,
    reader: StreamReader<BufReader<File>>,
    offset: i64,
}

impl Replay<'_> {
    /// Read a batch and get its replacement row IDs (null for inserts).
    pub(crate) fn next_batch(
        &mut self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Option<(RecordBatch, Int64Array)>> {
        check()?;
        let next = self.reader.next();
        check()?;
        let Some(next) = next else {
            if self.offset != self.scratch.submitted {
                return Err(Error::rewrite_coverage(
                    None,
                    "IPC replay row count differs from index",
                ));
            }
            return Ok(None);
        };
        let batch = next.map_err(|source| Error::ScratchIpc {
            operation: "replay IPC batch",
            path: self.scratch.path().join(IPC_NAME),
            source,
        })?;
        let index = |source| index_error(self.scratch.path(), "look up replay lineage", source);
        let mut lookup = self
            .scratch
            .db
            .prepare_cached("SELECT input_row, row_id FROM ids WHERE id = ?1")
            .map_err(index)?;
        let mut lineage = Vec::with_capacity(batch.num_rows());
        for id in batch.column(self.scratch.id).as_string::<i32>().iter() {
            check()?;
            let expected: Option<(i64, Option<i64>)> = lookup
                .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
                .map_err(index)?;
            match expected {
                Some((offset, row_id)) if offset == self.offset => lineage.push(row_id),
                _ => {
                    return Err(Error::rewrite_coverage(
                        None,
                        "IPC replay ID or offset differs from index",
                    ));
                }
            }
            self.offset = self
                .offset
                .checked_add(1)
                .ok_or(Error::ScratchRowOverflow)?;
        }
        Ok(Some((batch, Int64Array::from(lineage))))
    }
}
