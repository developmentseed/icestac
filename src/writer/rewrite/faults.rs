//! Test-only seams for staging faults, keyed by table location.
//!
//! They never exist in a normal build.

use std::collections::HashMap;
use std::fs;
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, mpsc};
use std::time::Duration;

use iceberg::spec::DataFileBuilder;
use iceberg::writer::CurrentFileStatus;
use iceberg::writer::file_writer::FileWriter;
use tokio::sync::oneshot;

use super::*;

const WATCHDOG: Duration = Duration::from_secs(10);

static REGISTRY: LazyLock<Mutex<HashMap<String, Arc<Hooks>>>> = LazyLock::new(Mutex::default);

/// A channel gate. The attempt thread blocks (the watchdog only bounds a
/// regression) until the test releases it.
#[derive(Debug)]
struct Pause {
    entered: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl Pause {
    fn wait(self) {
        let _ = self.entered.send(());
        self.release
            .recv_timeout(WATCHDOG)
            .expect("test did not release rewrite pause");
    }
}

type Reached = (oneshot::Receiver<()>, mpsc::Sender<()>);

fn pause() -> (Pause, Reached) {
    let (entered, reached) = oneshot::channel();
    let (unblock, release) = mpsc::channel();
    (Pause { entered, release }, (reached, unblock))
}

/// Faults and gates for the staging of one table. Indexes count calls
/// since installation, zero-based, and each fault fires once.
#[derive(Debug, Default)]
pub(in crate::writer) struct Hooks {
    key_scan: Mutex<Option<Pause>>,
    collisions: Mutex<HashMap<usize, Vec<u8>>>,
    write_faults: Mutex<HashMap<usize, iceberg::Error>>,
    write_pauses: Mutex<HashMap<usize, Pause>>,
    close_faults: Mutex<HashMap<usize, iceberg::Error>>,
    built: Mutex<Vec<String>>,
    writes: AtomicUsize,
    closes: AtomicUsize,
}

impl Hooks {
    /// Pause after the first live key batch is read, before it is matched.
    pub(in crate::writer) fn pause_key_scan(&self) -> Reached {
        let (pause, reached) = pause();
        assert!(self.key_scan.lock().unwrap().replace(pause).is_none());
        reached
    }

    /// Pause after the real write with this index returned successfully.
    pub(in crate::writer) fn pause_after_write(&self, index: usize) -> Reached {
        let (pause, reached) = pause();
        assert!(
            self.write_pauses
                .lock()
                .unwrap()
                .insert(index, pause)
                .is_none()
        );
        reached
    }

    /// Return this error instead of performing the write with this index.
    pub(in crate::writer) fn fail_write(&self, index: usize, error: iceberg::Error) {
        assert!(
            self.write_faults
                .lock()
                .unwrap()
                .insert(index, error)
                .is_none()
        );
    }

    /// Finish the real close of this writer, then report an error and
    /// drop the returned file descriptors.
    pub(in crate::writer) fn fail_close(&self, index: usize, error: iceberg::Error) {
        assert!(
            self.close_faults
                .lock()
                .unwrap()
                .insert(index, error)
                .is_none()
        );
    }

    /// Create a file with these bytes at the output path just before the
    /// writer with this index checks whether it already exists.
    pub(in crate::writer) fn collide_build(&self, index: usize, bytes: &[u8]) {
        assert!(
            self.collisions
                .lock()
                .unwrap()
                .insert(index, bytes.to_vec())
                .is_none()
        );
    }

    /// Every output path offered to the Parquet builder, in order.
    pub(in crate::writer) fn built(&self) -> Vec<String> {
        self.built.lock().unwrap().clone()
    }

    /// Number of writers closed so far, successfully or not.
    pub(in crate::writer) fn closes(&self) -> usize {
        self.closes.load(Ordering::SeqCst)
    }

    pub(super) fn key_scan_batch(&self) {
        let pause = self.key_scan.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.wait();
        }
    }

    pub(super) fn building(&self, location: &str) {
        let index = {
            let mut built = self.built.lock().unwrap();
            built.push(location.to_owned());
            built.len() - 1
        };
        let existing = self.collisions.lock().unwrap().remove(&index);
        if let Some(bytes) = existing {
            fs::write(Path::new(location), bytes).expect("create colliding fixture file");
        }
    }
}

/// Removes the hooks from the registry when the test finishes.
pub(in crate::writer) struct Installed {
    location: String,
    hooks: Arc<Hooks>,
}

impl Deref for Installed {
    type Target = Hooks;

    fn deref(&self) -> &Hooks {
        &self.hooks
    }
}

impl Drop for Installed {
    fn drop(&mut self) {
        REGISTRY.lock().unwrap().remove(&self.location);
    }
}

/// Hook every later rewrite of the table at this metadata location.
pub(in crate::writer) fn install(location: &str) -> Installed {
    let hooks = Arc::new(Hooks::default());
    let previous = REGISTRY
        .lock()
        .unwrap()
        .insert(location.to_owned(), Arc::clone(&hooks));
    assert!(previous.is_none(), "hooks already installed for {location}");
    Installed {
        location: location.to_owned(),
        hooks,
    }
}

pub(super) fn lookup(location: &str) -> Option<Arc<Hooks>> {
    REGISTRY.lock().unwrap().get(location).cloned()
}

/// Find the hooks of the table that owns this output path. The path must be
/// below the exact location, so `.../items` never captures `.../items2`.
pub(super) fn lookup_output(path: &str) -> Option<Arc<Hooks>> {
    let registry = REGISTRY.lock().unwrap();
    registry
        .iter()
        .find(|(location, _)| {
            path.strip_prefix(location.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
        })
        .map(|(_, hooks)| Arc::clone(hooks))
}

/// A real Parquet writer that can fail or pause at scripted calls.
pub(super) struct FaultyParquet {
    inner: ParquetWriter,
    hooks: Option<Arc<Hooks>>,
}

impl FaultyParquet {
    pub(super) fn new(inner: ParquetWriter, hooks: Option<Arc<Hooks>>) -> Self {
        Self { inner, hooks }
    }
}

impl CurrentFileStatus for FaultyParquet {
    fn current_file_path(&self) -> String {
        self.inner.current_file_path()
    }

    fn current_row_num(&self) -> usize {
        self.inner.current_row_num()
    }

    fn current_written_size(&self) -> usize {
        self.inner.current_written_size()
    }
}

impl FileWriter for FaultyParquet {
    async fn write(&mut self, batch: &RecordBatch) -> iceberg::Result<()> {
        let index = self.hooks.as_ref().map(|hooks| {
            let index = hooks.writes.fetch_add(1, Ordering::SeqCst);
            (index, hooks.write_faults.lock().unwrap().remove(&index))
        });
        if let Some((_, Some(error))) = index {
            return Err(error);
        }
        self.inner.write(batch).await?;
        if let (Some(hooks), Some((index, _))) = (&self.hooks, index) {
            let pause = hooks.write_pauses.lock().unwrap().remove(&index);
            if let Some(pause) = pause {
                pause.wait();
            }
        }
        Ok(())
    }

    async fn close(self) -> iceberg::Result<Vec<DataFileBuilder>> {
        let fault = self.hooks.as_ref().and_then(|hooks| {
            let index = hooks.closes.fetch_add(1, Ordering::SeqCst);
            hooks.close_faults.lock().unwrap().remove(&index)
        });
        let closed = self.inner.close().await?;
        match fault {
            Some(error) => Err(error),
            None => Ok(closed),
        }
    }
}
