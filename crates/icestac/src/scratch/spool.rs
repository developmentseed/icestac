//! A spool file whose writes tests can hold or fail after real bytes land.

use std::fs::File;
use std::io::{self, Write};

type AfterWrite = Box<dyn FnMut(&mut File) -> io::Result<()> + Send>;

pub(crate) struct Spool {
    pub(crate) file: File,
    /// Runs after every successful inner write, on the attempt thread.
    pub(crate) after_write: Option<AfterWrite>,
}

impl Spool {
    pub(super) fn new(file: File) -> Self {
        Self {
            file,
            after_write: None,
        }
    }

    pub(crate) fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data()
    }
}

impl Write for Spool {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.file.write(bytes)?;
        if let Some(hook) = self.after_write.as_mut() {
            hook(&mut self.file)?;
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
