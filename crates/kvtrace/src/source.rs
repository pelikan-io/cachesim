//! Reading a converter's input: the checks on the input file and
//! a reader that hashes what it returns.

use std::fs::{File, Metadata};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::output::describe_file_type;
use crate::{hex, Error};

/// Open `input` for a converter whose errors start with `label`. The input
/// must be an uncompressed regular file: a directory, a pipe or a
/// `.zst`/`.zstd`/`.gz` file is an error.
pub(crate) fn open_source(input: &Path, label: &str) -> Result<(File, Metadata), Error> {
    let (file, meta) = open_regular(input, label)?;
    if input.extension().is_some_and(|e| {
        let e = e.to_string_lossy().to_ascii_lowercase();
        e == "zst" || e == "zstd" || e == "gz"
    }) {
        return Err(Error::InvalidFormat(format!(
            "{label}: {} looks compressed; decompress it first",
            input.display()
        )));
    }
    Ok((file, meta))
}

/// Open `input`, which must be a regular file (compressed or not), for a
/// converter whose errors start with `label`.
pub(crate) fn open_regular(input: &Path, label: &str) -> Result<(File, Metadata), Error> {
    let not_regular = |meta: &Metadata| {
        Error::InvalidFormat(format!(
            "{label}: {} is {}, not a regular file",
            input.display(),
            describe_file_type(meta)
        ))
    };
    // Checked by path first because opening a directory fails on Windows.
    if let Ok(meta) = std::fs::metadata(input) {
        if meta.is_dir() {
            return Err(not_regular(&meta));
        }
    }
    let file = File::open(input)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(not_regular(&meta));
    }
    Ok((file, meta))
}

/// Reader that feeds every byte it returns into a SHA-256.
pub(crate) struct HashingReader<R> {
    inner: R,
    hasher: Sha256,
}

impl<R> HashingReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
        }
    }

    /// SHA-256 of every byte read, as lowercase hex.
    pub(crate) fn sha256_hex(self) -> String {
        hex(&self.hasher.finalize())
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

/// SHA-256 of an open file, read from the start; leaves it at the start.
pub(crate) fn sha256_of(file: &mut File) -> Result<String, Error> {
    let mut hasher = Sha256::new();
    file.seek(SeekFrom::Start(0))?;
    std::io::copy(file, &mut hasher)?;
    file.seek(SeekFrom::Start(0))?;
    Ok(hex(&hasher.finalize()))
}
