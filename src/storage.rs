use crate::error::Error;
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Ends the name of a file that a crash during a write may leave behind.
pub(crate) const TEMPORARY_SUFFIX: &str = ".scout-tmp";

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub(crate) fn new_run_id() -> String {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "run-{}",
        sha256_hex(format!("{stamp}:{}", std::process::id()).as_bytes())
    )
}

/// Durably write a file that is never rewritten with other content. An existing
/// file is accepted only if it holds exactly `bytes`.
pub(crate) fn write_if_absent(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    if path.exists() {
        verify_file(path, bytes)?;
        return sync_directory(parent_directory(path));
    }
    write_replacing(path, bytes)
}

/// Durably write a file, replacing any existing one. A crash leaves the old
/// file, no file or the complete new file at `path`, never a partial one.
pub(crate) fn write_replacing(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let parent = parent_directory(path);
    fs::create_dir_all(parent)
        .map_err(|e| Error::storage(format!("create {}: {e}", parent.display())))?;
    let temporary = parent.join(format!(
        ".{}.{}-{}{TEMPORARY_SUFFIX}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        new_run_id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let published = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        })
        .and_then(|()| fs::rename(&temporary, path));
    if let Err(error) = published {
        let _ = fs::remove_file(&temporary);
        return Err(Error::storage(format!("write {}: {error}", path.display())));
    }
    verify_file(path, bytes)?;
    sync_directory(parent)
}

/// Remove what interrupted writes left directly in `directory`. A Generation's checksums cover every
/// file in its directory, so such a file must not be there when it is sealed.
pub(crate) fn remove_temporaries(directory: &Path) -> Result<(), Error> {
    let failed = |error| Error::storage(format!("clean up {}: {error}", directory.display()));
    for entry in fs::read_dir(directory).map_err(failed)? {
        let path = entry.map_err(failed)?.path();
        if path.to_string_lossy().ends_with(TEMPORARY_SUFFIX) {
            fs::remove_file(&path).map_err(failed)?;
        }
    }
    Ok(())
}

/// Take the advisory lock on the file at `path`, creating it if needed. `None` means another
/// process holds it. The lock lasts as long as the returned file is open.
pub(crate) fn lock_exclusive(path: &Path) -> io::Result<Option<File>> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

fn verify_file(path: &Path, expected: &[u8]) -> Result<(), Error> {
    let mut digest = Sha256::new();
    fs::File::open(path)
        .and_then(|mut file| io::copy(&mut file, &mut digest))
        .map_err(|e| Error::storage(format!("read {}: {e}", path.display())))?;
    if digest.finalize() != Sha256::digest(expected) {
        return Err(Error::storage(format!(
            "digest mismatch: {} does not hold the expected content",
            path.display()
        )));
    }
    Ok(())
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn sync_directory(directory: &Path) -> Result<(), Error> {
    fs::File::open(directory)
        .and_then(|directory| directory.sync_all())
        .map_err(|e| Error::storage(format!("sync {}: {e}", directory.display())))
}

pub(crate) fn read_bounded(
    response: reqwest::blocking::Response,
    limit: usize,
) -> Result<Option<Vec<u8>>, Error> {
    let mut body = Vec::new();
    response
        .take(limit.saturating_add(1) as u64)
        .read_to_end(&mut body)
        .map_err(|e| Error::fetch(format!("read response body: {e}")))?;
    if body.len() > limit {
        Ok(None)
    } else {
        Ok(Some(body))
    }
}

pub(crate) fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<String, Error> {
    let bytes = serde_json::to_vec_pretty(value)
        .map_err(|e| Error::storage(format!("serialize {}: {e}", path.display())))?;
    write_if_absent(path, &bytes)?;
    Ok(sha256_hex(&bytes))
}

pub(crate) fn jsonl<T: Serialize>(values: &[T]) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    for value in values {
        bytes.extend(
            serde_json::to_vec(value)
                .map_err(|e| Error::storage(format!("serialize JSONL: {e}")))?,
        );
        bytes.push(b'\n');
    }
    Ok(bytes)
}

pub(crate) fn parse_jsonl<T>(bytes: &[u8], name: &str) -> Result<Vec<T>, Error>
where
    T: for<'de> Deserialize<'de>,
{
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| {
            serde_json::from_slice(line).map_err(|e| Error::invalid(format!("parse {name}: {e}")))
        })
        .collect()
}

pub(crate) fn normalize_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn trim_snippet(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.into();
    }
    let end = text
        .char_indices()
        .take_while(|(index, _)| *index < limit)
        .last()
        .map(|(index, character)| index + character.len_utf8())
        .unwrap_or(0);
    text[..end].trim_end().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("scout-storage-{label}-{}", new_run_id()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn write_if_absent_rejects_an_existing_file_with_other_content() {
        let dir = temp_dir("truncated");
        let path = dir.join("bodies/hash");
        write_if_absent(&path, b"complete body").unwrap();
        write_if_absent(&path, b"complete body").unwrap();

        // What a crash in the middle of a plain write leaves behind.
        fs::write(&path, b"compl").unwrap();
        let error = write_if_absent(&path, b"complete body").unwrap_err();

        assert_eq!(error.code, "storage_failed");
        assert!(
            error.message.contains("digest mismatch"),
            "{}",
            error.message
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn write_if_absent_never_exposes_a_partial_file() {
        let dir = temp_dir("partial");
        let path = dir.join("body");
        let bytes = vec![7_u8; 32 * 1024 * 1024];
        let first_visible_length = std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                loop {
                    if let Ok(metadata) = fs::metadata(&path) {
                        return metadata.len();
                    }
                }
            });
            write_if_absent(&path, &bytes).unwrap();
            reader.join().unwrap()
        });

        assert_eq!(first_visible_length, bytes.len() as u64);
        let names = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(names, ["body"], "temporary file left behind");
        fs::remove_dir_all(dir).unwrap();
    }
}
