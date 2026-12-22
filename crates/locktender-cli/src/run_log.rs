//! Reading a slot's log for failure extraction without trusting its size or encoding.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

const HEAD_BYTES: u64 = 16 * 1024 * 1024;
const TAIL_BYTES: u64 = 48 * 1024 * 1024;

/// Whole log up to 64 MiB; of a longer one its beginning and end, where test runners print
/// failures and summaries. Invalid UTF-8 is replaced.
pub fn read_run_log(path: &Path) -> std::io::Result<String> {
    read_bounded(path, HEAD_BYTES, TAIL_BYTES)
}

fn read_bounded(path: &Path, head: u64, tail: u64) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    if len <= head + tail {
        let mut bytes = Vec::with_capacity(len as usize);
        file.take(head + tail).read_to_end(&mut bytes)?;
        return Ok(lossy(bytes));
    }
    let mut bytes = Vec::with_capacity((head + tail) as usize + 64);
    file.by_ref().take(head).read_to_end(&mut bytes)?;
    // Cut both sides at line ends, so no half line is parsed as a test name.
    if let Some(end) = bytes.iter().rposition(|&b| b == b'\n') {
        bytes.truncate(end + 1);
    }
    bytes.extend_from_slice(b"[locktender] log truncated here\n");
    let seam = bytes.len();
    file.seek(SeekFrom::Start(len - tail))?;
    file.take(tail).read_to_end(&mut bytes)?;
    if let Some(end) = bytes[seam..].iter().position(|&b| b == b'\n') {
        bytes.drain(seam..=seam + end);
    }
    Ok(lossy(bytes))
}

fn lossy(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes)
        .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_log_keeps_whole_lines_of_both_ends() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("run.log");
        std::fs::write(&path, "first\nsecond\nmiddle-middle\nfailed: a\nsummary\n").unwrap();
        assert_eq!(
            read_bounded(&path, 9, 22).unwrap(),
            "first\n[locktender] log truncated here\nfailed: a\nsummary\n"
        );
    }

    #[test]
    fn invalid_utf8_does_not_lose_the_log() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("run.log");
        std::fs::write(&path, b"\xff\xfe\ntest foo ... FAILED\n").unwrap();
        assert!(
            read_run_log(&path)
                .unwrap()
                .ends_with("test foo ... FAILED\n")
        );
    }
}
