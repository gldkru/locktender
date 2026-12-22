//! Log streaming shared by the slot runners: child output goes to disk while only a fixed-size
//! ring-buffer tail stays in memory.

use std::collections::VecDeque;
use std::io::Write;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncRead, AsyncReadExt};

pub(crate) const RING_CAPACITY_BYTES: usize = 8192;
const TAIL_MAX_LINES: usize = 80;
const TAIL_MAX_BYTES: usize = 6144;

/// Fixed-capacity byte ring buffer paired with live disk streaming so multi-gigabyte
/// test logs never grow `locktender` daemon memory beyond a few kilobytes.
pub(crate) struct LiveLogSink {
    file: Option<std::fs::File>,
    ring: VecDeque<u8>,
    cap: usize,
}

impl LiveLogSink {
    pub(crate) fn new(file: Option<std::fs::File>, cap: usize) -> Self {
        Self {
            file,
            ring: VecDeque::with_capacity(cap),
            cap,
        }
    }

    pub(crate) fn push_bytes(&mut self, chunk: &[u8]) {
        if let Some(f) = &mut self.file {
            let _ = f.write_all(chunk);
        }
        if chunk.len() >= self.cap {
            self.ring.clear();
            self.ring.extend(&chunk[chunk.len() - self.cap..]);
            return;
        }
        let overflow = (self.ring.len() + chunk.len()).saturating_sub(self.cap);
        if overflow > 0 {
            self.ring.drain(..overflow);
        }
        self.ring.extend(chunk);
    }

    pub(crate) fn finish_tail(&mut self, extra_footer: Option<&str>) -> String {
        if let Some(footer) = extra_footer {
            self.push_bytes(footer.as_bytes());
        }
        if let Some(f) = &mut self.file {
            let _ = f.flush();
        }
        let contiguous: Vec<u8> = self.ring.iter().copied().collect();
        let text = String::from_utf8_lossy(&contiguous);
        extract_log_tail(&text, TAIL_MAX_LINES, TAIL_MAX_BYTES)
    }
}

pub(crate) async fn pump_stream_to_sink<R: AsyncRead + Unpin>(
    mut reader: R,
    sink: Arc<Mutex<LiveLogSink>>,
) {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Ok(mut guard) = sink.lock() {
                    guard.push_bytes(&buf[..n]);
                }
            }
        }
    }
}

fn extract_log_tail(raw: &str, max_lines: usize, max_bytes: usize) -> String {
    let lines: Vec<&str> = raw.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    let mut joined = lines[start..].join("\n");
    if joined.len() > max_bytes {
        let cut = joined.len() - max_bytes;
        let boundary = joined
            .char_indices()
            .map(|(idx, _)| idx)
            .find(|&idx| idx >= cut)
            .unwrap_or(0);
        joined = joined[boundary..].to_owned();
    }
    joined
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_sink_caps_memory_under_large_streams_and_preserves_tail() {
        let mut sink = LiveLogSink::new(None, 512);
        for i in 0..10_000 {
            sink.push_bytes(format!("noisy compiler line {i}\n").as_bytes());
        }
        assert!(sink.ring.len() <= 512);
        let tail = sink.finish_tail(None);
        assert!(tail.contains("noisy compiler line 9999"));
    }
}
