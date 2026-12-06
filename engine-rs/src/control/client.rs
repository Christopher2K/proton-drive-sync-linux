//! Per-client bounded line IO.
//!
//! Readers are bounded by [`super::ControlConfig::max_command_line`] so a
//! malformed or hostile line cannot grow without limit. Writers own a bounded
//! queue; a slow client drops updates instead of blocking the engine, which
//! leaves a visible sequence gap that a Snapshot-capable client can recover
//! from with `Hello`.

use std::{io, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt},
    net::unix::OwnedWriteHalf,
    sync::{mpsc, watch},
    time::timeout,
};

/// The result of one bounded line read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LineStatus {
    /// A complete line is in the caller's buffer (without the newline).
    Line,
    /// The line exceeded the configured bound and was discarded.
    Oversize,
    /// The peer closed the connection.
    Eof,
}

/// Waits until the shared cancellation flag becomes true.
///
/// Also returns when the sender is dropped (the server is gone).
pub(super) async fn wait_cancelled(cancel: &mut watch::Receiver<bool>) {
    if *cancel.borrow() {
        return;
    }
    loop {
        match cancel.changed().await {
            Ok(()) => {
                if *cancel.borrow() {
                    return;
                }
            }
            Err(_) => return,
        }
    }
}

/// Reads one newline-delimited line into `buf`, enforcing `max` bytes.
///
/// The buffer is cleared first. A trailing `\r` is stripped for CRLF clients.
/// Oversized lines are consumed through their newline and reported as
/// [`LineStatus::Oversize`] so the connection can continue.
pub(super) async fn read_line_bounded<R>(
    reader: &mut R,
    max: usize,
    buf: &mut Vec<u8>,
) -> io::Result<LineStatus>
where
    R: AsyncBufRead + Unpin,
{
    buf.clear();
    let mut oversize = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if oversize {
                return Ok(LineStatus::Oversize);
            }
            if buf.is_empty() {
                return Ok(LineStatus::Eof);
            }
            return Ok(LineStatus::Line);
        }

        if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
            if !oversize {
                if buf.len().saturating_add(position) > max {
                    oversize = true;
                } else {
                    buf.extend_from_slice(&available[..position]);
                }
            }
            reader.consume(position + 1);
            if oversize {
                return Ok(LineStatus::Oversize);
            }
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return Ok(LineStatus::Line);
        }

        let take = available.len();
        if !oversize {
            if buf.len().saturating_add(take) > max {
                oversize = true;
            } else {
                buf.extend_from_slice(available);
            }
        }
        reader.consume(take);
    }
}

/// Drains one client's outbound queue until it closes or the server cancels.
///
/// On cancellation the queue is drained first so a final `Exited` notice is
/// not lost during an orderly shutdown.
pub(super) async fn writer_loop(
    mut stream: OwnedWriteHalf,
    mut queue: mpsc::Receiver<Arc<str>>,
    mut cancel: watch::Receiver<bool>,
    write_timeout: Duration,
) {
    loop {
        tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel) => {
                while let Ok(line) = queue.try_recv() {
                    if write_line(&mut stream, &line, write_timeout).await.is_err() {
                        break;
                    }
                }
                break;
            }
            message = queue.recv() => {
                let Some(line) = message else {
                    break;
                };
                if write_line(&mut stream, &line, write_timeout).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = timeout(write_timeout, stream.shutdown()).await;
}

async fn write_line(
    stream: &mut OwnedWriteHalf,
    line: &str,
    write_timeout: Duration,
) -> io::Result<()> {
    match timeout(write_timeout, stream.write_all(line.as_bytes())).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "control write timed out",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn reads_lines_and_strips_crlf() {
        let data = b"one\r\ntwo\nthree".to_vec();
        let mut reader = BufReader::new(data.as_slice());
        let mut buf = Vec::new();

        assert_eq!(
            read_line_bounded(&mut reader, 16, &mut buf).await.unwrap(),
            LineStatus::Line
        );
        assert_eq!(buf, b"one");
        assert_eq!(
            read_line_bounded(&mut reader, 16, &mut buf).await.unwrap(),
            LineStatus::Line
        );
        assert_eq!(buf, b"two");
        assert_eq!(
            read_line_bounded(&mut reader, 16, &mut buf).await.unwrap(),
            LineStatus::Line
        );
        assert_eq!(buf, b"three");
        assert_eq!(
            read_line_bounded(&mut reader, 16, &mut buf).await.unwrap(),
            LineStatus::Eof
        );
    }

    #[tokio::test]
    async fn oversized_lines_are_discarded_through_the_newline() {
        let data = b"aaaaaaaaaaaaaaaaaaaa\nok\n".to_vec();
        let mut reader = BufReader::new(data.as_slice());
        let mut buf = Vec::new();

        assert_eq!(
            read_line_bounded(&mut reader, 8, &mut buf).await.unwrap(),
            LineStatus::Oversize
        );
        assert_eq!(
            read_line_bounded(&mut reader, 8, &mut buf).await.unwrap(),
            LineStatus::Line
        );
        assert_eq!(buf, b"ok");
    }
}
