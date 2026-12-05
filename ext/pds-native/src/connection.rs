//! Bounded JSON-line framing for the engine socket.
//!
//! The legacy shell used `bufio.Scanner`, whose 64 KiB ceiling silently
//! truncated large Snapshot/Inbox payloads. The NSH bridge reads lines with
//! an explicit upper bound and reports an over-long line distinctly, so the
//! connection can be dropped and re-established instead of mis-decoding a
//! partial update.

use std::io::{self, BufRead};

/// What one bounded read produced.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadLine {
    /// A complete line, without `\n` or a trailing `\r`.
    Line(Vec<u8>),
    /// The stream ended before a line started.
    Eof,
    /// A line exceeded the configured bound; it was discarded through its
    /// newline.
    TooLong,
}

/// Reads one line, appending at most `limit` bytes to `buffer`.
///
/// The buffer is always cleared first. When a line is over the limit, its
/// bytes are discarded through the next newline and [`ReadLine::TooLong`]
/// is returned; the stream stays positioned at the next line.
pub(crate) fn read_line_bounded<R: BufRead>(
    reader: &mut R,
    limit: usize,
    buffer: &mut Vec<u8>,
) -> io::Result<ReadLine> {
    buffer.clear();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if buffer.is_empty() {
                ReadLine::Eof
            } else {
                let line = std::mem::take(buffer);
                ReadLine::Line(trim_carriage_return(line))
            });
        }

        if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
            if buffer.len() + newline > limit {
                reader.consume(newline + 1);
                buffer.clear();
                return Ok(ReadLine::TooLong);
            }
            buffer.extend_from_slice(&available[..newline]);
            reader.consume(newline + 1);
            let line = std::mem::take(buffer);
            return Ok(ReadLine::Line(trim_carriage_return(line)));
        }

        if buffer.len() + available.len() > limit {
            let consumed = available.len();
            reader.consume(consumed);
            discard_to_newline(reader)?;
            buffer.clear();
            return Ok(ReadLine::TooLong);
        }

        let consumed = available.len();
        buffer.extend_from_slice(available);
        reader.consume(consumed);
    }
}

fn discard_to_newline<R: BufRead>(reader: &mut R) -> io::Result<()> {
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(());
        }
        if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
            reader.consume(newline + 1);
            return Ok(());
        }
        let consumed = available.len();
        reader.consume(consumed);
    }
}

fn trim_carriage_return(mut line: Vec<u8>) -> Vec<u8> {
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn reads_lines_without_the_newline() {
        let mut reader = Cursor::new(b"one\r\ntwo\n".to_vec());
        let mut buffer = Vec::new();
        assert_eq!(
            read_line_bounded(&mut reader, 1024, &mut buffer).unwrap(),
            ReadLine::Line(b"one".to_vec())
        );
        assert_eq!(
            read_line_bounded(&mut reader, 1024, &mut buffer).unwrap(),
            ReadLine::Line(b"two".to_vec())
        );
        assert_eq!(
            read_line_bounded(&mut reader, 1024, &mut buffer).unwrap(),
            ReadLine::Eof
        );
    }

    #[test]
    fn reads_a_final_line_without_a_newline() {
        let mut reader = Cursor::new(b"tail".to_vec());
        let mut buffer = Vec::new();
        assert_eq!(
            read_line_bounded(&mut reader, 1024, &mut buffer).unwrap(),
            ReadLine::Line(b"tail".to_vec())
        );
    }

    #[test]
    fn rejects_and_discards_an_over_long_line() {
        let mut reader = Cursor::new(b"123456789\nok\n".to_vec());
        let mut buffer = Vec::new();
        assert_eq!(
            read_line_bounded(&mut reader, 4, &mut buffer).unwrap(),
            ReadLine::TooLong
        );
        assert_eq!(
            read_line_bounded(&mut reader, 4, &mut buffer).unwrap(),
            ReadLine::Line(b"ok".to_vec())
        );
    }

    #[test]
    fn over_long_without_a_newline_is_discarded_to_eof() {
        let mut reader = Cursor::new(b"123456789".to_vec());
        let mut buffer = Vec::new();
        assert_eq!(
            read_line_bounded(&mut reader, 4, &mut buffer).unwrap(),
            ReadLine::TooLong
        );
        assert_eq!(
            read_line_bounded(&mut reader, 4, &mut buffer).unwrap(),
            ReadLine::Eof
        );
    }

    #[test]
    fn buffer_is_not_left_with_partial_data() {
        let mut reader = Cursor::new(b"123456789\nok\n".to_vec());
        let mut buffer = Vec::new();
        let _ = read_line_bounded(&mut reader, 4, &mut buffer).unwrap();
        assert!(buffer.is_empty());
    }
}
