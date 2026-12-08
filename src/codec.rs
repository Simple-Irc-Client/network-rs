//! Newline framing and text encoding shared by IRC and DCC CHAT.

use encoding_rs::EncoderResult;

/// A peer that never terminates a line must not grow the buffer without bound.
pub const MAX_RECEIVE_BUFFER: usize = 2 * 1024 * 1024;

/// `?` plus the escape sequence a stateful encoding needs to return to ASCII.
const MAX_REPLACEMENT_BYTES: usize = 8;

/// Text encoding of a connection, used both ways. Characters it cannot hold are sent as `?`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Encoding(&'static encoding_rs::Encoding);

impl Default for Encoding {
    fn default() -> Self {
        Self::UTF_8
    }
}

impl Encoding {
    pub const UTF_8: Self = Self(encoding_rs::UTF_8);

    /// Looks a label up the way browsers do: `utf8`, `latin1`, `CP1251`, `KOI8-R`, `iso-2022-jp`…
    pub fn for_label(label: &str) -> Option<Self> {
        encoding_rs::Encoding::for_label(label.trim().as_bytes()).map(Self)
    }

    fn decode(self, bytes: &[u8]) -> String {
        self.0.decode_without_bom_handling(bytes).0.into_owned()
    }

    pub fn encode(self, text: &str) -> Vec<u8> {
        let mut encoder = self.0.new_encoder();
        let mut output = Vec::with_capacity(text.len() + 8);
        let mut remaining = text;
        loop {
            let (result, read) =
                encoder.encode_from_utf8_to_vec_without_replacement(remaining, &mut output, true);
            remaining = &remaining[read..];
            match result {
                EncoderResult::InputEmpty => return output,
                EncoderResult::OutputFull => output.reserve(remaining.len() * 4 + 8),
                // Through the encoder, so a stateful one (ISO-2022-JP) switches back to ASCII first
                EncoderResult::Unmappable(_) => {
                    output.reserve(MAX_REPLACEMENT_BYTES);
                    let (replaced, _) = encoder.encode_from_utf8_to_vec_without_replacement(
                        "?",
                        &mut output,
                        false,
                    );
                    debug_assert_eq!(replaced, EncoderResult::InputEmpty);
                }
            }
        }
    }
}

#[derive(Default)]
pub struct LineBuffer {
    pending: Vec<u8>,
}

impl LineBuffer {
    pub fn extend(&mut self, data: &[u8]) {
        self.pending.extend_from_slice(data);
    }

    /// Bytes of the unterminated line still waiting for its newline.
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// Next complete non-empty line, without its terminator.
    ///
    /// RFC 1459 mandates CRLF, but some servers and bouncers send a bare LF, so both are accepted.
    pub fn next_line(&mut self, encoding: Encoding) -> Option<String> {
        loop {
            let newline = self.pending.iter().position(|&b| b == b'\n')?;
            let mut line: Vec<u8> = self.pending.drain(..=newline).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if !line.is_empty() {
                return Some(encoding.decode(&line));
            }
        }
    }
}

/// Removes CR and LF, so one outgoing line can never become two (line injection).
pub fn strip_crlf(s: &str) -> String {
    s.chars().filter(|&c| c != '\r' && c != '\n').collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_on_crlf() {
        let mut buf = LineBuffer::default();
        buf.extend(b"PING :foo\r\nPONG :bar\r\n");
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PING :foo"));
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PONG :bar"));
        assert_eq!(buf.next_line(Encoding::UTF_8), None);
    }

    #[test]
    fn drops_empty_lines() {
        let mut buf = LineBuffer::default();
        buf.extend(b"\r\n\r\nPING\r\n");
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PING"));
        assert_eq!(buf.next_line(Encoding::UTF_8), None);
    }

    #[test]
    fn splits_on_bare_lf() {
        let mut buf = LineBuffer::default();
        buf.extend(b"PING :foo\nPONG :bar\n");
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PING :foo"));
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PONG :bar"));
        assert_eq!(buf.next_line(Encoding::UTF_8), None);
    }

    #[test]
    fn handles_mixed_crlf_and_lf() {
        let mut buf = LineBuffer::default();
        buf.extend(b"A :crlf\r\nB :lf\nC :crlf\r\n");
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("A :crlf"));
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("B :lf"));
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("C :crlf"));
        assert_eq!(buf.next_line(Encoding::UTF_8), None);
    }

    #[test]
    fn handles_partial_lines() {
        let mut buf = LineBuffer::default();
        buf.extend(b"PING :fo");
        assert!(buf.next_line(Encoding::UTF_8).is_none());
        buf.extend(b"o\r\n");
        assert_eq!(buf.next_line(Encoding::UTF_8).as_deref(), Some("PING :foo"));
    }

    #[test]
    fn len_counts_only_the_unterminated_tail() {
        let mut buf = LineBuffer::default();
        buf.extend(b"PING\r\nPAR");
        while buf.next_line(Encoding::UTF_8).is_some() {}
        assert_eq!(buf.len(), 3);
    }

    #[test]
    fn decodes_latin1_bytes_as_code_points() {
        let mut buf = LineBuffer::default();
        buf.extend(b"caf\xe9\r\n");
        assert_eq!(
            buf.next_line(Encoding::for_label("latin1").unwrap())
                .as_deref(),
            Some("café")
        );
    }

    #[test]
    fn decodes_bytes_in_the_named_encoding() {
        let mut buf = LineBuffer::default();
        buf.extend(b"\xcf\xf0\xe8\xe2\xe5\xf2\r\n");
        let cp1251 = Encoding::for_label("CP1251").unwrap();
        assert_eq!(buf.next_line(cp1251).as_deref(), Some("Привет"));
    }

    #[test]
    fn encodes_text_in_the_named_encoding() {
        let latin1 = Encoding::for_label("latin1").unwrap();
        assert_eq!(latin1.encode("café"), b"caf\xe9");
    }

    #[test]
    fn replaces_characters_the_encoding_cannot_hold() {
        let latin1 = Encoding::for_label("latin1").unwrap();
        assert_eq!(latin1.encode("a€?b☃"), b"a\x80?b?");
    }

    #[test]
    fn returns_a_stateful_encoding_to_ascii_after_a_replacement() {
        let jis = Encoding::for_label("iso-2022-jp").unwrap();
        let encoded = jis.encode("日☃x");
        assert!(encoded.ends_with(b"\x1b(B?x"), "got {encoded:?}");
    }

    #[test]
    fn recognises_the_labels_the_app_uses() {
        for label in [
            "utf8",
            "CP1251",
            "CP1252",
            "CP1254",
            "KOI8-R",
            "iso-2022-jp",
            "latin1",
        ] {
            assert!(Encoding::for_label(label).is_some(), "{label}");
        }
    }

    #[test]
    fn rejects_an_unknown_label() {
        assert!(Encoding::for_label("klingon").is_none());
    }

    #[test]
    fn strip_crlf_removes_both() {
        assert_eq!(strip_crlf("a\r\nb\nc\rd"), "abcd");
    }
}
