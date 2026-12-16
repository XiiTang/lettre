//! SMTP client
//!
//! `SmtpConnection` allows manually sending SMTP commands.
//!
//! ```rust,no_run
//! # use std::error::Error;
//!
//! # #[cfg(feature = "smtp-transport")]
//! # fn main() -> Result<(), Box<dyn Error>> {
//! use lettre::transport::smtp::{
//!     SMTP_PORT, client::SmtpConnection, commands::*, extension::ClientId,
//! };
//!
//! let hello = ClientId::Domain("my_hostname".to_owned());
//! let mut client = SmtpConnection::connect(&("localhost", SMTP_PORT), None, &hello, None, None)?;
//! client.command(Mail::new(Some("user@example.com".parse()?), vec![]))?;
//! client.command(Rcpt::new("user@example.org".parse()?, vec![]))?;
//! client.command(Data)?;
//! client.message("Test email".as_bytes())?;
//! client.command(Quit)?;
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "serde")]
use std::fmt::Debug;

#[cfg(any(feature = "tokio1", feature = "async-std1"))]
pub use self::async_connection::AsyncSmtpConnection;
#[cfg(any(feature = "tokio1", feature = "async-std1"))]
#[allow(deprecated)]
pub use self::async_net::AsyncNetworkStream;
#[cfg(feature = "tokio1")]
pub use self::async_net::AsyncTokioStream;
use self::net::NetworkStream;
#[cfg(any(feature = "native-tls", feature = "rustls", feature = "boring-tls"))]
pub(super) use self::tls::InnerTlsParameters;
#[cfg(any(feature = "native-tls", feature = "rustls", feature = "boring-tls"))]
pub use self::tls::TlsVersion;
pub use self::{
    connection::SmtpConnection,
    tls::{Certificate, CertificateStore, Identity, Tls, TlsParameters, TlsParametersBuilder},
};

#[cfg(any(feature = "tokio1", feature = "async-std1"))]
mod async_connection;
#[cfg(any(feature = "tokio1", feature = "async-std1"))]
mod async_net;
mod connection;
mod net;
mod tls;

/// Total bytes cap on an SMTP response (Postfix `smtp_response_limit`).
///
/// There is no separate cap on the length of a single line: some servers
/// (e.g. Microsoft 365) send reply lines well over the 512 bytes of
/// RFC 5321, and every line read is bounded by what is left of this cap.
pub(super) const MAX_RESPONSE_BYTES: usize = 100_000;

/// The codec used for transparency
#[derive(Debug)]
struct ClientCodec {
    status: CodecStatus,
}

impl ClientCodec {
    /// Creates a new client codec
    pub(crate) fn new() -> Self {
        Self {
            status: CodecStatus::StartOfNewLine,
        }
    }

    /// Adds transparency ("dot stuffing"), as required by RFC 5321 section 4.5.2.
    ///
    /// A line of the message body that starts with a `.` gets a second `.`
    /// prepended. Besides CRLF, a bare CR or a bare LF is also treated as a line
    /// boundary, so that a body which was not normalized to CRLF (e.g. raw bytes
    /// containing Unix line endings) cannot smuggle an unstuffed `.` past a
    /// server that accepts bare line endings as line terminators.
    fn encode(&mut self, frame: &[u8], buf: &mut Vec<u8>) {
        for &b in frame {
            if b == b'.' && !matches!(self.status, CodecStatus::MiddleOfLine) {
                buf.push(b'.');
            }
            buf.push(b);
            self.status = match (b, self.status) {
                (b'\r', _) => CodecStatus::StartingNewLine,
                (b'\n', CodecStatus::StartingNewLine) => CodecStatus::StartOfNewLine,
                (b'\n', _) => CodecStatus::AfterBareLf,
                _ => CodecStatus::MiddleOfLine,
            };
        }
    }

    /// Returns the sequence ending the mail data, whose first CRLF ends an unterminated last line
    ///
    /// Only a CRLF ends the last line here: a server that doesn't take a bare
    /// CR or LF for a line ending is still in the middle of a line after one.
    fn terminator(&self) -> &'static [u8] {
        match self.status {
            CodecStatus::StartOfNewLine => b".\r\n",
            CodecStatus::MiddleOfLine | CodecStatus::StartingNewLine | CodecStatus::AfterBareLf => {
                b"\r\n.\r\n"
            }
        }
    }
}

#[derive(Debug, Copy, Clone)]
enum CodecStatus {
    /// We are past the first character of the current line
    MiddleOfLine,
    /// We just read a `\r` character
    StartingNewLine,
    /// We just read a `\n` character that wasn't preceded by a `\r`
    AfterBareLf,
    /// We are at the start of a new line, after a CRLF
    StartOfNewLine,
}

/// CRLF, line, transfer-mode and total-byte validation shared by DATA and BDAT.
#[derive(Clone, Copy, Debug)]
pub struct BodyValidator {
    maximum: Option<usize>,
    total: usize,
    line: usize,
    previous: Option<u8>,
    allow_eight_bit: bool,
    failed: bool,
}
impl BodyValidator {
    /// Create a text validator with an optional cumulative byte bound for the negotiated envelope mode.
    pub fn new(maximum: Option<usize>, allow_eight_bit: bool) -> Self {
        Self {
            maximum,
            total: 0,
            line: 0,
            previous: None,
            allow_eight_bit,
            failed: false,
        }
    }
    /// Validate one text chunk without retaining or transforming it.
    pub fn validate(&mut self, bytes: &[u8]) -> Result<(), crate::transport::smtp::Error> {
        use crate::transport::smtp::error;
        if self.failed {
            return Err(error::client("SMTP DATA encoder is retired"));
        }
        self.failed = true;
        self.total = self
            .total
            .checked_add(bytes.len())
            .filter(|n| self.maximum.is_none_or(|maximum| *n <= maximum))
            .ok_or_else(|| error::client("SMTP DATA exceeds its byte limit"))?;
        for &byte in bytes {
            if byte == 0
                || !self.allow_eight_bit && !byte.is_ascii()
                || byte == b'\n' && self.previous != Some(b'\r')
                || self.previous == Some(b'\r') && byte != b'\n'
            {
                return Err(error::client(
                    "SMTP DATA violates the envelope or CRLF framing",
                ));
            }
            self.line += 1;
            // Even a nonfinal chunk must leave room to finish this line.
            let remaining = match byte {
                b'\n' => 0,
                b'\r' => 1,
                _ => 2,
            };
            if self.line + remaining > 1000 {
                return Err(error::client("SMTP DATA line exceeds 1000 bytes"));
            }
            if byte == b'\n' {
                self.line = 0;
            }
            self.previous = Some(byte);
        }
        self.failed = false;
        Ok(())
    }
    /// Validate the end of a text message without normalizing it.
    pub fn finish(mut self) -> Result<(), crate::transport::smtp::Error> {
        self.failed |= self.total != 0 && self.previous != Some(b'\n');
        if self.failed {
            return Err(crate::transport::smtp::error::client(
                "Incomplete SMTP DATA",
            ));
        }
        Ok(())
    }
}

/// Incremental DATA transparency using the existing SMTP codec, for `write_data`.
struct DataEncoder {
    codec: ClientCodec,
    validator: BodyValidator,
}
impl DataEncoder {
    /// Create a DATA encoder with an optional cumulative byte bound for the negotiated envelope mode.
    fn new(maximum: Option<usize>, allow_eight_bit: bool) -> Self {
        Self {
            codec: ClientCodec::new(),
            validator: BodyValidator::new(maximum, allow_eight_bit),
        }
    }
    /// Validate and encode one chunk; no body is retained.
    fn encode(&mut self, bytes: &[u8]) -> Result<Vec<u8>, crate::transport::smtp::Error> {
        self.validator.validate(bytes)?;
        let mut output = Vec::with_capacity(bytes.len().checked_mul(2).ok_or_else(|| {
            crate::transport::smtp::error::client("SMTP DATA chunk is too large")
        })?);
        self.codec.encode(bytes, &mut output);
        Ok(output)
    }
    /// Finish the message and return its exact protocol terminator.
    fn finish(self) -> Result<&'static [u8], crate::transport::smtp::Error> {
        self.validator.finish()?;
        Ok(self.codec.terminator())
    }
}

/// Returns the string replacing all the CRLF with "\<CRLF\>"
/// Used for debug displays
#[cfg(feature = "tracing")]
pub(super) fn escape_crlf(string: &str) -> String {
    string.replace("\r\n", "<CRLF>")
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn text_prefix_must_fit_with_its_terminator() {
        let mut body = BodyValidator::new(None, false);
        body.validate(&[b'a'; 998]).unwrap();
        let mut overlong = body;
        assert!(overlong.validate(b"a").is_err());
        assert!(overlong.validate(b"\r\n").is_err());
        body.validate(b"\r").unwrap();
        body.validate(b"\n").unwrap();
        body.finish().unwrap();
    }

    #[test]
    fn test_codec() {
        let mut buf = Vec::new();
        let mut codec = ClientCodec::new();

        codec.encode(b".\r\n", &mut buf);
        codec.encode(b"test\r\n", &mut buf);
        codec.encode(b"test\r\n\r\n", &mut buf);
        codec.encode(b".\r\n", &mut buf);
        codec.encode(b"\r\ntest", &mut buf);
        codec.encode(b"te\r\n.\r\nst", &mut buf);
        codec.encode(b"test", &mut buf);
        codec.encode(b"test.", &mut buf);
        codec.encode(b"test\n", &mut buf);
        codec.encode(b".test\n", &mut buf);
        codec.encode(b"test", &mut buf);
        codec.encode(b"test", &mut buf);
        codec.encode(b"test\r\n", &mut buf);
        codec.encode(b".test\r\n", &mut buf);
        codec.encode(b"test.\r\n", &mut buf);
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "..\r\ntest\r\ntest\r\n\r\n..\r\n\r\ntestte\r\n..\r\nsttesttest.test\n..test\ntesttesttest\r\n..test\r\ntest.\r\n"
        );
    }

    #[test]
    fn test_codec_terminator() {
        let terminator = |parts: &[&[u8]]| {
            let mut codec = ClientCodec::new();
            for part in parts {
                codec.encode(part, &mut Vec::new());
            }
            codec.terminator()
        };

        assert_eq!(terminator(&[]), b".\r\n");
        assert_eq!(terminator(&[b"test\r\n"]), b".\r\n");
        assert_eq!(terminator(&[b"test\r", b"\n"]), b".\r\n");
        assert_eq!(terminator(&[b"test"]), b"\r\n.\r\n");
        assert_eq!(terminator(&[b"test\r"]), b"\r\n.\r\n");
        assert_eq!(terminator(&[b"test\n"]), b"\r\n.\r\n");
        // A bare CR or LF starts a line as far as dots go, but it doesn't end
        // the last line of the data
        assert_eq!(terminator(&[b"test\r\n\n"]), b"\r\n.\r\n");
        assert_eq!(terminator(&[b"test\r\n\r"]), b"\r\n.\r\n");
        assert_eq!(terminator(&[b"test\n\r\n"]), b".\r\n");
        assert_eq!(terminator(&[b"test\r\r\n"]), b".\r\n");
    }

    #[test]
    fn test_codec_bare_lf_is_dot_stuffed() {
        // A `.` at the start of a line delimited by a bare LF (or bare CR) must
        // still be dot-stuffed, otherwise `\n.\n` could be interpreted as the
        // end of DATA by servers that accept bare line endings (SMTP smuggling).
        let mut buf = Vec::new();
        let mut codec = ClientCodec::new();
        codec.encode(b"hello\n.\nworld", &mut buf);
        assert_eq!(String::from_utf8(buf).unwrap(), "hello\n..\nworld");

        let mut buf = Vec::new();
        let mut codec = ClientCodec::new();
        codec.encode(b"hello\r.\rworld", &mut buf);
        assert_eq!(String::from_utf8(buf).unwrap(), "hello\r..\rworld");
    }

    #[test]
    fn data_encoder_handles_crlf_split_and_terminal_errors() {
        let mut encoder = DataEncoder::new(Some(100), false);
        let mut out = encoder.encode(b".a\r").unwrap();
        out.extend(encoder.encode(b"\n.").unwrap());
        out.extend(encoder.encode(b"b\r\n").unwrap());
        out.extend(encoder.finish().unwrap());
        assert_eq!(out, b"..a\r\n..b\r\n.\r\n");
        let mut encoder = DataEncoder::new(Some(3), false);
        assert!(encoder.encode(b"1234").is_err());
        assert!(encoder.encode(b"\r\n").is_err());
        assert!(encoder.finish().is_err());
        let mut encoder = DataEncoder::new(Some(100), false);
        assert!(encoder.encode(b"bad\n").is_err());
        let mut encoder = DataEncoder::new(Some(100), false);
        assert!(encoder.encode(&[0xff]).is_err());
    }

    #[test]
    fn data_encoder_optional_bound_keeps_validation() {
        let mut encoder = DataEncoder::new(None, false);
        for _ in 0..10000 {
            encoder.encode(b"body\r\n").unwrap();
        }
        assert_eq!(encoder.finish().unwrap(), b".\r\n");
        assert!(
            DataEncoder::new(Some(5), false)
                .encode(b"body\r\n")
                .is_err()
        );
        assert!(DataEncoder::new(None, false).encode(b"body\n").is_err());
    }

    #[test]
    #[cfg(feature = "tracing")]
    fn test_escape_crlf() {
        assert_eq!(escape_crlf("\r\n"), "<CRLF>");
        assert_eq!(escape_crlf("EHLO my_name\r\n"), "EHLO my_name<CRLF>");
        assert_eq!(
            escape_crlf("EHLO my_name\r\nSIZE 42\r\n"),
            "EHLO my_name<CRLF>SIZE 42<CRLF>"
        );
    }
}
