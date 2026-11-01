use std::{fmt::Display, net::IpAddr, time::Duration};

use futures_util::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

#[cfg(feature = "tokio1")]
use super::async_net::AsyncTokioStream;
#[allow(deprecated)]
use super::{
    ClientCodec, MAX_RESPONSE_BYTES, MAX_RESPONSE_LINE_BYTES, TlsParameters,
    async_net::AsyncNetworkStream,
};
use crate::{
    Envelope,
    transport::smtp::{
        authentication::{Credentials, Mechanism},
        commands::{Auth, Data, Ehlo, Mail, Noop, Quit, Rcpt, Starttls},
        error,
        error::Error,
        extension::{ClientId, Extension, MailBodyParameter, MailParameter, ServerInfo},
        response::{Response, parse_response},
    },
};

macro_rules! try_smtp (
    ($err: expr, $client: ident) => ({
        match $err {
            Ok(val) => val,
            Err(err) => {
                $client.abort().await;
                return Err(From::from(err))
            },
        }
    })
);

/// Structure that implements the SMTP client
pub struct AsyncSmtpConnection {
    /// TCP stream between client and server
    /// Value is None before connection
    #[allow(deprecated)]
    stream: BufReader<AsyncNetworkStream>,
    /// Panic state
    panic: bool,
    /// Information about the server
    server_info: ServerInfo,
}

impl AsyncSmtpConnection {
    /// Adopt a transport without greeting, EHLO, authentication or implicit close.
    /// The owner explicitly drives negotiation and may use its own TLS provider.
    #[cfg(feature = "tokio1")]
    pub fn from_transport(stream: Box<dyn AsyncTokioStream>) -> Self {
        #[allow(deprecated)]
        let stream = AsyncNetworkStream::use_existing_tokio1(stream);
        Self {
            stream: BufReader::with_capacity(1, stream),
            panic: false,
            server_info: ServerInfo::default(),
        }
    }

    /// Return a caller-supplied transport after a completed STARTTLS response.
    /// Buffered plaintext cannot be discarded at a security boundary.
    #[cfg(feature = "tokio1")]
    pub fn into_transport(self) -> Result<Box<dyn AsyncTokioStream>, Error> {
        if !self.stream.buffer().is_empty() {
            return Err(error::response("Unread plaintext at transport handoff"));
        }
        self.stream.into_inner().into_existing_tokio1()
    }

    /// Write an already validated command/chunk without reading a reply.
    /// This supports explicit pipelining, BDAT and private SASL exchanges.
    /// No command, payload or credential bytes are logged.
    pub async fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.write(bytes).await
    }

    /// Send DATA content from an asynchronous source with a strict byte bound.
    /// Preserves CRLF input and uses the same transparency codec as `message`.
    /// Invalid or interrupted input retires the caller's connection; no RSET,
    /// QUIT, normalization or resubmission is performed here.
    pub async fn write_data<R: futures_io::AsyncRead + Unpin>(
        &mut self,
        mut source: R,
        maximum: usize,
    ) -> Result<(), Error> {
        let mut encoder = super::DataEncoder::new(Some(maximum), true);
        let mut input = [0u8; 8192];
        loop {
            let count = source.read(&mut input).await.map_err(error::network)?;
            if count == 0 {
                break;
            }
            self.write(&encoder.encode(&input[..count])?).await?;
        }
        self.write(encoder.finish()?).await
    }

    /// Read one bounded reply without converting remote rejection into an error.
    /// The bytes it was read from are zeroed; the caller must keep
    /// authentication responses on its private path.
    pub async fn read_response_fact(&mut self) -> Result<Response, Error> {
        Self::read_reply(&mut self.stream).await
    }
    async fn read_reply<R: futures_io::AsyncBufRead + Unpin>(
        reader: &mut R,
    ) -> Result<Response, Error> {
        let mut buffer = zeroize::Zeroizing::new(Vec::with_capacity(512));
        loop {
            let start = buffer.len();
            let limit = MAX_RESPONSE_LINE_BYTES.min(MAX_RESPONSE_BYTES.saturating_sub(start));
            if limit == 0 {
                return Err(error::unparsed(
                    buffer,
                    false,
                    "SMTP response exceeds its limit",
                ));
            }
            let count = (&mut *reader)
                .take((limit + 1) as u64)
                .read_until(b'\n', &mut buffer)
                .await
                .map_err(error::network)?;
            if count == 0 {
                return Err(error::unparsed(buffer, true, "Incomplete SMTP response"));
            }
            if count > limit || !buffer[start..].ends_with(b"\r\n") {
                return Err(error::unparsed(
                    buffer,
                    count <= limit,
                    "SMTP response exceeds limits or lacks CRLF",
                ));
            }
            let Ok(text) = std::str::from_utf8(&buffer) else {
                return Err(error::unparsed(buffer, true, "SMTP response is not UTF-8"));
            };
            match parse_response(text) {
                Ok((remaining, response)) if remaining.is_empty() => return Ok(response),
                Err(nom::Err::Incomplete(_)) => {}
                _ => return Err(error::unparsed(buffer, true, "Invalid SMTP response")),
            }
        }
    }

    /// Drive pipeline writing and ordered reply parsing together. The callback
    /// sees each validated reply immediately, including replies before an I/O
    /// error. Returning false stops the writer (for example after SMTP 421).
    /// `written` receives each command's index once its line and payload were
    /// written and flushed, in order, and never after a write error.
    /// Cancellation drops both borrowed halves; the caller retires the transport.
    pub async fn pipeline<F, W>(
        &mut self,
        commands: &[(&[u8], Option<&[u8]>)],
        mut response: F,
        mut written: W,
    ) -> Result<usize, Error>
    where
        F: FnMut(Response) -> bool,
        W: FnMut(usize),
    {
        let (read, mut write) = (&mut self.stream).split();
        let mut read = BufReader::with_capacity(1, read);
        let writer = async {
            for (index, (line, payload)) in commands.iter().enumerate() {
                write.write_all(line).await.map_err(error::network)?;
                if let Some(payload) = payload {
                    write.write_all(payload).await.map_err(error::network)?;
                }
                write.flush().await.map_err(error::network)?;
                written(index);
            }
            Ok::<(), Error>(())
        };
        let reader = async {
            for index in 0..commands.len() {
                if !response(Self::read_reply(&mut read).await?) {
                    return Ok::<_, Error>((index + 1, true));
                }
            }
            Ok((commands.len(), false))
        };
        futures_util::pin_mut!(writer, reader);
        match futures_util::future::select(writer, reader).await {
            futures_util::future::Either::Left((written, reading)) => {
                written?;
                reading.await.map(|(count, _)| count)
            }
            futures_util::future::Either::Right((replies, writing)) => {
                let (count, stopped) = replies?;
                if !stopped {
                    writing.await?;
                }
                Ok(count)
            }
        }
    }
    /// Get information about the server
    pub fn server_info(&self) -> &ServerInfo {
        &self.server_info
    }

    /// Connects with existing async stream
    ///
    /// Sends EHLO and parses server information
    #[cfg(feature = "tokio1")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tokio1")))]
    pub async fn connect_with_transport(
        stream: Box<dyn AsyncTokioStream>,
        hello_name: &ClientId,
    ) -> Result<AsyncSmtpConnection, Error> {
        #[allow(deprecated)]
        let stream = AsyncNetworkStream::use_existing_tokio1(stream);
        Self::connect_impl(stream, hello_name).await
    }

    /// Connects to the configured server
    ///
    /// If `tls_parameters` is `Some`, then the connection will use Implicit TLS (sometimes
    /// referred to as `SMTPS`). See also [`AsyncSmtpConnection::starttls`].
    ///
    /// If `local_address` is `Some`, then the address provided shall be used to bind the
    /// connection to a specific local address using [`tokio1_crate::net::TcpSocket::bind`].
    ///
    /// Sends EHLO and parses server information
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use lettre::transport::smtp::{client::{AsyncSmtpConnection, TlsParameters}, extension::ClientId};
    /// # use tokio1_crate::{self as tokio, net::ToSocketAddrs as _};
    /// #
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let connection = AsyncSmtpConnection::connect_tokio1(
    ///     ("example.com", 465),
    ///     Some(Duration::from_secs(60)),
    ///     &ClientId::default(),
    ///     Some(TlsParameters::new("example.com".to_owned())?),
    ///     None,
    /// )
    /// .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "tokio1")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tokio1")))]
    pub async fn connect_tokio1<T: tokio1_crate::net::ToSocketAddrs>(
        server: T,
        timeout: Option<Duration>,
        hello_name: &ClientId,
        tls_parameters: Option<TlsParameters>,
        local_address: Option<IpAddr>,
    ) -> Result<AsyncSmtpConnection, Error> {
        #[allow(deprecated)]
        let stream =
            AsyncNetworkStream::connect_tokio1(server, timeout, tls_parameters, local_address)
                .await?;
        Self::connect_impl(stream, hello_name).await
    }

    /// Connects to the configured server
    ///
    /// Sends EHLO and parses server information
    #[cfg(feature = "async-std1")]
    #[cfg_attr(docsrs, doc(cfg(feature = "async-std1")))]
    pub async fn connect_asyncstd1<T: async_std::net::ToSocketAddrs>(
        server: T,
        timeout: Option<Duration>,
        hello_name: &ClientId,
        tls_parameters: Option<TlsParameters>,
    ) -> Result<AsyncSmtpConnection, Error> {
        #[allow(deprecated)]
        let stream = AsyncNetworkStream::connect_asyncstd1(server, timeout, tls_parameters).await?;
        Self::connect_impl(stream, hello_name).await
    }

    #[allow(deprecated)]
    async fn connect_impl(
        stream: AsyncNetworkStream,
        hello_name: &ClientId,
    ) -> Result<AsyncSmtpConnection, Error> {
        let stream = BufReader::new(stream);
        let mut conn = AsyncSmtpConnection {
            stream,
            panic: false,
            server_info: ServerInfo::default(),
        };
        // TODO log
        let _response = conn.read_response().await?;

        conn.ehlo(hello_name).await?;

        // Print server information
        #[cfg(feature = "tracing")]
        tracing::debug!("server {}", conn.server_info);
        Ok(conn)
    }

    pub async fn send(&mut self, envelope: &Envelope, email: &[u8]) -> Result<Response, Error> {
        // Mail
        let mut mail_options = vec![];

        // Internationalization handling
        //
        // * 8BITMIME: https://tools.ietf.org/html/rfc6152
        // * SMTPUTF8: https://tools.ietf.org/html/rfc653

        // Check for non-ascii addresses and use the SMTPUTF8 option if any.
        if envelope.has_non_ascii_addresses() {
            if !self.server_info().supports_feature(Extension::SmtpUtfEight) {
                // don't try to send non-ascii addresses (per RFC)
                return Err(error::client(
                    "Envelope contains non-ascii chars but server does not support SMTPUTF8",
                ));
            }
            mail_options.push(MailParameter::SmtpUtfEight);
        }

        // Check for non-ascii content in the message
        if !email.is_ascii() {
            if !self.server_info().supports_feature(Extension::EightBitMime) {
                return Err(error::client(
                    "Message contains non-ascii chars but server does not support 8BITMIME",
                ));
            }
            mail_options.push(MailParameter::Body(MailBodyParameter::EightBitMime));
        }

        try_smtp!(
            self.command(Mail::new(envelope.from().cloned(), mail_options))
                .await,
            self
        );

        // Recipient
        for to_address in envelope.to() {
            try_smtp!(
                self.command(Rcpt::new(to_address.clone(), vec![])).await,
                self
            );
        }

        // Data
        try_smtp!(self.command(Data).await, self);

        // Message content
        let result = try_smtp!(self.message(email).await, self);
        Ok(result)
    }

    pub fn has_broken(&self) -> bool {
        self.panic
    }

    pub fn can_starttls(&self) -> bool {
        !self.is_encrypted() && self.server_info.supports_feature(Extension::StartTls)
    }

    /// Upgrade the connection using `STARTTLS`.
    ///
    /// As described in [rfc3207]. Note that this mechanism has been deprecated in [rfc8314].
    ///
    /// [rfc3207]: https://www.rfc-editor.org/rfc/rfc3207
    /// [rfc8314]: https://www.rfc-editor.org/rfc/rfc8314
    #[allow(unused_variables)]
    pub async fn starttls(
        &mut self,
        tls_parameters: TlsParameters,
        hello_name: &ClientId,
    ) -> Result<(), Error> {
        if self.server_info.supports_feature(Extension::StartTls) {
            try_smtp!(self.command(Starttls).await, self);
            self.stream.get_mut().upgrade_tls(tls_parameters).await?;
            #[cfg(feature = "tracing")]
            tracing::debug!("connection encrypted");
            // Send EHLO again
            try_smtp!(self.ehlo(hello_name).await, self);
            Ok(())
        } else {
            Err(error::client("STARTTLS is not supported on this server"))
        }
    }

    /// Send EHLO and update server info
    async fn ehlo(&mut self, hello_name: &ClientId) -> Result<(), Error> {
        let ehlo_response = try_smtp!(self.command(Ehlo::new(hello_name.clone())).await, self);
        self.server_info = try_smtp!(ServerInfo::from_response(&ehlo_response), self);
        Ok(())
    }

    pub async fn quit(&mut self) -> Result<Response, Error> {
        Ok(try_smtp!(self.command(Quit).await, self))
    }

    pub async fn abort(&mut self) {
        // Only try to quit if we are not already broken
        if !self.panic {
            self.panic = true;
            let _ = self.command(Quit).await;
        }
        let _ = self.stream.close().await;
    }

    /// Sets the underlying stream
    #[allow(deprecated)]
    pub fn set_stream(&mut self, stream: AsyncNetworkStream) {
        self.stream = BufReader::new(stream);
    }

    /// Tells if the underlying stream is currently encrypted
    pub fn is_encrypted(&self) -> bool {
        self.stream.get_ref().is_encrypted()
    }

    /// Checks if the server is connected using the NOOP SMTP command
    pub async fn test_connected(&mut self) -> bool {
        self.command(Noop).await.is_ok()
    }

    /// Sends an AUTH command with the given mechanism, and handles the challenge if needed
    pub async fn auth(
        &mut self,
        mechanisms: &[Mechanism],
        credentials: &Credentials,
    ) -> Result<Response, Error> {
        let mechanism = self
            .server_info
            .get_auth_mechanism(mechanisms)
            .ok_or_else(|| error::client("No compatible authentication mechanism was found"))?;

        // Limit challenges to avoid blocking
        let mut challenges: u8 = 10;
        let mut response = self
            .command(Auth::new(mechanism, credentials.clone(), None)?)
            .await?;

        while challenges > 0 && response.has_code(334) {
            challenges -= 1;
            response = try_smtp!(
                self.command(Auth::new_from_response(
                    mechanism,
                    credentials.clone(),
                    &response,
                )?)
                .await,
                self
            );
        }

        if challenges == 0 {
            Err(error::response("Unexpected number of challenges"))
        } else {
            Ok(response)
        }
    }

    /// Sends the message content
    pub async fn message(&mut self, message: &[u8]) -> Result<Response, Error> {
        self.message_iter(std::iter::once(message)).await
    }

    /// Sends the message content by consuming an iterator that in its whole represents a message.
    pub async fn message_iter<I, B>(&mut self, message: I) -> Result<Response, Error>
    where
        I: Iterator<Item = B>,
        B: AsRef<[u8]>,
    {
        let mut codec = ClientCodec::new();
        for message_part in message {
            let message_part = message_part.as_ref();
            let mut out_buf = Vec::with_capacity(message_part.len());
            codec.encode(message_part, &mut out_buf);
            self.write(out_buf.as_slice()).await?;
        }
        self.write(b"\r\n.\r\n").await?;

        self.read_response().await
    }

    /// Sends an SMTP command
    pub async fn command<C: Display>(&mut self, command: C) -> Result<Response, Error> {
        self.write(command.to_string().as_bytes()).await?;
        self.read_response().await
    }

    /// Writes a string to the server
    async fn write(&mut self, string: &[u8]) -> Result<(), Error> {
        self.stream
            .get_mut()
            .write_all(string)
            .await
            .map_err(error::network)?;
        self.stream
            .get_mut()
            .flush()
            .await
            .map_err(error::network)?;

        #[cfg(feature = "tracing")]
        tracing::debug!(bytes = string.len(), "SMTP write completed");
        Ok(())
    }

    /// Gets the SMTP response
    pub async fn read_response(&mut self) -> Result<Response, Error> {
        let response = self.read_response_fact().await?;
        if response.is_positive() {
            Ok(response)
        } else {
            Err(error::code_from_response(&response))
        }
    }

    /// The X509 certificate of the server (DER encoded)
    #[cfg(any(feature = "native-tls", feature = "rustls", feature = "boring-tls"))]
    #[cfg_attr(
        docsrs,
        doc(cfg(any(feature = "native-tls", feature = "rustls", feature = "boring-tls")))
    )]
    pub fn peer_certificate(&self) -> Result<Vec<u8>, Error> {
        self.stream.get_ref().peer_certificate()
    }

    /// Currently this is only avaialable when using Boring TLS and
    /// returns the result of the verification of the TLS certificate
    /// presented by the peer, if any. Only the last error encountered
    /// during verification is presented.
    /// It can be useful when you don't want to fail outright the TLS
    /// negotiation, for example when a self-signed certificate is
    /// encountered, but still want to record metrics or log the fact.
    /// When using DANE verification, the PKI root of trust moves from
    /// the CAs to DNS, so self-signed certificates are permitted as long
    /// as the TLSA records match the leaf or issuer certificates.
    /// It cannot be called on non Boring TLS streams.
    #[cfg(feature = "boring-tls")]
    #[cfg_attr(docsrs, doc(cfg(feature = "boring-tls")))]
    pub fn tls_verify_result(&self) -> Result<(), Error> {
        self.stream.get_ref().tls_verify_result()
    }

    /// All the X509 certificates of the chain (DER encoded)
    #[cfg(any(feature = "rustls", feature = "boring-tls"))]
    #[cfg_attr(docsrs, doc(cfg(any(feature = "rustls", feature = "boring-tls"))))]
    pub fn certificate_chain(&self) -> Result<Vec<Vec<u8>>, Error> {
        self.stream.get_ref().certificate_chain()
    }
}

#[cfg(test)]
mod failure_tests {
    use super::*;
    use tokio1_crate as tokio;
    #[tokio::test]
    async fn an_unread_reply_hands_its_bytes_to_the_caller() {
        let total = [b"250-".as_slice(), &vec![b'a'; 994], b"\r\n"]
            .concat()
            .repeat(100);
        let long = [b"250 ".as_slice(), &vec![b'a'; 1100], b"\r\n"].concat();
        let cases = [
            (
                [total.as_slice(), b"250 more\r\n"].concat(),
                total,
                false,
                "SMTP response exceeds its limit",
            ),
            (
                b"250-first\r\n".to_vec(),
                b"250-first\r\n".to_vec(),
                true,
                "Incomplete SMTP response",
            ),
            (vec![], vec![], true, "Incomplete SMTP response"),
            (
                long.clone(),
                long[..1001].to_vec(),
                false,
                "SMTP response exceeds limits or lacks CRLF",
            ),
            (
                b"250 ok\n".to_vec(),
                b"250 ok\n".to_vec(),
                true,
                "SMTP response exceeds limits or lacks CRLF",
            ),
            (
                b"220-ok\r\n33".to_vec(),
                b"220-ok\r\n33".to_vec(),
                true,
                "SMTP response exceeds limits or lacks CRLF",
            ),
            (
                b"250 caf\xff\r\n".to_vec(),
                b"250 caf\xff\r\n".to_vec(),
                true,
                "SMTP response is not UTF-8",
            ),
            (
                b"250-banner\r\n334 c2VjcmV0\r\n".to_vec(),
                b"250-banner\r\n334 c2VjcmV0\r\n".to_vec(),
                true,
                "Invalid SMTP response",
            ),
        ];
        for (input, bytes, complete, reason) in cases {
            let mut reader = BufReader::with_capacity(1, futures_util::io::Cursor::new(input));
            let error = AsyncSmtpConnection::read_reply(&mut reader)
                .await
                .unwrap_err();
            let unread = error.unparsed_response().unwrap();
            assert_eq!(unread.bytes(), bytes);
            assert_eq!(unread.complete(), complete);
            assert_eq!(unread.to_string(), reason);
            assert_eq!(error.to_string(), format!("response error: {reason}"));
            assert_eq!(
                format!("{unread:?}"),
                format!(
                    "UnparsedResponse {{ reason: {reason:?}, len: {} }}",
                    bytes.len()
                )
            );
        }
    }
}
