#![cfg(all(feature = "smtp-transport", feature = "tokio1"))]
use lettre::transport::smtp::client::AsyncSmtpConnection;
use tokio1_crate::{
    self as tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[tokio::test]
async fn rejected_reply_is_data_and_handoff_preserves_next_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    peer.write_all(b"550-no user\r\n550 rejected\r\nNEXT")
        .await
        .unwrap();
    let mut client = AsyncSmtpConnection::from_transport(Box::new(socket));
    let reply = client.read_response_fact().await.unwrap();
    assert_eq!(u16::from(reply.code()), 550);
    assert_eq!(reply.message().collect::<Vec<_>>(), ["no user", "rejected"]);
    let mut socket = client.into_transport().unwrap();
    let mut next = [0; 4];
    socket.read_exact(&mut next).await.unwrap();
    assert_eq!(&next, b"NEXT");
    drop(socket);
    let mut extra = Vec::new();
    peer.read_to_end(&mut extra).await.unwrap();
    assert!(extra.is_empty(), "drop must not send QUIT or RSET");
}
#[tokio::test]
async fn malformed_and_oversized_replies_fail_without_echoing_input() {
    for bytes in [
        b"550-first\r\n250 changed\r\n".to_vec(),
        b"250"
            .iter()
            .copied()
            .chain(vec![b'X'; 2000])
            .chain(b"\r\n".iter().copied())
            .collect(),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        peer.write_all(&bytes).await.unwrap();
        let mut client = AsyncSmtpConnection::from_transport(Box::new(socket));
        let error = client.read_response_fact().await.unwrap_err().to_string();
        assert!(!error.contains("first"));
        assert!(!error.contains("XXXX"));
    }
}
#[tokio::test]
async fn final_reply_may_omit_text() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    peer.write_all(b"250\r\n").await.unwrap();
    let mut client = AsyncSmtpConnection::from_transport(Box::new(socket));
    assert_eq!(
        u16::from(client.read_response_fact().await.unwrap().code()),
        250
    );
}

#[test]
fn chunked_text_validation_has_no_dot_transparency_or_chunk_boundary_assumptions() {
    use lettre::transport::smtp::client::BodyValidator;
    let mut body = BodyValidator::new(Some(100), false);
    body.validate(b"a\r").unwrap();
    body.validate(b"\n.dot\r\n").unwrap();
    body.finish().unwrap();
    let mut body = BodyValidator::new(Some(100), true);
    body.validate(b"unfinished").unwrap();
    assert!(body.finish().is_err());
}

/// A transport whose writes fail once `fail_after` bytes were taken, and
/// whose reads return `replies` and then wait.
#[derive(Debug)]
struct Scripted {
    replies: std::io::Cursor<Vec<u8>>,
    fail_after: usize,
    taken: usize,
}
impl tokio::io::AsyncRead for Scripted {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let position = self.replies.position() as usize;
        let rest = &self.replies.get_ref()[position..];
        if rest.is_empty() {
            return std::task::Poll::Pending;
        }
        let count = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..count]);
        self.replies.set_position((position + count) as u64);
        std::task::Poll::Ready(Ok(()))
    }
}
impl tokio::io::AsyncWrite for Scripted {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.taken + buf.len() > self.fail_after {
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        self.taken += buf.len();
        std::task::Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}
impl lettre::transport::smtp::client::AsyncTokioStream for Scripted {
    fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

#[tokio::test]
async fn pipeline_reports_each_flushed_command_and_none_after_a_write_error() {
    let commands: [(&[u8], Option<&[u8]>); 3] = [
        (b"MAIL FROM:<a@test>\r\n", None),
        (b"RCPT TO:<b@test>\r\n", None),
        (b"BDAT 3 LAST\r\n", Some(b"abc")),
    ];
    let all: usize = commands
        .iter()
        .map(|(line, payload)| line.len() + payload.map_or(0, <[u8]>::len))
        .sum();
    let replies = b"250 a\r\n250 b\r\n250 c\r\n".to_vec();
    let run = |fail_after| {
        let replies = replies.clone();
        async move {
            let mut client = AsyncSmtpConnection::from_transport(Box::new(Scripted {
                replies: std::io::Cursor::new(replies),
                fail_after,
                taken: 0,
            }));
            let mut written = Vec::new();
            let result = client
                .pipeline(&commands, |_| true, |index| written.push(index))
                .await;
            (result, written)
        }
    };
    let (result, written) = run(all).await;
    assert_eq!(result.unwrap(), 3);
    assert_eq!(written, [0, 1, 2]);
    // The third command's line is taken, its payload is refused.
    let (result, written) = run(all - 1).await;
    assert!(result.is_err());
    assert_eq!(written, [0, 1]);
}
