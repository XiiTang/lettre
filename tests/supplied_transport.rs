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

/// A transport whose writes fail once `fail_after` bytes were taken. Its reads
/// return the parts of `replies`, each after a wait, and then the end once a
/// write failed or the terminator was taken.
#[derive(Debug, Default)]
struct Scripted {
    replies: std::collections::VecDeque<&'static [u8]>,
    fail_after: usize,
    taken: usize,
    failed: bool,
    waited: bool,
    /// Whether, once the terminator was taken, a flush waits or fails.
    flush: Flush,
    last: Vec<u8>,
}
#[derive(Debug, Default, Clone, Copy, PartialEq)]
enum Flush {
    #[default]
    Works,
    Waits,
    Fails,
}
impl Scripted {
    fn terminated(&self) -> bool {
        self.last.ends_with(b"\r\n.\r\n")
    }
}
impl tokio::io::AsyncRead for Scripted {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        // What decides the exchange comes after the write settled.
        let settled = self.failed || self.terminated();
        if self.flush != Flush::Works && !self.terminated() {
            return std::task::Poll::Pending;
        }
        if !std::mem::replace(&mut self.waited, true) {
            context.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        let Some(part) = self.replies.pop_front() else {
            return if settled {
                std::task::Poll::Ready(Ok(()))
            } else {
                std::task::Poll::Pending
            };
        };
        let count = part.len().min(buf.remaining());
        buf.put_slice(&part[..count]);
        if count < part.len() {
            self.replies.push_front(&part[count..]);
        } else {
            self.waited = false;
        }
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
            self.failed = true;
            return std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        self.taken += buf.len();
        self.last.extend_from_slice(buf);
        let old = self.last.len().saturating_sub(5);
        self.last.drain(..old);
        std::task::Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.flush {
            Flush::Waits if self.terminated() => std::task::Poll::Pending,
            Flush::Fails if self.terminated() => {
                std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
            }
            _ => std::task::Poll::Ready(Ok(())),
        }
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
    let run = |fail_after| async move {
        let mut client = AsyncSmtpConnection::from_transport(Box::new(Scripted {
            replies: [b"250 a\r\n250 b\r\n".as_slice(), b"250 c\r\n"].into(),
            fail_after,
            ..Scripted::default()
        }));
        let mut written = Vec::new();
        let mut replied = 0;
        let result = client
            .pipeline(
                &commands,
                |_| {
                    replied += 1;
                    true
                },
                |index| written.push(index),
            )
            .await;
        (result, written, replied)
    };
    let (result, written, replied) = run(all).await;
    assert_eq!(result.unwrap(), 3);
    assert_eq!((written, replied), (vec![0, 1, 2], 3));
    // The third command's line is taken, its payload is refused.
    let (result, written, replied) = run(all - 1).await;
    assert!(result.is_err());
    // What the server had said is still read.
    assert_eq!((written, replied), (vec![0, 1], 3));
}

/// Which event decides DATA: only a finished write and flush make the content
/// whole, and a reply counts whenever it comes.
#[tokio::test]
async fn a_reply_during_data_decides_it_and_stops_the_writer() {
    use std::cell::Cell;
    let message = [b"a".repeat(98), b"\r\n".to_vec()].concat().repeat(400);
    let refusal = [b"552-5.3.4 too\r\n552 5".as_slice(), b".3.4 big\r\n"];
    let accepted = [b"250 ta".as_slice(), b"ken\r\n"];
    let cut = [b"552-5.3.4 too\r\n".as_slice(), b""];
    let none = [b"".as_slice(), b""];
    for (case, replies, fail_after, flush, expected, whole) in [
        (
            "whole",
            accepted,
            usize::MAX,
            Flush::Works,
            Some((250, true)),
            true,
        ),
        ("lost reply", none, usize::MAX, Flush::Works, None, true),
        (
            "refused, then the write fails",
            refusal,
            20_000,
            Flush::Works,
            Some((552, false)),
            false,
        ),
        (
            "no reply after a failed write",
            none,
            20_000,
            Flush::Works,
            None,
            false,
        ),
        (
            "a cut reply after a failed write",
            cut,
            20_000,
            Flush::Works,
            None,
            false,
        ),
        (
            "refused in the last flush",
            refusal,
            usize::MAX,
            Flush::Waits,
            Some((552, false)),
            false,
        ),
        (
            "accepted in the last flush",
            accepted,
            usize::MAX,
            Flush::Waits,
            Some((250, false)),
            false,
        ),
        (
            "ended in the last flush",
            none,
            usize::MAX,
            Flush::Waits,
            None,
            false,
        ),
        (
            "refused, the last flush fails",
            refusal,
            usize::MAX,
            Flush::Fails,
            Some((552, false)),
            false,
        ),
        (
            "ended, the last flush fails",
            none,
            usize::MAX,
            Flush::Fails,
            None,
            false,
        ),
    ] {
        let mut client = AsyncSmtpConnection::from_transport(Box::new(Scripted {
            replies: replies
                .into_iter()
                .filter(|part| !part.is_empty())
                .collect(),
            fail_after,
            flush,
            ..Scripted::default()
        }));
        let written = Cell::new(false);
        let result = client
            .write_data(message.as_slice(), message.len(), || {
                written.set(true);
                std::future::ready(())
            })
            .await
            .map(|(reply, complete)| (u16::from(reply.code()), complete));
        assert_eq!(result.ok(), expected, "{case}");
        assert_eq!(written.get(), whole, "{case}");
    }
    // Content which cannot be sent waits for no reply.
    let mut client = AsyncSmtpConnection::from_transport(Box::new(Scripted {
        fail_after: usize::MAX,
        ..Scripted::default()
    }));
    let content = b"a\nb\r\n".as_slice();
    let sent = client.write_data(content, 100, || std::future::ready(()));
    assert!(sent.await.unwrap_err().is_client());
}

/// The server answers and keeps the connection without reading further, which
/// blocks the writer.
#[tokio::test]
async fn a_reply_is_read_while_the_server_takes_no_more_data() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let message = b"line\r\n".repeat(4 << 20);
    let mut client = AsyncSmtpConnection::from_transport(Box::new(socket));
    let server = async {
        peer.read_exact(&mut [0; 1000]).await.unwrap();
        peer.write_all(b"554 5.6.0 no\r\n").await.unwrap();
        std::future::pending::<()>().await
    };
    let data = client.write_data(message.as_slice(), message.len(), || std::future::ready(()));
    tokio::select! {
        result = data => {
            let (reply, complete) = result.unwrap();
            assert_eq!((u16::from(reply.code()), complete), (554, false));
        }
        () = server => unreachable!(),
    }
}
