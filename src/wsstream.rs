//! 把 WebSocket 桥接成 `AsyncRead + AsyncWrite`。
//!
//! [`crate::session`] 的握手与收发写在字节流之上（这样测试可用
//! `tokio::io::duplex` 直接驱动），但 `tokio-tungstenite` 给的是
//! `Stream<Message>` + `Sink<Message>`。本模块把后者接成前者。
//!
//! 与宿主侧的 `WsByteStream` 对称实现：读缓存 Binary 帧载荷，写时把整个
//! 缓冲作为一个 Binary 帧发出。协议自带长度前缀，因此「一次 write =
//! 一个完整帧」的假设是安全的。

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

/// WebSocket → 字节流。
pub struct WsByteStream<S> {
    socket: WebSocketStream<S>,
    pending: Vec<u8>,
    write_buf: Vec<u8>,
    closed: bool,
}

impl<S> WsByteStream<S> {
    pub fn new(socket: WebSocketStream<S>) -> Self {
        Self {
            socket,
            pending: Vec::new(),
            write_buf: Vec::new(),
            closed: false,
        }
    }
}

impl<S> AsyncRead for WsByteStream<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.pending.is_empty() {
            let n = self.pending.len().min(buf.remaining());
            let (head, tail) = self.pending.split_at(n);
            buf.put_slice(head);
            self.pending = tail.to_vec();
            return Poll::Ready(Ok(()));
        }
        if self.closed {
            return Poll::Ready(Ok(()));
        }

        loop {
            match self.socket.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.closed = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(io::Error::other(e.to_string())));
                }
                Poll::Ready(Some(Ok(msg))) => match msg {
                    WsMessage::Binary(data) => {
                        if data.is_empty() {
                            continue;
                        }
                        let n = data.len().min(buf.remaining());
                        let (head, tail) = data.split_at(n);
                        buf.put_slice(head);
                        self.pending = tail.to_vec();
                        return Poll::Ready(Ok(()));
                    }
                    WsMessage::Close(_) => {
                        self.closed = true;
                        return Poll::Ready(Ok(()));
                    }
                    _ => continue,
                },
            }
        }
    }
}

impl<S> AsyncWrite for WsByteStream<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write_buf.extend_from_slice(buf);
        let payload = std::mem::take(&mut self.write_buf);

        match self.socket.poll_ready_unpin(cx) {
            Poll::Pending => {
                self.write_buf = payload;
                return Poll::Pending;
            }
            Poll::Ready(Err(e)) => return Poll::Ready(Err(io::Error::other(e.to_string()))),
            Poll::Ready(Ok(())) => {}
        }

        let len = payload.len();
        match self
            .socket
            .start_send_unpin(WsMessage::Binary(payload.into()))
        {
            Ok(()) => Poll::Ready(Ok(len)),
            Err(e) => Poll::Ready(Err(io::Error::other(e.to_string()))),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.socket.poll_flush_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(io::Error::other(e.to_string()))),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.socket.poll_close_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(io::Error::other(e.to_string()))),
        }
    }
}

