// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! tonic 0.14 把 max_decoding/encoding_message_size 放在每个生成的 gRPC
//! service 上，transport `Server` 不再提供全局开关。本 layer 直接解析
//! gRPC 长度前缀帧（1 字节压缩标志 + 4 字节大端长度），在请求与响应
//! 两个方向统一执行消息大小上限。`max` 为 None 时原样透传。

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use tonic::Status;
use tower::{Layer, Service};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone)]
pub(crate) struct MessageSizeLimitLayer {
    pub(crate) max: Option<usize>,
}

impl<S> Layer<S> for MessageSizeLimitLayer {
    type Service = MessageSizeLimit<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MessageSizeLimit {
            inner,
            max: self.max,
        }
    }
}

#[derive(Clone)]
pub(crate) struct MessageSizeLimit<S> {
    inner: S,
    max: Option<usize>,
}

impl<S> Service<http::Request<tonic::body::Body>> for MessageSizeLimit<S>
where
    S: Service<http::Request<tonic::body::Body>, Response = http::Response<tonic::body::Body>>,
    S::Error: Into<BoxError>,
    S::Future: Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = BoxError;
    type Future =
        Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, req: http::Request<tonic::body::Body>) -> Self::Future {
        let Some(max) = self.max else {
            let fut = self.inner.call(req);
            return Box::pin(async move { fut.await.map_err(Into::into) });
        };
        let req = req.map(|body| tonic::body::Body::new(LimitedBody::new(body, max)));
        let fut = self.inner.call(req);
        Box::pin(async move {
            let resp = fut.await.map_err(Into::into)?;
            Ok(resp.map(|body| tonic::body::Body::new(LimitedBody::new(body, max))))
        })
    }
}

pub(crate) struct LimitedBody<B> {
    inner: B,
    max: usize,
    header: [u8; 5],
    header_len: usize,
    payload_remaining: usize,
    failed: bool,
}

impl<B> LimitedBody<B> {
    pub(crate) fn new(inner: B, max: usize) -> Self {
        Self {
            inner,
            max,
            header: [0; 5],
            header_len: 0,
            payload_remaining: 0,
            failed: false,
        }
    }

    fn process(&mut self, data: &[u8]) -> Result<Vec<u8>, Status> {
        let mut out = Vec::with_capacity(data.len());
        let mut i = 0;
        while i < data.len() {
            if self.payload_remaining > 0 {
                let take = self.payload_remaining.min(data.len() - i);
                out.extend_from_slice(&data[i..i + take]);
                i += take;
                self.payload_remaining -= take;
                continue;
            }
            let need = 5 - self.header_len;
            let take = need.min(data.len() - i);
            self.header[self.header_len..self.header_len + take]
                .copy_from_slice(&data[i..i + take]);
            self.header_len += take;
            i += take;
            if self.header_len < 5 {
                break;
            }
            let len = u32::from_be_bytes([
                self.header[1],
                self.header[2],
                self.header[3],
                self.header[4],
            ]) as usize;
            if len > self.max {
                return Err(Status::out_of_range(format!(
                    "gRPC message length {len} exceeds limit of {} bytes",
                    self.max
                )));
            }
            out.extend_from_slice(&self.header);
            self.header_len = 0;
            self.payload_remaining = len;
        }
        Ok(out)
    }
}

impl<B> Body for LimitedBody<B>
where
    B: Body<Data = Bytes, Error = Status> + Unpin,
{
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        loop {
            if this.failed {
                return Poll::Ready(None);
            }
            match Pin::new(&mut this.inner).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    if this.header_len > 0 {
                        this.failed = true;
                        return Poll::Ready(Some(Err(Status::internal(
                            "truncated gRPC frame header",
                        ))));
                    }
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                Poll::Ready(Some(Ok(frame))) => {
                    let data = match frame.into_data() {
                        Ok(data) => data,
                        Err(frame) => return Poll::Ready(Some(Ok(frame))),
                    };
                    match this.process(&data) {
                        Err(status) => {
                            this.failed = true;
                            return Poll::Ready(Some(Err(status)));
                        }
                        Ok(out) if out.is_empty() => continue,
                        Ok(out) => return Poll::Ready(Some(Ok(Frame::data(Bytes::from(out))))),
                    }
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::task::Waker;

    struct Chunks(VecDeque<Bytes>);

    impl Body for Chunks {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            Poll::Ready(self.0.pop_front().map(|b| Ok(Frame::data(b))))
        }
    }

    fn frame(payload: &[u8]) -> Bytes {
        let mut bytes = vec![0u8; 5 + payload.len()];
        bytes[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes[5..].copy_from_slice(payload);
        Bytes::from(bytes)
    }

    fn collect(mut body: LimitedBody<Chunks>) -> Result<Vec<u8>, String> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut out = Vec::new();
        loop {
            match Pin::new(&mut body).poll_frame(&mut cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        out.extend_from_slice(&data);
                    }
                }
                Poll::Ready(Some(Err(e))) => return Err(e.to_string()),
                Poll::Ready(None) => return Ok(out),
                Poll::Pending => panic!("test body must not pend"),
            }
        }
    }

    #[test]
    fn frames_split_across_chunks_are_preserved() {
        let a = frame(b"hello");
        let b = frame(b"world");
        let all: Vec<u8> = a.iter().chain(b.iter()).copied().collect();
        let chunks: VecDeque<Bytes> = all
            .chunks(3)
            .map(|chunk| Bytes::copy_from_slice(chunk))
            .collect();
        let out = collect(LimitedBody::new(Chunks(chunks), 16)).unwrap();
        assert_eq!(out, all);
    }

    #[test]
    fn oversized_message_is_rejected() {
        let body = LimitedBody::new(Chunks(VecDeque::from([frame(b"toolong")])), 4);
        let err = collect(body).unwrap_err();
        assert!(err.contains("exceeds limit"), "got: {err}");
    }

    #[test]
    fn every_message_in_stream_is_checked() {
        let chunks = VecDeque::from([frame(b"ok"), frame(b"toolong")]);
        let err = collect(LimitedBody::new(Chunks(chunks), 4)).unwrap_err();
        assert!(err.contains("exceeds limit"), "got: {err}");
    }
}
