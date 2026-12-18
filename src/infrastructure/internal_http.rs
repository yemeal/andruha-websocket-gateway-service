use std::time::Duration;

use axum::{
    body::{Body, Bytes, to_bytes},
    http::{Request, StatusCode, Uri, header, uri::Authority},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::{net::TcpStream, time::timeout};
use tokio_util::task::AbortOnDropHandle;

pub(super) struct InternalHttp(Authority);

#[derive(Debug)]
pub(super) struct HttpUnavailable;

impl InternalHttp {
    pub fn from_origin(origin: &str) -> Option<Self> {
        let url: Uri = origin.parse().ok()?;
        let authority = url
            .authority()
            .filter(|authority| !authority.as_str().contains('@'))?;
        (url.scheme_str() == Some("http") && url.path() == "/" && url.query().is_none())
            .then(|| Self(authority.clone()))
    }

    pub async fn send(
        &self,
        mut request: Request<Body>,
        max_bytes: usize,
        deadline: Duration,
    ) -> Result<(StatusCode, Bytes), HttpUnavailable> {
        let host = self.0.as_str().parse().map_err(|_| HttpUnavailable)?;
        request.headers_mut().insert(header::HOST, host);
        request.headers_mut().insert(
            header::CONNECTION,
            "close".parse().map_err(|_| HttpUnavailable)?,
        );
        timeout(deadline, async {
            let stream = TcpStream::connect((self.0.host(), self.0.port_u16().unwrap_or(80)))
                .await
                .map_err(|_| HttpUnavailable)?;
            let (mut client, connection) = http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|_| HttpUnavailable)?;
            // The connection must keep running until the entire bounded body has been read.
            let _connection = AbortOnDropHandle::new(tokio::spawn(connection));
            let response = client
                .send_request(request)
                .await
                .map_err(|_| HttpUnavailable)?;
            let status = response.status();
            let bytes = to_bytes(Body::new(response.into_body()), max_bytes)
                .await
                .map_err(|_| HttpUnavailable)?;
            Ok((status, bytes))
        })
        .await
        .map_err(|_| HttpUnavailable)?
    }
}
