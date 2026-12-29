//! Accept loop with bounded connections, timeouts and bounded graceful drain.

use crate::{
    Lifecycle, ServerConfig, client_certificates::PeerCertificate, listener_tls::ListenerTls,
};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{
    future::Future,
    net::SocketAddr,
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, watch},
    task::JoinSet,
};

/// How a call to [`serve`] ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownOutcome {
    /// Every admitted connection and graph worker job finished within the shutdown timeout.
    Drained,
    /// The shutdown timeout elapsed before all admitted work finished.
    ///
    /// [`serve`] reports that the drain deadline has expired. It aborts open network
    /// connection tasks, but it does **not** forcibly terminate running `spawn_blocking`
    /// graph workers, which run on Tokio's blocking threadpool until completion.
    ///
    /// The standalone executable handles this outcome by calling `std::process::exit(2)`,
    /// which terminates the process. Embedded callers of [`serve`] must handle this
    /// outcome explicitly and understand that outstanding graph workers may still be
    /// running on the threadpool.
    DeadlineExceeded {
        /// Number of connections still open plus graph jobs still running when the deadline passed.
        abandoned: usize,
    },
}

/// The response written to a connection beyond the limit.
///
/// Built once, on the first rejection, with the same serializer and
/// `ErrorCode` as every other error body, so the code cannot drift from the
/// enum and `content-length` always matches the body; later rejections
/// allocate nothing.
static REJECT_CONNECTION: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let body = serde_json::to_string(&crate::api::Outcome::Error {
        code: crate::api::ErrorCode::TooManyConnections,
        message: "connection limit reached".into(),
        expected_sequence: None,
    })
    .expect("an error outcome always serializes");
    format!(
        "HTTP/1.1 503 Service Unavailable\r\n\
         content-type: application/json\r\n\
         connection: close\r\n\
         content-length: {}\r\n\
         \r\n\
         {body}",
        body.len()
    )
    .into_bytes()
});

const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Serves `app` on `listener` until `shutdown` completes, then drains.
///
/// The lifecycle is marked [`crate::Phase::Ready`] before the first accept.
/// At most [`ServerConfig::max_connections`] connections are served; extra
/// connections receive a best-effort `503` and are closed. Header reads (also
/// the keep-alive idle wait) are bounded by
/// [`ServerConfig::header_read_timeout`].
///
/// With [`ServerConfig::with_tls`] every connection must first complete a TLS
/// handshake, also within [`ServerConfig::header_read_timeout`]; it counts
/// toward the connection limit meanwhile. A connection beyond the limit is
/// then closed without an answer, and one still in its handshake when the
/// drain begins is closed like an idle one.
///
/// When `shutdown` completes the lifecycle moves to [`crate::Phase::Draining`].
/// Idle connections are closed, connections with an admitted request finish
/// that request with `Connection: close`, and connections opened during the
/// drain are answered once (probes normally, other routes with `503`
/// `shutting_down`). The call returns [`ShutdownOutcome::Drained`] as soon as
/// no connection remains and all outstanding graph worker jobs have finished.
/// If [`ServerConfig::shutdown_timeout`] elapses first, it returns
/// [`ShutdownOutcome::DeadlineExceeded`] reporting the number of open connections
/// and unfinished graph jobs. Network connection tasks are aborted, but running
/// `spawn_blocking` graph workers cannot be cancelled by `serve()` and run until
/// completion. The standalone binary calls `std::process::exit(2)` upon
/// `DeadlineExceeded`; embedded callers must handle this outcome explicitly.
pub async fn serve(
    listener: TcpListener,
    app: axum::Router,
    config: &ServerConfig,
    lifecycle: &Lifecycle,
    shutdown: impl Future<Output = ()>,
) -> ShutdownOutcome {
    let permits = Arc::new(Semaphore::new(config.max_connections()));
    let (drain_tx, drain_rx) = watch::channel(false);
    let mut tasks: JoinSet<()> = JoinSet::new();
    let header_read_timeout = config.header_read_timeout();
    let attach_peer = config.authentication().needs_peer();
    crate::auth::log_trust_conditions(config);
    // Dropped, and so stopped, when this call returns.
    let mut reloads = JoinSet::new();
    if let Some(tls) = config.listener_tls() {
        reloads.spawn(ListenerTls::reload_regularly(tls));
    }
    if let Some(certificates) = config.authentication().client_certificates() {
        reloads.spawn(certificates.clone().reload_regularly());
    }
    let mut deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    tokio::pin!(shutdown);
    lifecycle.mark_ready();
    let mut draining = false;
    loop {
        // Created before the count is read: it observes any later drop of
        // the count to zero, so the wait below cannot miss the last job.
        let jobs_idle = lifecycle.jobs_idle();
        let active_jobs = lifecycle.outstanding_jobs();
        if draining && tasks.is_empty() && active_jobs == 0 {
            lifecycle.drained().await;
            return ShutdownOutcome::Drained;
        }

        #[cfg(feature = "test-support")]
        lifecycle.check_drain_loop_hook(draining, tasks.is_empty(), active_jobs);

        tokio::select! {
            biased;
            () = &mut shutdown, if !draining => {
                draining = true;
                lifecycle.begin_draining();
                // A send error only means no connection is listening.
                let _ = drain_tx.send(true);
                deadline = Some(Box::pin(tokio::time::sleep(config.shutdown_timeout())));
                tracing::info!(
                    open_connections = tasks.len(),
                    outstanding_jobs = lifecycle.outstanding_jobs(),
                    timeout_ms = config.shutdown_timeout().as_millis(),
                    "draining"
                );
            }
            Some(finished) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = finished {
                    tracing::error!(panicked = error.is_panic(), "connection task failed");
                }
            }
            () = jobs_idle, if draining => {}
            () = async {
                match deadline.as_mut() {
                    Some(sleep) => sleep.await,
                    None => std::future::pending().await,
                }
            } => {
                let abandoned = tasks.len() + lifecycle.outstanding_jobs();
                if abandoned == 0 {
                    return ShutdownOutcome::Drained;
                }
                tasks.abort_all();
                return ShutdownOutcome::DeadlineExceeded { abandoned };
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    admit(
                        stream,
                        config.listener_tls(),
                        attach_peer.then_some(peer),
                        &permits,
                        &mut tasks,
                        &app,
                        header_read_timeout,
                        (!draining).then(|| drain_rx.clone()),
                    );
                }
                Err(error) => {
                    tracing::warn!(kind = ?error.kind(), "accept failed; backing off");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            },
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "one call site, in the accept loop"
)]
fn admit(
    stream: TcpStream,
    tls: Option<&Arc<ListenerTls>>,
    peer: Option<SocketAddr>,
    permits: &Arc<Semaphore>,
    tasks: &mut JoinSet<()>,
    app: &axum::Router,
    header_read_timeout: Duration,
    drain: Option<watch::Receiver<bool>>,
) {
    let Ok(permit) = permits.clone().try_acquire_owned() else {
        tracing::warn!("connection limit reached; rejecting connection");
        // Best effort on the raw socket: a fresh socket has an empty send buffer, so the
        // write neither blocks nor needs a readiness event from the reactor.
        // A TLS client could not read it.
        if tls.is_none()
            && let Ok(mut raw) = stream.into_std()
        {
            let _ = std::io::Write::write(&mut raw, &REJECT_CONNECTION);
        }
        return;
    };
    let service = WithPeer {
        inner: TowerToHyperService::new(app.clone()),
        peer,
        certificate: None,
    };
    // Two tasks, so that a plain connection does not carry the TLS state.
    let Some(tls) = tls.map(Arc::clone) else {
        tasks.spawn(async move {
            let _permit = permit;
            serve_connection(stream, service, header_read_timeout, drain).await;
        });
        return;
    };
    tasks.spawn(async move {
        let _permit = permit;
        let stream = {
            let mut drain = drain.clone();
            tokio::select! {
                stream = tls.accept(stream, header_read_timeout) => stream,
                () = draining(drain.as_mut()) => None,
            }
        };
        if let Some(stream) = stream {
            // Present only if the listener asks for one, and then verified.
            let certificate = stream.get_ref().1.peer_certificates();
            let service = WithPeer {
                certificate: certificate.map(|chain| Arc::new(PeerCertificate::new(chain))),
                ..service
            };
            serve_connection(stream, service, header_read_timeout, drain).await;
        }
    });
}

/// Completes when the drain begins; never for a connection that was accepted
/// during it (`None`).
async fn draining(drain: Option<&mut watch::Receiver<bool>>) {
    match drain {
        Some(drain) => {
            let _ = drain.wait_for(|draining| *draining).await;
        }
        None => std::future::pending().await,
    }
}

/// Serves the requests of one connection until it ends, or until the request
/// in progress is answered once the drain begins.
async fn serve_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    service: WithPeer<TowerToHyperService<axum::Router>>,
    header_read_timeout: Duration,
    mut drain: Option<watch::Receiver<bool>>,
) {
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout)
        .serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    let result = tokio::select! {
        result = connection.as_mut() => result,
        () = draining(drain.as_mut()) => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    if let Err(error) = result {
        // Client-side aborts and timeouts are routine; keep the detail at debug.
        tracing::debug!(%error, "connection ended with an error");
    }
}

/// Attaches to every request what the connection says about its client: the
/// peer address, for the peer allowlist of [`crate::auth::GatewayIdentity`],
/// and the certificate, for [`crate::auth::ClientCertificates`]. Attaches
/// nothing (and costs nothing) when neither is configured.
struct WithPeer<S> {
    inner: S,
    peer: Option<SocketAddr>,
    certificate: Option<Arc<PeerCertificate>>,
}

impl<S> hyper::service::Service<hyper::Request<hyper::body::Incoming>> for WithPeer<S>
where
    S: hyper::service::Service<hyper::Request<hyper::body::Incoming>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn call(&self, mut request: hyper::Request<hyper::body::Incoming>) -> Self::Future {
        if let Some(peer) = self.peer {
            request.extensions_mut().insert(crate::auth::PeerAddr(peer));
        }
        if let Some(certificate) = &self.certificate {
            request.extensions_mut().insert(Arc::clone(certificate));
        }
        self.inner.call(request)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn rejection_body_length_matches_content_length() {
        let text = std::str::from_utf8(&super::REJECT_CONNECTION).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(head.contains(&format!("content-length: {}", body.len())));
        assert_eq!(
            body,
            r#"{"result":"error","code":"too_many_connections","message":"connection limit reached"}"#
        );
    }
}
