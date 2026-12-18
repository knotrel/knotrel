//! The internal listener's TLS side with `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`
//! ([ADR 0034] decision 2).
//!
//! Every accepted connection must complete a TLS 1.3 handshake within
//! [`HANDSHAKE_TIMEOUT`], presenting a client certificate that verifies
//! against the internal CA; a connection without one, or with one that does
//! not verify, fails the handshake and never reaches a route. There is no
//! plain listener beside it (decision 4). The client's chain then travels
//! with every request of the connection as a [`PeerChain`] extension, and
//! each route checks on every request which node it identifies
//! ([`super::identity::verify_client`]): identity never depends on a
//! connection closing.
//!
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::CertificateDer;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use super::client::classify;
use super::tls::InternalTls;
use crate::cluster::telemetry::TlsSide;

/// How long a client may take to complete the TLS handshake.
pub(crate) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a client may take to send a request's head on an open
/// connection.
const HEADER_TIMEOUT: Duration = Duration::from_secs(30);

/// The certificate chain the client of a connection presented, end entity
/// first, attached to each of its requests. Empty only for a request that
/// did not come through [`serve`] (none in production).
#[derive(Clone, Debug)]
pub(crate) struct PeerChain(pub(crate) Arc<[CertificateDer<'static>]>);

/// Serves `app` on `listener` over mutual TLS with the material of `tls`,
/// current at each accepted connection. Runs until the runtime stops.
pub(crate) async fn serve(listener: TcpListener, app: Router, tls: Arc<InternalTls>) {
    loop {
        let (tcp, address) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // Out of file descriptors and the like: wait, then go on.
                tracing::warn!(%error, "the internal listener cannot accept a connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = tcp.set_nodelay(true);
        let acceptor = TlsAcceptor::from(Arc::clone(&tls.current().server));
        let app = app.clone();
        let tls = Arc::clone(&tls);
        tokio::spawn(async move {
            let stream = match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => {
                    let reason = classify(&error, TlsSide::Listener);
                    tls.telemetry()
                        .internal_tls_refusal(TlsSide::Listener, reason);
                    tracing::warn!(%address, %error, reason = reason.label(), "internal TLS handshake refused");
                    return;
                }
                Err(_) => {
                    tls.telemetry()
                        .internal_tls_refusal(TlsSide::Listener, super::Refusal::Handshake);
                    tracing::warn!(%address, "no internal TLS handshake in time");
                    return;
                }
            };
            let chain: Arc<[CertificateDer<'static>]> = stream
                .get_ref()
                .1
                .peer_certificates()
                .unwrap_or_default()
                .iter()
                .map(|cert| cert.clone().into_owned())
                .collect();
            let service = TowerToHyperService::new(app.layer(axum::Extension(PeerChain(chain))));
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_TIMEOUT)
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}
