//! Errors, by what they tell the caller about the request's effect.

use std::fmt;
use std::time::Duration;

use crate::model::IdempotencyKey;

/// Whether a failed call may have changed anything on the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// Nothing was applied by this call: resending it cannot apply it twice.
    NotApplied,
    /// The call was a write that may have been applied
    /// ([`Error::OutcomeUnknown`]).
    Unknown,
}

/// An error of a call.
///
/// **Every variant except [`Error::OutcomeUnknown`] means that this call
/// applied nothing**, so the caller may send the same request again, now or
/// later, without risk of applying it twice. A read (a `GET`, or a request
/// of queries only) never has an unknown outcome.
///
/// The three cases of cluster mode are told apart:
///
/// - a `421 graph_not_owned` with a known owner is followed by the client
///   within the trusted endpoints; it reaches the caller only when the hint
///   cannot be followed, as [`Error::Routing`];
/// - `503 graph_moving` means a planned move is in its write cutover; the
///   client waits `Retry-After` and resends, within the call's deadline,
///   and reaches the caller as [`Error::Server`] only when the deadline
///   leaves no room for another attempt;
/// - `503 shutting_down` means the node drains for a restart and admitted
///   nothing; the client sends the request to the next endpoint, and it
///   reaches the caller as [`Error::Server`] only when no endpoint is left
///   that has not drained (or for the default graph, which belongs to the
///   primary endpoint);
/// - a write whose answer was lost after it was sent (timeout, closed
///   connection, `503 commit_unconfirmed`) may have been applied:
///   [`Error::OutcomeUnknown`].
#[derive(Debug)]
pub enum Error {
    /// The server answered with an error status, and nothing was applied
    /// by this call. The status and the Knotrel code are preserved.
    Server(Box<ServerError>),
    /// A write was sent and may have been applied; see [`OutcomeUnknown`].
    OutcomeUnknown(OutcomeUnknown),
    /// A `421 graph_not_owned` hint was not followed; nothing was applied.
    Routing(Box<RoutingError>),
    /// No request reached the server, or a read lost its answer; nothing
    /// was applied.
    Transport(TransportError),
    /// The answer could not be read (for example not JSON); for a read,
    /// nothing was applied.
    Protocol(String),
    /// A configuration value or argument is invalid; nothing was sent.
    InvalidArgument(String),
}

impl Error {
    /// Whether this call may have applied a write.
    pub fn outcome(&self) -> Outcome {
        match self {
            Self::OutcomeUnknown(_) => Outcome::Unknown,
            _ => Outcome::NotApplied,
        }
    }

    /// The server's error answer behind this error, if any: the error
    /// itself, the last answer of a routing failure, or the cause of an
    /// unknown outcome.
    pub fn server_error(&self) -> Option<&ServerError> {
        match self {
            Self::Server(error) => Some(error),
            Self::Routing(error) => Some(&error.answer),
            Self::OutcomeUnknown(unknown) => unknown.cause.server_error(),
            _ => None,
        }
    }

    /// The Knotrel error code of [`Self::server_error`], such as
    /// `graph_moving`.
    pub fn code(&self) -> Option<&str> {
        self.server_error()?.code.as_deref()
    }

    /// How long the server asked the caller to wait before retrying
    /// (`Retry-After`), if it did.
    pub fn retry_after(&self) -> Option<Duration> {
        self.server_error()?.retry_after
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server(error) => error.fmt(f),
            Self::OutcomeUnknown(unknown) => unknown.fmt(f),
            Self::Routing(error) => error.fmt(f),
            Self::Transport(error) => error.fmt(f),
            Self::Protocol(detail) => write!(f, "unreadable answer: {detail}"),
            Self::InvalidArgument(detail) => write!(f, "invalid argument: {detail}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::OutcomeUnknown(unknown) => Some(unknown.cause.as_ref()),
            _ => None,
        }
    }
}

/// The owner hint of a `421 graph_not_owned` answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerHint {
    /// The owner's node identifier.
    pub node: String,
    /// The owner's client URL, as its operator configured it.
    pub url: String,
    /// The ownership epoch (a decimal string on the wire).
    pub epoch: u64,
}

/// An error answer of the server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerError {
    /// The HTTP status.
    pub status: u16,
    /// The Knotrel error code (`code` of the body), such as
    /// `graph_not_found`; `None` when the body is not a Knotrel error (for
    /// example a gateway's own page, or an empty `404`).
    pub code: Option<String>,
    /// The human-readable message, if any; branch on `code`, not on this.
    pub message: Option<String>,
    /// `Retry-After`, when the server sent it in seconds.
    pub retry_after: Option<Duration>,
    /// The owner hint of a `421 graph_not_owned`.
    pub owner: Option<OwnerHint>,
    /// The origin of the node that answered.
    pub origin: String,
}

impl ServerError {
    /// Whether this is the answer `code`.
    pub fn is(&self, code: &str) -> bool {
        self.code.as_deref() == Some(code)
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} answered {}", self.origin, self.status)?;
        if let Some(code) = &self.code {
            write!(f, " {code}")?;
        }
        if let Some(message) = &self.message {
            write!(f, ": {message}")?;
        }
        Ok(())
    }
}

/// A write whose outcome is unknown: it was sent, and no answer says
/// whether it was applied.
///
/// This happens after a timeout or a closed connection once the request was
/// sent, and after `503 commit_unconfirmed`, `503 request_timeout`,
/// `503 durability_failed` or another server error that does not exclude a
/// commit (a gateway's `502` or `504`, for example).
///
/// What to do:
///
/// - If [`OutcomeUnknown::safe_to_resend`] is true, the write carried an
///   [`IdempotencyKey`] and the server deduplicates it (a `durable` graph,
///   or a graph creation): send the same [`crate::Batch`] or
///   [`crate::CreateGraph`] again, with the same key. The server answers
///   with the original outcome and applies the write at most once. The
///   client already did so, as often as its resend limit and deadline
///   allowed, before returning this error.
/// - Otherwise nothing guarantees deduplication: the write may or may not
///   have been applied. Read the graph to find out, or send it again only
///   if applying it twice is acceptable.
#[derive(Debug)]
pub struct OutcomeUnknown {
    /// The key the write carried, if any.
    pub idempotency_key: Option<IdempotencyKey>,
    /// Whether the client confirmed that the server deduplicates this key
    /// (see the type's documentation).
    pub deduplicated: bool,
    /// What happened to the last attempt.
    pub cause: Box<Error>,
}

impl OutcomeUnknown {
    /// Whether resending the same write with the same key is safe: the key
    /// is present and the server deduplicates it.
    pub fn safe_to_resend(&self) -> bool {
        self.idempotency_key.is_some() && self.deduplicated
    }
}

impl fmt::Display for OutcomeUnknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the write may have been applied ({})", self.cause)?;
        if self.safe_to_resend() {
            f.write_str("; resend it with the same idempotency key")
        } else {
            f.write_str("; nothing guarantees that a resend is deduplicated")
        }
    }
}

/// Why an owner hint was not followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RoutingErrorKind {
    /// The hint names an origin outside the trusted endpoints. Add the
    /// owner's URL with [`crate::ClientBuilder::trusted_endpoint`] if it is
    /// one of your cluster's nodes.
    UntrustedOwner,
    /// The hint leads from an `https://` origin to an `http://` one, which
    /// is never followed.
    Downgrade,
    /// The hint names the node that gave it, or repeats an earlier hint
    /// without a higher epoch: following it would loop. A node's advertised
    /// URL is probably misconfigured, or ownership is changing; retry later.
    Loop,
    /// Three hints were followed for this request, the most allowed.
    TooManyHops,
    /// The `owner` object is missing or malformed.
    InvalidHint,
}

/// An owner hint that was not followed; nothing was applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingError {
    /// Why.
    pub kind: RoutingErrorKind,
    /// The `421 graph_not_owned` answer that carried the hint.
    pub answer: ServerError,
}

impl fmt::Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let why = match self.kind {
            RoutingErrorKind::UntrustedOwner => "names an untrusted origin",
            RoutingErrorKind::Downgrade => "leads from https to http",
            RoutingErrorKind::Loop => "would loop",
            RoutingErrorKind::TooManyHops => "exceeds three hops",
            RoutingErrorKind::InvalidHint => "is malformed",
        };
        match &self.answer.owner {
            Some(owner) => write!(
                f,
                "owner hint not followed: it {why} (owner {} at {}, epoch {})",
                owner.node, owner.url, owner.epoch
            ),
            None => write!(f, "owner hint not followed: it {why}"),
        }
    }
}

/// What failed in the transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TransportErrorKind {
    /// No connection could be opened.
    Connect,
    /// The TLS handshake failed.
    Tls,
    /// The call's deadline passed.
    Timeout,
    /// The connection failed during the exchange.
    Io,
}

/// A transport failure that applied nothing: the request was not sent, or
/// it was a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportError {
    /// What failed.
    pub kind: TransportErrorKind,
    /// The origin of the node.
    pub origin: String,
    /// Whether the request may have reached the server (only for reads).
    pub sent: bool,
    /// A description.
    pub detail: String,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.kind {
            TransportErrorKind::Connect => "cannot connect to",
            TransportErrorKind::Tls => "TLS handshake failed with",
            TransportErrorKind::Timeout => "deadline passed waiting for",
            TransportErrorKind::Io => "connection failed with",
        };
        write!(f, "{kind} {}: {}", self.origin, self.detail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(code: &str) -> ServerError {
        ServerError {
            status: 421,
            code: Some(code.to_owned()),
            message: Some("elsewhere".to_owned()),
            retry_after: Some(Duration::from_secs(2)),
            owner: Some(OwnerHint {
                node: "n2".to_owned(),
                url: "http://n2:1".to_owned(),
                epoch: 7,
            }),
            origin: "http://n1:1".to_owned(),
        }
    }

    #[test]
    fn errors_describe_themselves_and_their_outcome() {
        let server = Error::Server(Box::new(answer("graph_moving")));
        assert_eq!(server.outcome(), Outcome::NotApplied);
        assert_eq!(server.code(), Some("graph_moving"));
        assert_eq!(server.retry_after(), Some(Duration::from_secs(2)));
        assert!(server.to_string().contains("421 graph_moving: elsewhere"));
        assert!(std::error::Error::source(&server).is_none());

        let bare = ServerError {
            code: None,
            message: None,
            ..answer("x")
        };
        assert_eq!(bare.to_string(), "http://n1:1 answered 421");

        for (kind, text) in [
            (RoutingErrorKind::UntrustedOwner, "untrusted"),
            (RoutingErrorKind::Downgrade, "https to http"),
            (RoutingErrorKind::Loop, "loop"),
            (RoutingErrorKind::TooManyHops, "three hops"),
            (RoutingErrorKind::InvalidHint, "malformed"),
        ] {
            let error = Error::Routing(Box::new(RoutingError {
                kind,
                answer: answer("graph_not_owned"),
            }));
            let shown = error.to_string();
            assert!(
                shown.contains(text) && shown.contains("owner n2"),
                "{shown}"
            );
            assert_eq!(error.code(), Some("graph_not_owned"));
        }
        let unowned = RoutingError {
            kind: RoutingErrorKind::InvalidHint,
            answer: ServerError {
                owner: None,
                ..answer("graph_not_owned")
            },
        };
        assert!(!unowned.to_string().contains("owner n2"));

        for (kind, text) in [
            (TransportErrorKind::Connect, "cannot connect"),
            (TransportErrorKind::Tls, "TLS"),
            (TransportErrorKind::Timeout, "deadline"),
            (TransportErrorKind::Io, "connection failed"),
        ] {
            let error = Error::Transport(TransportError {
                kind,
                origin: "http://n1:1".to_owned(),
                sent: false,
                detail: "d".to_owned(),
            });
            assert!(error.to_string().contains(text));
            assert!(error.server_error().is_none());
            assert_eq!(error.code(), None);
        }
        assert!(
            Error::Protocol("p".into())
                .to_string()
                .contains("unreadable")
        );
        assert!(
            Error::InvalidArgument("a".into())
                .to_string()
                .contains("invalid")
        );
    }

    #[test]
    fn an_unknown_outcome_says_whether_a_resend_is_safe() {
        let unknown = |key: bool, deduplicated: bool| OutcomeUnknown {
            idempotency_key: key.then(|| IdempotencyKey::new("k").unwrap()),
            deduplicated,
            cause: Box::new(Error::Server(Box::new(answer("commit_unconfirmed")))),
        };
        let safe = Error::OutcomeUnknown(unknown(true, true));
        assert_eq!(safe.outcome(), Outcome::Unknown);
        assert_eq!(safe.code(), Some("commit_unconfirmed"));
        assert!(safe.to_string().contains("resend it with the same"));
        assert!(std::error::Error::source(&safe).is_some());
        for (key, deduplicated) in [(true, false), (false, true), (false, false)] {
            let unknown = unknown(key, deduplicated);
            assert!(!unknown.safe_to_resend());
            assert!(unknown.to_string().contains("nothing guarantees"));
        }
    }
}
