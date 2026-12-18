//! Which node a peer's certificate identifies ([ADR 0033] decision 3).
//!
//! A peer is node N only when:
//!
//! 1. its chain verifies against the internal CA (the TLS handshake, and
//!    again on every request on the listener: [`verify_client`]);
//! 2. its certificate is valid for the host of N's live registered internal
//!    URL;
//! 3. it has no wildcard name;
//! 4. it is not valid for the host of any other live registration. When two
//!    live registrations name one host, the older one keeps it; when their
//!    age is unknown, neither does.
//!
//! A certificate with only a common name names no host: `rustls-webpki`
//! never matches a common name, so rule 2 refuses it.
//!
//! [`bind`] costs one name check per live registration: `O(nodes)` per
//! request, as the registrations it checks against are read once per
//! request.
//!
//! [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md

use knotrel_cluster::{ClusterNodeId, Revision};
use rustls::client::verify_server_name;
use rustls::pki_types::{CertificateDer, UnixTime};
use rustls::server::ParsedCertificate;

use super::tls::{Material, server_name, url_host};

/// Why a peer was refused, by either end: the `reason` label of
/// `knotrel_cluster_internal_tls_refusals_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The client presented no certificate.
    NoCertificate,
    /// The chain does not verify: unknown CA, expired, wrong key usage, or
    /// not valid for the host the client dialed.
    InvalidCertificate,
    /// No live registration names the node.
    NotRegistered,
    /// The certificate is not valid for the host of the node's registration.
    WrongHost,
    /// The certificate has a wildcard name.
    Wildcard,
    /// The certificate is also valid for another live registration's host.
    OtherNode,
    /// Another live registration names the same host and is not younger.
    ContestedHost,
    /// The peer does not speak TLS 1.3 with the internal policy, or the
    /// handshake failed otherwise.
    Handshake,
    /// The nodes run with different `KNOTREL_CLUSTER_INTERNAL_TLS` settings:
    /// an `http://` URL for a node with `mutual`, or the reverse.
    MixedSettings,
}

impl Refusal {
    /// Every reason.
    pub(crate) const ALL: [Self; 9] = [
        Self::NoCertificate,
        Self::InvalidCertificate,
        Self::NotRegistered,
        Self::WrongHost,
        Self::Wildcard,
        Self::OtherNode,
        Self::ContestedHost,
        Self::Handshake,
        Self::MixedSettings,
    ];

    /// The label value.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::NoCertificate => "no_certificate",
            Self::InvalidCertificate => "invalid_certificate",
            Self::NotRegistered => "not_registered",
            Self::WrongHost => "wrong_host",
            Self::Wildcard => "wildcard",
            Self::OtherNode => "other_node",
            Self::ContestedHost => "contested_host",
            Self::Handshake => "handshake",
            Self::MixedSettings => "mixed_settings",
        }
    }

    /// What the refusal means, for logs and error messages.
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::NoCertificate => "no client certificate",
            Self::InvalidCertificate => "the certificate does not verify against the internal CA",
            Self::NotRegistered => "no live registration names the node",
            Self::WrongHost => {
                "the certificate is not valid for the host of the node's registered internal URL"
            }
            Self::Wildcard => "the certificate has a wildcard name",
            Self::OtherNode => "the certificate is also valid for another registered node's host",
            Self::ContestedHost => "an older registration of another node names the same host",
            Self::Handshake => "the TLS handshake failed",
            Self::MixedSettings => {
                "the nodes run with different KNOTREL_CLUSTER_INTERNAL_TLS settings"
            }
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.describe())
    }
}

impl std::error::Error for Refusal {}

/// A live registration: its node, the host of its internal URL, and the
/// revision that created it, if known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Registered {
    pub(crate) node: ClusterNodeId,
    pub(crate) host: String,
    pub(crate) created: Option<Revision>,
}

/// The registrations [`bind`] checks against, from
/// `ControlPlane::nodes_with_creation`. A registration whose internal URL
/// has no host is left out: no certificate can be valid for it.
pub(crate) fn registered(
    registrations: Vec<knotrel_cluster::CreatedRegistration>,
) -> Vec<Registered> {
    registrations
        .into_iter()
        .filter_map(|(registration, created)| {
            let host = url_host(&registration.value.internal_url)?.to_ascii_lowercase();
            Some(Registered {
                node: registration.value.node,
                host,
                created,
            })
        })
        .collect()
}

/// Whether `cert` identifies `node` among the live registrations
/// `registered` (rules 2 to 4 of the module documentation; the chain is
/// verified separately).
///
/// # Errors
///
/// The [`Refusal`] of the first rule that fails.
pub(crate) fn bind(
    cert: &CertificateDer<'_>,
    node: &ClusterNodeId,
    registered: &[Registered],
) -> Result<(), Refusal> {
    let names = super::der::dns_names(cert).map_err(|_| Refusal::InvalidCertificate)?;
    if names.iter().any(|name| name.contains('*')) {
        return Err(Refusal::Wildcard);
    }
    let parsed = ParsedCertificate::try_from(cert).map_err(|_| Refusal::InvalidCertificate)?;
    let valid_for = |host: &str| {
        server_name(host).is_some_and(|name| verify_server_name(&parsed, &name).is_ok())
    };
    let own = registered
        .iter()
        .find(|registration| &registration.node == node)
        .ok_or(Refusal::NotRegistered)?;
    if !valid_for(&own.host) {
        return Err(Refusal::WrongHost);
    }
    for other in registered.iter().filter(|other| &other.node != node) {
        if other.host == own.host {
            let older =
                matches!((own.created, other.created), (Some(own), Some(other)) if own < other);
            if !older {
                return Err(Refusal::ContestedHost);
            }
        } else if valid_for(&other.host) {
            return Err(Refusal::OtherNode);
        }
    }
    Ok(())
}

/// Checks a client's chain `chain` on the listener, on every request: it
/// verifies against the current internal CA (`material`), then identifies
/// `node` ([`bind`]).
///
/// # Errors
///
/// [`Refusal::NoCertificate`] for an empty chain,
/// [`Refusal::InvalidCertificate`] if it does not verify, or the refusal of
/// [`bind`].
pub(crate) fn verify_client(
    material: &Material,
    chain: &[CertificateDer<'static>],
    node: &ClusterNodeId,
    registered: &[Registered],
) -> Result<(), Refusal> {
    let (end_entity, intermediates) = chain.split_first().ok_or(Refusal::NoCertificate)?;
    material
        .client_verifier
        .verify_client_cert(end_entity, intermediates, UnixTime::now())
        .map_err(|_| Refusal::InvalidCertificate)?;
    bind(end_entity, node, registered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal::tls::test_certs::der;
    use knotrel_cluster::{NodeRegistration, Versioned};

    fn node(id: &str) -> ClusterNodeId {
        ClusterNodeId::new(id).unwrap()
    }

    fn at(id: &str, host: &str, created: u64) -> Registered {
        Registered {
            node: node(id),
            host: host.into(),
            created: Some(Revision::new(created)),
        }
    }

    fn cluster() -> Vec<Registered> {
        vec![
            at("n1", "n1.knotrel.test", 10),
            at("n2", "n2.knotrel.test", 11),
            at("n3", "n3.knotrel.test", 12),
        ]
    }

    /// The cases of ADR 0033 decision 3's table, and the rest of the rule.
    #[test]
    fn the_binding_rule_of_adr_0033() {
        let nodes = cluster();
        let n1 = node("n1");
        let cases = [
            ("n1", Ok(())),
            // Several names, all N's own.
            ("n1-alt", Ok(())),
            // One certificate for N and M.
            ("n1-n2", Err(Refusal::OtherNode)),
            // Wildcards, over the nodes' domain, over one label, elsewhere.
            ("wildcard", Err(Refusal::Wildcard)),
            ("wildcard-label", Err(Refusal::Wildcard)),
            ("wildcard-extra", Err(Refusal::Wildcard)),
            // A common name only.
            ("cn-only", Err(Refusal::WrongHost)),
            // Node M presenting its own certificate as N.
            ("n2", Err(Refusal::WrongHost)),
            ("n3", Err(Refusal::WrongHost)),
        ];
        for (cert, expected) in cases {
            assert_eq!(bind(&der(cert), &n1, &nodes), expected, "{cert} as n1");
        }
        assert_eq!(bind(&der("n2"), &node("n2"), &nodes), Ok(()));
        // A node without a live registration (its lease was revoked).
        assert_eq!(
            bind(&der("n1"), &n1, &nodes[1..]),
            Err(Refusal::NotRegistered)
        );
        // An IP address host.
        let ip = [at("n1", "127.0.0.1", 1)];
        assert_eq!(bind(&der("ip"), &n1, &ip), Ok(()));
        assert_eq!(bind(&der("n1"), &n1, &ip), Err(Refusal::WrongHost));
        let garbage = CertificateDer::from(vec![0x30, 0x00]);
        assert_eq!(
            bind(&garbage, &n1, &nodes),
            Err(Refusal::InvalidCertificate)
        );
    }

    #[test]
    fn a_chain_the_internal_ca_did_not_sign_is_invalid() {
        use crate::cluster::telemetry::ClusterTelemetry;
        use crate::internal::tls::{InternalTls, test_certs::files};
        let tls = InternalTls::load(
            files("ca", "n1"),
            "n1.knotrel.test",
            ClusterTelemetry::new(),
        )
        .unwrap();
        let nodes = cluster();
        let verify = |chain: &[CertificateDer<'static>]| {
            verify_client(&tls.current(), chain, &node("n2"), &nodes)
        };
        assert_eq!(verify(&[]), Err(Refusal::NoCertificate));
        assert_eq!(
            verify(&[der("n1-untrusted")]),
            Err(Refusal::InvalidCertificate)
        );
        assert_eq!(verify(&[der("n2")]), Ok(()));
    }

    #[test]
    fn the_older_registration_keeps_a_shared_host() {
        // n9 registers n1's host after n1.
        let mut nodes = cluster();
        nodes.push(at("n9", "n1.knotrel.test", 20));
        assert_eq!(bind(&der("n1"), &node("n1"), &nodes), Ok(()));
        assert_eq!(
            bind(&der("n1"), &node("n9"), &nodes),
            Err(Refusal::ContestedHost)
        );
        // Registered first, n9 would keep it.
        nodes[3].created = Some(Revision::new(5));
        assert_eq!(
            bind(&der("n1"), &node("n1"), &nodes),
            Err(Refusal::ContestedHost)
        );
        // Unknown ages: neither keeps it.
        nodes[3].created = None;
        assert_eq!(
            bind(&der("n1"), &node("n1"), &nodes),
            Err(Refusal::ContestedHost)
        );
    }

    #[test]
    fn registrations_are_read_by_host() {
        let registration = |id: &str, url: &str, created| {
            (
                Versioned {
                    value: NodeRegistration {
                        node: node(id),
                        lease: knotrel_cluster::LeaseId::new(1),
                        client_url: "https://c.example".into(),
                        internal_url: url.into(),
                        advertised: String::new(),
                    },
                    revision: Revision::new(30),
                },
                created,
            )
        };
        let read = registered(vec![
            registration("n1", "https://N1.Knotrel.Test:7443", Some(Revision::new(3))),
            registration("n2", "http://[fd00::2]:7000", None),
            registration("n3", "not a url", None),
        ]);
        assert_eq!(
            read,
            [
                at("n1", "n1.knotrel.test", 3),
                Registered {
                    node: node("n2"),
                    host: "fd00::2".into(),
                    created: None
                },
            ]
        );
        for reason in Refusal::ALL {
            assert!(!reason.label().is_empty() && !reason.to_string().is_empty());
        }
    }
}
