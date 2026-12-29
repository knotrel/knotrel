//! The certificate map and the checks of one request, on the certificates of
//! `tests/fixtures/client-tls`.

use super::test_files::path;
use super::*;
use crate::internal::der::tlv;

const FEEDER: &str = "spiffe://example.org/feeder/orders";

fn load() -> ClientCertificates {
    ClientCertificates::load(path("ca.pem"), path("map.json")).unwrap()
}

fn cert(name: &str) -> CertificateDer<'static> {
    CertificateDer::from_pem_file(path(&format!("{name}.pem"))).unwrap()
}

fn peer(name: &str) -> PeerCertificate {
    PeerCertificate::new(&[cert(name)])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn key_of(name: &str) -> String {
    hex(&peer(name).content.unwrap().0)
}

fn who(certificates: &ClientCertificates, peer: &PeerCertificate) -> Result<String, &'static str> {
    certificates
        .identify(peer, UnixTime::now())
        .map(|principal| principal.subject().to_owned())
        .map_err(|failure| failure.reason())
}

fn parse(json: &str) -> Result<CertificateMap, String> {
    CertificateMap::parse(Path::new("map.json"), json.into(), false)
}

/// The refusal of a map whose only identity is `entry`.
fn refusal(entry: &str) -> String {
    parse(&format!(r#"{{"version":1,"identities":[{entry}]}}"#))
        .err()
        .unwrap_or_else(|| panic!("accepted: {entry}"))
}

#[test]
fn a_certificate_is_who_the_map_says() {
    let certificates = load();
    let feeder = certificates
        .identify(&peer("feeder"), UnixTime::now())
        .unwrap();
    assert_eq!(feeder.subject(), "feeder-orders");
    assert!(feeder.tenant().is_none() && feeder.has_role(Action::FeederData));
    assert!(!feeder.has_role(Action::Mutate));
    // The certificate spells its DNS name with capitals.
    let reports = certificates
        .identify(&peer("reports"), UnixTime::now())
        .unwrap();
    assert_eq!(reports.tenant().map(TenantId::as_str), Some("acme"));
    assert_eq!(reports.roles().collect::<Vec<_>>(), [Action::Read]);

    for (name, reason) in [
        ("unknown", "unknown_client_certificate"),
        // The common name of every fixture is reports.example.org.
        ("cn-only", "unknown_client_certificate"),
        ("wildcard", "unknown_client_certificate"),
        ("two-identities", "ambiguous_client_certificate"),
        ("two-uris", "unreadable_client_certificate"),
        ("feeder-untrusted", "invalid_client_certificate"),
        ("feeder-ca2", "invalid_client_certificate"),
        ("feeder-expired", "invalid_client_certificate"),
        ("feeder-server-only", "invalid_client_certificate"),
    ] {
        assert_eq!(who(&certificates, &peer(name)), Err(reason), "{name}");
    }
    assert_eq!(
        who(&certificates, &PeerCertificate::new(&[])),
        Err("invalid_client_certificate")
    );
}

#[test]
fn a_certificate_that_expires_stops_working_on_its_connection() {
    let (certificates, peer) = (load(), peer("feeder"));
    assert!(who(&certificates, &peer).is_ok());
    let in_200_years = UnixTime::since_unix_epoch(
        Duration::from_secs(UnixTime::now().as_secs()) + Duration::from_secs(200 * 365 * 86_400),
    );
    assert_eq!(
        certificates
            .identify(&peer, in_200_years)
            .unwrap_err()
            .reason(),
        "invalid_client_certificate"
    );
}

/// One DER element.
fn element(tag: u8, content: &[u8]) -> Vec<u8> {
    let length = u16::try_from(content.len()).unwrap().to_be_bytes();
    let mut out = vec![tag];
    match content.len() {
        0..0x80 => out.push(length[1]),
        0x80..0x100 => out.extend([0x81, length[1]]),
        _ => out.extend([0x82, length[0], length[1]]),
    }
    out.extend(content);
    out
}

/// `cert`, signed with ECDSA on P-256, with the other valid form of its
/// signature: (r, n - s) instead of (r, s). Needs no key.
fn with_other_signature(cert: &[u8]) -> Vec<u8> {
    const ORDER: [u8; 32] = [
        0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xbc, 0xe6, 0xfa, 0xad, 0xa7, 0x17, 0x9e, 0x84, 0xf3, 0xb9, 0xca, 0xc2, 0xfc, 0x63,
        0x25, 0x51,
    ];
    let (_, content, _) = tlv(cert).unwrap();
    let (_, _, after_body) = tlv(content).unwrap();
    let (_, _, signature) = tlv(after_body).unwrap();
    let signed = &content[..content.len() - signature.len()];
    let (bit_string, bits, _) = tlv(signature).unwrap();
    let (sequence, numbers, _) = tlv(&bits[1..]).unwrap();
    let (integer, r, rest) = tlv(numbers).unwrap();
    let (_, s, _) = tlv(rest).unwrap();
    let digits: Vec<u8> = s.iter().copied().skip_while(|&byte| byte == 0).collect();
    let mut padded = [0; 32];
    padded[32 - digits.len()..].copy_from_slice(&digits);
    let (mut other, mut borrow) = (vec![0; 33], 0);
    for index in (0..32).rev() {
        let difference = i16::from(ORDER[index]) - i16::from(padded[index]) - borrow;
        borrow = i16::from(difference < 0);
        other[index + 1] = u8::try_from(difference.rem_euclid(256)).unwrap();
    }
    while other[0] == 0 && other[1] < 0x80 {
        other.remove(0);
    }
    let numbers = [element(integer, r), element(integer, &other)].concat();
    let bits = [vec![0], element(sequence, &numbers)].concat();
    element(
        0x30,
        &[signed.to_vec(), element(bit_string, &bits)].concat(),
    )
}

#[test]
fn a_revoked_key_stays_revoked_after_its_certificate_is_rewritten() {
    let original = cert("feeder");
    let rewritten = CertificateDer::from(with_other_signature(&original));
    assert_ne!(original, rewritten);
    let (original, rewritten) = (
        PeerCertificate::new(&[original]),
        PeerCertificate::new(&[rewritten]),
    );
    let certificates = load();
    // Still a valid certificate, with another fingerprint as a whole.
    assert_eq!(
        who(&certificates, &rewritten).as_deref(),
        Ok("feeder-orders")
    );

    let map = std::fs::read_to_string(path("map.json")).unwrap().replacen(
        '{',
        &format!(r#"{{ "revoked_keys": ["{}"],"#, key_of("feeder")),
        1,
    );
    *certificates.0.map.write() = Arc::new(parse(&map).unwrap());
    for peer in [&original, &rewritten] {
        assert_eq!(who(&certificates, peer), Err("revoked_client_certificate"));
    }
    // The same identity with another key goes on.
    assert_eq!(
        who(&certificates, &peer("feeder-renewed")).as_deref(),
        Ok("feeder-orders")
    );
}

#[test]
fn the_map_is_checked_strictly() {
    let entry = |name: &str| format!(r#"{{{name},"subject":"a","roles":["read"]}}"#);
    for name in [
        format!(r#""uri":"{FEEDER}""#),
        r#""uri":"spiffe://example.org""#.into(),
        r#""uri":"https://example.org/a?b=c""#.into(),
        r#""uri":"urn:uuid:5b1f""#.into(),
        r#""dns":"a-1.example.org""#.into(),
    ] {
        let json = format!(r#"{{"version":1,"identities":[{}]}}"#, entry(&name));
        assert!(parse(&json).is_ok(), "{name}");
    }
    for uri in [
        "",
        "example.org",
        "1a:b",
        "https:",
        "https://exämple.org",
        "https://example.org/a b",
        "spiffe://",
        "spiffe://Example.org/a",
        "SPIFFE://example.org/a",
        "spiffe:example.org",
        "spiffe://example.org/",
        "spiffe://example.org/a//b",
        "spiffe://example.org/../b",
        "spiffe://example.org/a?b",
        "spiffe://example.org/*",
        &format!("urn:{}", "a".repeat(MAX_URI_BYTES)),
    ] {
        let error = refusal(&entry(&format!(r#""uri":"{uri}""#)));
        assert!(error.contains("identities[0]: invalid uri"), "{uri}");
    }
    for dns in [
        "",
        "*.example.org",
        "Reports.example.org",
        "example.org.",
        ".org",
        "-a.org",
        "a-.org",
        "a_b.org",
        &"a".repeat(64),
        &["abcdefghi"; 26].join("."),
    ] {
        let error = refusal(&entry(&format!(r#""dns":"{dns}""#)));
        assert!(error.contains("identities[0]: invalid dns name"), "{dns}");
    }
    for (entry, detail) in [
        (
            r#"{"subject":"a","roles":["read"]}"#,
            "exactly one of uri and dns",
        ),
        (
            r#"{"uri":"urn:a","dns":"a","subject":"a","roles":["read"]}"#,
            "exactly one of uri and dns",
        ),
        (
            r#"{"dns":"a","subject":" a","roles":["read"]}"#,
            "invalid subject",
        ),
        (
            r#"{"dns":"a","subject":"a","tenant":"Acme","roles":["read"]}"#,
            "invalid tenant",
        ),
        (
            r#"{"dns":"a","subject":"a","tenant":null,"roles":["read"]}"#,
            "expected a string",
        ),
        (r#"{"dns":"a","subject":"a","roles":[]}"#, "no roles"),
        (r#"{"dns":"a","subject":"a"}"#, "missing field `roles`"),
        (
            r#"{"dns":"a","subject":"a","roles":["Read"]}"#,
            r#"unknown role "Read""#,
        ),
        (
            r#"{"dns":"a","subject":"a","roles":["cluster-admin"]}"#,
            "unknown role",
        ),
        (
            r#"{"dns":"a","subject":"a","roles":["read","read"]}"#,
            "listed twice",
        ),
        (
            r#"{"dns":"a","subject":"a","role":"read","roles":["read"]}"#,
            "unknown field",
        ),
        (
            r#"{"dns":"a","dns":"b","subject":"a","roles":["read"]}"#,
            "duplicate field",
        ),
        (
            r#"{"dns":"a","subject":"a","roles":["read"]},{"dns":"a","subject":"b","roles":["read"]}"#,
            "identities[1]: its certificate name is listed twice",
        ),
        (
            r#"{"dns":"a","subject":"a","roles":["read"]},{"dns":"b","subject":"a","roles":["mutate"]}"#,
            "identities[1]: its subject is listed before",
        ),
    ] {
        let error = refusal(entry);
        assert!(error.contains(detail), "{entry}: {error}");
    }
    for (json, detail) in [
        ("", "invalid certificate map map.json"),
        (r#"{"identities":[]}"#, "missing field `version`"),
        (
            r#"{"version":2,"identities":[]}"#,
            "version 2 is not supported",
        ),
        (r#"{"version":1}"#, "missing field `identities`"),
        (
            r#"{"version":1,"identities":[],"revoked":[]}"#,
            "unknown field",
        ),
        (r#"{"version":1,"identities":[]} x"#, "trailing characters"),
        (
            r#"{"version":1,"identities":[],"revoked_keys":["ab"]}"#,
            "revoked_keys[0]",
        ),
    ] {
        let error = parse(json).err().unwrap();
        assert!(error.contains(detail), "{json}: {error}");
    }
    let key = |text: String| {
        parse(&format!(
            r#"{{"version":1,"identities":[],"revoked_keys":["{text}"]}}"#
        ))
    };
    assert_eq!(
        key("0a".repeat(32)).unwrap().revoked_keys,
        [[10; 32]].into()
    );
    assert!(key("0A".repeat(32)).is_err() && key("0g".repeat(32)).is_err());
    assert!(key("0a".repeat(33)).is_err() && key("0".repeat(63)).is_err());

    // One subject may have several certificate names with the same rights,
    // as during a change of name.
    let renamed = r#"{"version":1,"identities":[
        {"dns":"a","subject":"a","roles":["read"]},{"dns":"b","subject":"a","roles":["read"]}]}"#;
    assert_eq!(parse(renamed).unwrap().identities.len(), 2);
    assert!(ClientCertificates::load(path("ca.pem"), path("cluster-map.json")).is_err());
    assert!(ClientCertificates::load_for_cluster(path("ca.pem"), path("cluster-map.json")).is_ok());
}

#[test]
fn unusable_ca_files_are_refused_by_name() {
    for (file, detail) in [
        ("absent.pem", "cannot read the client CA file"),
        ("map.json", "no certificate"),
        ("feeder-key.pem", "no certificate"),
    ] {
        let error = ClientCertificates::load(path(file), path("map.json"))
            .unwrap_err()
            .to_string();
        assert!(error.contains(detail) && error.contains(file), "{error}");
    }
    let text = format!("{:?}", load());
    assert!(
        text.contains("map.json") && !text.contains("feeder"),
        "{text}"
    );
}

#[tokio::test]
async fn each_file_reloads_on_its_own_and_reaches_open_connections() {
    let dir = std::env::temp_dir().join(format!("knotrel-client-certs-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (ca, map) = (dir.join("ca.pem"), dir.join("map.json"));
    let put_ca = |name: &str| std::fs::copy(path(name), &ca).unwrap();
    put_ca("ca.pem");
    std::fs::copy(path("map.json"), &map).unwrap();
    let certificates = ClientCertificates::load(&ca, &map).unwrap();
    let count = |file, result| {
        let labels = [("file", file), ("result", result)];
        certificates.0.reloads.get_or_create(&labels).get()
    };
    let (old, new) = (peer("feeder"), peer("feeder-ca2"));
    assert_eq!(certificates.reload(), [Read::Unchanged; 2]);
    assert!(who(&certificates, &old).is_ok() && who(&certificates, &new).is_err());

    // Both CAs during the change, then only the new one. The connections are
    // the same all along.
    put_ca("ca-bundle.pem");
    assert_eq!(certificates.reload(), [Read::Applied, Read::Unchanged]);
    assert!(who(&certificates, &old).is_ok() && who(&certificates, &new).is_ok());
    put_ca("ca2.pem");
    // A map that does not load stops neither the CA change nor itself later.
    std::fs::write(&map, "{").unwrap();
    assert_eq!(certificates.reload(), [Read::Applied, Read::Failed]);
    assert_eq!(who(&certificates, &old), Err("invalid_client_certificate"));
    assert!(who(&certificates, &new).is_ok());
    std::fs::write(&ca, "").unwrap();
    std::fs::write(&map, r#"{"version":1,"identities":[]}"#).unwrap();
    assert_eq!(certificates.reload(), [Read::Failed, Read::Applied]);
    assert_eq!(who(&certificates, &new), Err("unknown_client_certificate"));
    assert_eq!(count("client_ca", "success"), 2);
    assert_eq!(count("client_ca", "failure"), 1);
    assert_eq!(count("certificate_map", "success"), 1);
    assert_eq!(count("certificate_map", "failure"), 1);

    // The periodic reload does the same.
    put_ca("ca-bundle.pem");
    std::fs::copy(path("map.json"), &map).unwrap();
    let task = tokio::spawn(certificates.clone().reload_every(Duration::from_millis(5)));
    while who(&certificates, &old).is_err() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    task.abort();
    let _ = task.await;
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn handshakes_name_no_trusted_authority() {
    let verifier = load().verifier();
    assert!(verifier.root_hint_subjects().is_empty() && verifier.client_auth_mandatory());
    assert!(!verifier.supported_verify_schemes().is_empty());
}
