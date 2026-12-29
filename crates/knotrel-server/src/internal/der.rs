//! The DNS names and URIs of a certificate's subject alternative name
//! extension, read from its DER encoding.
//!
//! rustls checks whether a certificate is valid for a given name, but does
//! not list the names it carries. ADR 0033 decision 3 refuses a node
//! certificate with any wildcard name, wherever it points, so the names are
//! read here. ADR 0055 finds a client's identity by them.
//!
//! Structure (RFC 5280, sections 4.1 and 4.2.1.6):
//!
//! ```text
//! Certificate     ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signature }
//! TBSCertificate  ::= SEQUENCE { [0] version, serial, signature, issuer,
//!                                validity, subject, subjectPublicKeyInfo,
//!                                [1] issuerUID, [2] subjectUID,
//!                                [3] EXPLICIT Extensions }
//! Extensions      ::= SEQUENCE OF Extension
//! Extension       ::= SEQUENCE { extnID OID, critical BOOLEAN DEFAULT FALSE,
//!                                extnValue OCTET STRING }
//! SubjectAltName  ::= GeneralNames ::= SEQUENCE OF GeneralName
//! GeneralName     ::= ... | dNSName [2] IA5String |
//!                     uniformResourceIdentifier [6] IA5String | ...
//! ```
//!
//! The reader accepts only definite-length, low-tag-number encodings, as
//! DER requires; anything else is an error, and the caller refuses the
//! certificate. Linear in the certificate's size, no allocation but the
//! returned list.

/// Tag of a SEQUENCE.
const SEQUENCE: u8 = 0x30;
/// Tag of an OBJECT IDENTIFIER.
const OID: u8 = 0x06;
/// Tag of a BOOLEAN.
const BOOLEAN: u8 = 0x01;
/// Tag of an OCTET STRING.
const OCTET_STRING: u8 = 0x04;
/// Tag of the explicit `[3]` extensions of a TBSCertificate.
const EXTENSIONS: u8 = 0xA3;
/// Tag of a `dNSName` GeneralName (`[2]`, primitive).
const DNS_NAME: u8 = 0x82;
/// Tag of a `uniformResourceIdentifier` GeneralName (`[6]`, primitive).
const URI: u8 = 0x86;
/// The content of the OID 2.5.29.17, subjectAltName.
const SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1D, 0x11];

/// A malformed or unsupported encoding.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Malformed;

/// Splits the first TLV of `input`: its tag, its content and the rest.
pub(crate) fn tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), Malformed> {
    let (&tag, rest) = input.split_first().ok_or(Malformed)?;
    if tag & 0x1F == 0x1F {
        return Err(Malformed);
    }
    let (&first, rest) = rest.split_first().ok_or(Malformed)?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let count = usize::from(first & 0x7F);
        if count == 0 || count > 4 || rest.len() < count {
            return Err(Malformed);
        }
        let (bytes, rest) = rest.split_at(count);
        let length = bytes
            .iter()
            .fold(0usize, |length, &byte| (length << 8) | usize::from(byte));
        (length, rest)
    };
    if rest.len() < length {
        return Err(Malformed);
    }
    let (content, rest) = rest.split_at(length);
    Ok((tag, content, rest))
}

/// The content of the TLV of `input`, which must have tag `tag`, and the
/// rest.
fn expect(input: &[u8], tag: u8) -> Result<(&[u8], &[u8]), Malformed> {
    match tlv(input)? {
        (found, content, rest) if found == tag => Ok((content, rest)),
        _ => Err(Malformed),
    }
}

/// A name a certificate carries.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum AlternativeName {
    /// A `dNSName`.
    Dns(String),
    /// A `uniformResourceIdentifier`, such as a SPIFFE ID.
    Uri(String),
}

/// The `dNSName` entries of the certificate `cert`, in order; empty without
/// the extension.
///
/// # Errors
///
/// As [`alternative_names`].
pub(crate) fn dns_names(cert: &[u8]) -> Result<Vec<String>, Malformed> {
    let names = alternative_names(cert)?.into_iter();
    Ok(names
        .filter_map(|name| match name {
            AlternativeName::Dns(name) => Some(name),
            AlternativeName::Uri(_) => None,
        })
        .collect())
}

/// The DNS names and URIs of the subject alternative name extension of the
/// DER certificate `cert`, in order; empty without the extension.
///
/// # Errors
///
/// [`Malformed`] if the encoding cannot be read, or a name is not ASCII.
pub(crate) fn alternative_names(cert: &[u8]) -> Result<Vec<AlternativeName>, Malformed> {
    let (certificate, _) = expect(cert, SEQUENCE)?;
    let (mut tbs, _) = expect(certificate, SEQUENCE)?;
    while !tbs.is_empty() {
        let (tag, content, rest) = tlv(tbs)?;
        tbs = rest;
        if tag != EXTENSIONS {
            continue;
        }
        let (mut extensions, _) = expect(content, SEQUENCE)?;
        while !extensions.is_empty() {
            let (extension, rest) = expect(extensions, SEQUENCE)?;
            extensions = rest;
            let (id, mut fields) = expect(extension, OID)?;
            if let Ok((BOOLEAN, _, rest)) = tlv(fields) {
                fields = rest;
            }
            let (value, _) = expect(fields, OCTET_STRING)?;
            if id == SUBJECT_ALT_NAME {
                return general_names(value);
            }
        }
    }
    Ok(Vec::new())
}

/// The DNS names and URIs of the GeneralNames `value`.
fn general_names(value: &[u8]) -> Result<Vec<AlternativeName>, Malformed> {
    let (mut names, _) = expect(value, SEQUENCE)?;
    let mut found = Vec::new();
    while !names.is_empty() {
        let (tag, content, rest) = tlv(names)?;
        names = rest;
        let kind = match tag {
            DNS_NAME => AlternativeName::Dns,
            URI => AlternativeName::Uri,
            _ => continue,
        };
        let name = std::str::from_utf8(content).map_err(|_| Malformed)?;
        if !name.is_ascii() {
            return Err(Malformed);
        }
        found.push(kind(name.to_owned()));
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::internal::tls::test_certs::der;

    #[test]
    fn another_element_than_the_one_expected_is_malformed() {
        // An INTEGER where the certificate's SEQUENCE belongs.
        assert!(dns_names(&[0x02, 0x01, 0x00]).is_err());
    }

    #[test]
    fn reads_the_dns_names() {
        assert_eq!(dns_names(&der("n1")).unwrap(), ["n1.knotrel.test"]);
        assert_eq!(
            dns_names(&der("n1-alt")).unwrap(),
            ["n1.knotrel.test", "n1-alt.knotrel.test"]
        );
        assert_eq!(
            dns_names(&der("wildcard-extra")).unwrap(),
            ["n1.knotrel.test", "*.other.test"]
        );
        assert_eq!(dns_names(&der("wildcard")).unwrap(), ["*.knotrel.test"]);
        // No subject alternative name; an IP address is no DNS name.
        assert!(dns_names(&der("cn-only")).unwrap().is_empty());
        assert!(dns_names(&der("ip")).unwrap().is_empty());
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        let cert = der("n1");
        for cut in [0, 1, 2, 10, cert.len() / 2] {
            assert_eq!(dns_names(&cert[..cut]), Err(Malformed), "cut at {cut}");
        }
        assert_eq!(dns_names(&[0x1F, 0x00]), Err(Malformed));
        assert_eq!(dns_names(&[0x30, 0x80]), Err(Malformed));
        assert_eq!(dns_names(&[0x30, 0x85, 1, 1, 1, 1, 1]), Err(Malformed));
        // A non-ASCII dNSName.
        let names = [0x30, 0x04, DNS_NAME, 0x02, 0xC3, 0xA9];
        assert_eq!(general_names(&names), Err(Malformed));
        let long = [0x30, 0x81, 0x03, DNS_NAME, 0x01, b'a'];
        assert_eq!(
            general_names(&long).unwrap(),
            [AlternativeName::Dns("a".into())]
        );
    }
}
