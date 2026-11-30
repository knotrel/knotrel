//! CRC-32C (Castagnoli) checksum.
//!
//! Reflected polynomial `0x82F63B78`, initial value and final XOR `0xFFFF_FFFF`,
//! as specified for iSCSI in RFC 3720, section 12.1 and appendix B.4. The
//! implementation is the classic byte-at-a-time table method (Sarwate, "Computation
//! of cyclic redundancy checks via table look-up", CACM 31(8), 1988): one table
//! lookup, shift and XOR per byte, so `O(n)` time for `n` bytes in the worst
//! case and a constant 1 KiB table built at compile time.
//!
//! The checksum detects accidental corruption: every error burst of at most 32
//! bits, and any other error pattern with probability `1 - 2^-32`. It is not a
//! cryptographic hash and does not detect deliberate tampering.

/// Reflected CRC-32C polynomial.
const POLYNOMIAL: u32 = 0x82F6_3B78;

/// Lookup table: `TABLE[b]` is the CRC register update for byte value `b`.
const TABLE: [u32; 256] = build_table();

const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ POLYNOMIAL
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[byte] = crc;
        byte += 1;
    }
    table
}

/// Incremental CRC-32C state.
///
/// Feeding the same bytes in any split gives the same value as one call over
/// the concatenation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Crc32c {
    register: u32,
}

impl Crc32c {
    /// Starts a new checksum.
    pub(crate) const fn new() -> Self {
        Self {
            register: 0xFFFF_FFFF,
        }
    }

    /// Adds `bytes` to the checksum. `O(bytes.len())`.
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        let mut crc = self.register;
        for &byte in bytes {
            crc = (crc >> 8) ^ TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize];
        }
        self.register = crc;
    }

    /// The checksum of every byte added so far.
    pub(crate) const fn value(&self) -> u32 {
        self.register ^ 0xFFFF_FFFF
    }
}

/// CRC-32C of `bytes`.
pub(crate) fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = Crc32c::new();
    crc.update(bytes);
    crc.value()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Check value of the CRC catalogue and the RFC 3720 appendix B.4 vectors.
    #[test]
    fn known_vectors() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let ascending: Vec<u8> = (0u8..32).collect();
        assert_eq!(crc32c(&ascending), 0x46DD_794E);
        let descending: Vec<u8> = (0u8..32).rev().collect();
        assert_eq!(crc32c(&descending), 0x113F_DB5C);
        assert_eq!(crc32c(&[]), 0);
    }

    /// The table evaluated at run time equals the compile-time one.
    #[test]
    fn table_matches_its_builder() {
        assert_eq!(build_table(), TABLE);
        assert_eq!(TABLE[128], POLYNOMIAL);
    }

    #[test]
    fn incremental_equals_one_shot() {
        let data: Vec<u8> = (0..1000u32).map(|i| (i * 7 + 3) as u8).collect();
        for split in [0, 1, 17, 500, 999, 1000] {
            let mut crc = Crc32c::new();
            crc.update(&data[..split]);
            crc.update(&data[split..]);
            assert_eq!(crc.value(), crc32c(&data));
        }
    }
}
