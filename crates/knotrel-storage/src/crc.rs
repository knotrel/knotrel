//! CRC-32C (Castagnoli) checksum.
//!
//! Reflected polynomial `0x82F63B78`, initial value and final XOR `0xFFFF_FFFF`,
//! as specified for iSCSI in RFC 3720, section 12.1 and appendix B.4. The
//! implementation is table-driven (Sarwate, "Computation of cyclic redundancy
//! checks via table look-up", CACM 31(8), 1988), 16 bytes at a time with one
//! table per byte of the block ("slicing": Kounavis and Berry, "A Systematic
//! Approach to Building High Performance Software-Based CRC Generators", ISCC
//! 2005), and byte by byte for the rest: `O(n)` time for `n` bytes and a
//! constant 16 KiB of tables built at compile time.
//!
//! The checksum detects accidental corruption: every error burst of at most 32
//! bits, and any other error pattern with probability `1 - 2^-32`. It is not a
//! cryptographic hash and does not detect deliberate tampering.

/// Reflected CRC-32C polynomial.
const POLYNOMIAL: u32 = 0x82F6_3B78;

/// Bytes processed per step.
const BLOCK: usize = 16;

/// Lookup tables: `TABLES[0][b]` is the CRC register update for byte value
/// `b`, and `TABLES[k][b]` the same followed by `k` zero bytes.
static TABLES: [[u32; 256]; BLOCK] = build_tables();

const fn build_tables() -> [[u32; 256]; BLOCK] {
    let mut tables = [[0u32; 256]; BLOCK];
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
        tables[0][byte] = crc;
        byte += 1;
    }
    let mut zeros = 1;
    while zeros < BLOCK {
        let mut byte = 0;
        while byte < 256 {
            let crc = tables[zeros - 1][byte];
            tables[zeros][byte] = (crc >> 8) ^ tables[0][(crc & 0xFF) as usize];
            byte += 1;
        }
        zeros += 1;
    }
    tables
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
        let (blocks, rest) = bytes.as_chunks::<BLOCK>();
        for block in blocks {
            // The register only reaches the first four bytes of the block.
            let mut mixed = *block;
            for (byte, add) in mixed.iter_mut().zip(crc.to_le_bytes()) {
                *byte ^= add;
            }
            crc = 0;
            for (table, &byte) in TABLES.iter().rev().zip(&mixed) {
                crc ^= table[usize::from(byte)];
            }
        }
        for &byte in rest {
            crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(byte)) & 0xFF) as usize];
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

    /// The tables evaluated at run time equal the compile-time ones.
    #[test]
    fn tables_match_their_builder() {
        assert_eq!(build_tables(), TABLES);
        assert_eq!(TABLES[0][128], POLYNOMIAL);
    }

    /// The definition, one bit at a time.
    fn bitwise(bytes: &[u8]) -> u32 {
        !bytes.iter().fold(u32::MAX, |crc, &byte| {
            (0..8).fold(crc ^ u32::from(byte), |crc, _| {
                (crc >> 1) ^ (POLYNOMIAL * (crc & 1))
            })
        })
    }

    #[test]
    fn blocks_and_rests_match_the_definition() {
        let mut state = 1u64;
        let data: Vec<u8> = (0..200)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 56) as u8
            })
            .collect();
        for start in 0..BLOCK {
            for end in start..data.len() {
                assert_eq!(crc32c(&data[start..end]), bitwise(&data[start..end]));
            }
        }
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
