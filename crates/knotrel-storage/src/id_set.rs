//! Membership test for the node identifiers of an image, used to check every
//! edge endpoint.

/// A set of identifiers built from their strictly ascending list.
#[derive(Debug)]
pub(crate) enum IdSet {
    /// One bit per identifier from `first` to the largest one: O(1) lookups.
    /// Chosen only when it is no larger than the list.
    Dense { first: u64, words: Vec<u64> },
    /// The list, split into about a quarter as many ranges of equal width:
    /// `ids[starts[k]..starts[k + 1]]` are the identifiers whose distance from
    /// the first one, shifted right by `shift`, is `k`. A lookup searches one
    /// range: expected O(1) for evenly spread identifiers, O(log n) at worst.
    Sparse {
        ids: Vec<u64>,
        shift: u32,
        starts: Vec<usize>,
    },
}

impl IdSet {
    /// Builds the set of `ids`, strictly ascending. O(n) time. A dense set
    /// takes at most the space of `ids`, which it does not keep; a sparse one
    /// adds about a quarter to it.
    pub(crate) fn new(ids: Vec<u64>) -> Self {
        debug_assert!(ids.is_sorted_by(|a, b| a < b));
        let (Some(&first), Some(&last)) = (ids.first(), ids.last()) else {
            return Self::Dense {
                first: 0,
                words: Vec::new(),
            };
        };
        let span = last - first;
        if span / 64 < ids.len() as u64 {
            let mut words = vec![0u64; (span / 64) as usize + 1];
            for id in ids {
                let offset = id - first;
                words[(offset / 64) as usize] |= 1 << (offset % 64);
            }
            return Self::Dense { first, words };
        }
        // Ends at 63 at the latest: `span >> 63` is at most 1.
        let ranges = ids.len() as u64 / 4 + 2;
        let mut shift = 0;
        while span >> shift >= ranges {
            shift += 1;
        }
        let mut starts = Vec::with_capacity((span >> shift) as usize + 2);
        for (at, id) in ids.iter().enumerate() {
            let range = ((id - first) >> shift) as usize;
            while starts.len() <= range {
                starts.push(at);
            }
        }
        starts.push(ids.len());
        Self::Sparse { ids, shift, starts }
    }

    /// Whether `id` is in the set.
    pub(crate) fn contains(&self, id: u64) -> bool {
        match self {
            Self::Dense { first, words } => id.checked_sub(*first).is_some_and(|offset| {
                usize::try_from(offset / 64)
                    .ok()
                    .and_then(|word| words.get(word))
                    .is_some_and(|word| word >> (offset % 64) & 1 == 1)
            }),
            Self::Sparse { ids, shift, starts } => {
                let (first, last) = (ids[0], ids[ids.len() - 1]);
                if id < first || id > last {
                    return false;
                }
                let range = ((id - first) >> shift) as usize;
                ids[starts[range]..starts[range + 1]]
                    .binary_search(&id)
                    .is_ok()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dense_and_sparse_sets_hold_exactly_their_ids() {
        let near = |id: u64| [id.wrapping_sub(1), id, id.wrapping_add(1), id ^ (1 << 63)];
        let cases: Vec<(Vec<u64>, bool)> = vec![
            (vec![], true),
            (vec![0], true),
            (vec![u64::MAX], true),
            (vec![0, u64::MAX], false),
            (vec![7, 8, 9, 200], true),
            (vec![63, 64, 127, 128], true),
            ((0..1000).map(|id| id * 64).collect(), true),
            ((0..1000).map(|id| id * 65).collect(), false),
            ((0..300).map(|id| u64::MAX - 3 * (299 - id)).collect(), true),
            // Far outliers put almost every identifier into one range.
            ((0..500).chain([1 << 40, u64::MAX - 1]).collect(), false),
            ((0..500).map(|id| id * id * id * 1009).collect(), false),
        ];
        for (ids, dense) in cases {
            let set = IdSet::new(ids.clone());
            assert_eq!(matches!(set, IdSet::Dense { .. }), dense, "{ids:?}");
            for probe in ids.iter().copied().flat_map(near).chain([0, u64::MAX]) {
                let expected = ids.binary_search(&probe).is_ok();
                assert_eq!(set.contains(probe), expected, "{probe}");
            }
        }
    }
}
