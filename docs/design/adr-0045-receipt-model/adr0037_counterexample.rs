//! Counterexample to ADR 0037 decision 4 (justified-record readers), #409 W1.
//!
//! Self-contained: `rustc --edition 2024 --test adr0037_counterexample.rs && ./adr0037_counterexample`
//!
//! The model is the smallest faithful one for the question:
//! - an etcd-like store: one global revision, per-key create/mod revisions,
//!   leases whose expiry deletes bound keys, atomic transactions with
//!   compares on any key;
//! - etcd RBAC as ADR 0037 decision 1 sets it: node `x` may write only keys
//!   under `n/x/`, every node may read everything, keep-alives are not
//!   authorized (any lease, by anyone);
//! - honest transitions exactly as ADR 0037 decision 3 states them, each one
//!   transaction by one node guarded by compares on what it read;
//! - the reader of decision 4: a record counts only when justified by the
//!   previous owner's record handing the graph to it at the epoch at which it
//!   received it, or by its own creation mark (oldest create revision wins).
//!
//! The attacker is a node that writes anything under its own prefix, which
//! decision 6 allows (it holds that node's etcd user).

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Rec {
    /// `epoch`: current epoch; `received`: the epoch at which the node
    /// received the graph (0 for its creation).
    Owned { epoch: u64, received: u64 },
    /// Handed to `to` at epoch `at` (decision 3, handover). `received` is kept.
    Handed { to: String, at: u64, received: u64 },
}

impl Rec {
    fn encode(&self) -> String {
        match self {
            Rec::Owned { epoch, received } => format!("owned {epoch} {received}"),
            Rec::Handed { to, at, received } => format!("handed {to} {at} {received}"),
        }
    }
    fn decode(s: &str) -> Option<Rec> {
        let p: Vec<&str> = s.split(' ').collect();
        match p.as_slice() {
            ["owned", e, r] => Some(Rec::Owned {
                epoch: e.parse().ok()?,
                received: r.parse().ok()?,
            }),
            ["handed", t, a, r] => Some(Rec::Handed {
                to: (*t).to_owned(),
                at: a.parse().ok()?,
                received: r.parse().ok()?,
            }),
            _ => None,
        }
    }
    fn received(&self) -> u64 {
        match self {
            Rec::Owned { received, .. } | Rec::Handed { received, .. } => *received,
        }
    }
}

#[derive(Clone, Debug)]
struct Kv {
    value: String,
    create_rev: u64,
    mod_rev: u64,
    #[allow(dead_code)] // kept for fidelity: keys bound to leases
    lease: Option<u64>,
}

#[derive(Debug)]
enum Cmp {
    Absent(String),
    ModRev(String, u64),
}

#[derive(Debug)]
enum Op {
    Put(String, String, Option<u64>),
    Del(String),
}

#[derive(Debug, PartialEq)]
enum TxnErr {
    PermissionDenied(String),
    CompareFailed,
}

#[derive(Default)]
struct Store {
    rev: u64,
    kv: BTreeMap<String, Kv>,
    leases: BTreeMap<u64, u64>, // lease -> expires_at
    next_lease: u64,
    now: u64,
}

const NODES: [&str; 3] = ["w", "n", "y"];

impl Store {
    fn grant(&mut self, ttl: u64) -> u64 {
        self.next_lease += 1;
        self.leases.insert(self.next_lease, self.now + ttl);
        self.next_lease
    }
    /// Unauthorized in etcd: anyone may renew any lease (ADR 0035, Verification).
    fn keep_alive(&mut self, lease: u64, ttl: u64) {
        if let Some(e) = self.leases.get_mut(&lease) {
            *e = self.now + ttl;
        }
    }
    fn mod_rev(&self, key: &str) -> u64 {
        self.kv.get(key).map_or(0, |k| k.mod_rev)
    }
    /// One transaction by `user` (a node id): RBAC on every write, then the
    /// compares, then all ops at one new revision.
    fn txn(&mut self, user: &str, cmps: Vec<Cmp>, ops: Vec<Op>) -> Result<u64, TxnErr> {
        let prefix = format!("n/{user}/");
        for op in &ops {
            let key = match op {
                Op::Put(k, _, _) | Op::Del(k) => k,
            };
            if !key.starts_with(&prefix) {
                return Err(TxnErr::PermissionDenied(key.clone()));
            }
        }
        for c in &cmps {
            let ok = match c {
                Cmp::Absent(k) => !self.kv.contains_key(k),
                Cmp::ModRev(k, r) => self.mod_rev(k) == *r,
            };
            if !ok {
                return Err(TxnErr::CompareFailed);
            }
        }
        self.rev += 1;
        let rev = self.rev;
        for op in ops {
            match op {
                Op::Put(k, v, lease) => {
                    let create_rev = self.kv.get(&k).map_or(rev, |e| e.create_rev);
                    self.kv.insert(
                        k,
                        Kv {
                            value: v,
                            create_rev,
                            mod_rev: rev,
                            lease,
                        },
                    );
                }
                Op::Del(k) => {
                    self.kv.remove(&k);
                }
            }
        }
        Ok(rev)
    }
}

fn rec_key(node: &str, g: &str) -> String {
    format!("n/{node}/graphs/{g}")
}
fn claim_key(node: &str, g: &str) -> String {
    format!("n/{node}/claims/{g}")
}
fn mark_key(node: &str, g: &str) -> String {
    format!("n/{node}/created/{g}")
}

/// The reader of ADR 0037 decision 4. Returns the justified records and the
/// keys it read (the compare set of a transaction that relies on it).
fn justified(s: &Store, g: &str) -> Vec<(String, Rec)> {
    let recs: Vec<(String, Rec)> = NODES
        .iter()
        .filter_map(|x| {
            s.kv.get(&rec_key(x, g))
                .and_then(|kv| Rec::decode(&kv.value))
                .map(|r| ((*x).to_owned(), r))
        })
        .collect();
    // "For one graph ID, only the mark with the oldest creation revision counts."
    let creator = NODES
        .iter()
        .filter_map(|x| s.kv.get(&mark_key(x, g)).map(|kv| (kv.create_rev, *x)))
        .min()
        .map(|(_, x)| x.to_owned());
    recs.iter()
        .filter(|(x, r)| {
            let by_mark = creator.as_deref() == Some(x.as_str()) && r.received() == 0;
            let by_handover = recs.iter().any(|(w, rw)| {
                w != x
                    && matches!(rw, Rec::Handed { to, at, .. }
                        if to == x && *at + 1 == r.received())
            });
            by_mark || by_handover
        })
        .cloned()
        .collect()
}

/// The catalog view: the justified record with the highest epoch, as owner.
fn catalog(s: &Store, g: &str) -> Option<(String, u64)> {
    justified(s, g)
        .into_iter()
        .filter_map(|(x, r)| match r {
            Rec::Owned { epoch, .. } => Some((x, epoch)),
            Rec::Handed { .. } => None,
        })
        .max_by_key(|(_, e)| *e)
}

fn all_read_keys(g: &str) -> Vec<String> {
    NODES
        .iter()
        .flat_map(|x| [rec_key(x, g), mark_key(x, g)])
        .collect()
}

// ----- Honest transitions (decision 3), each one transaction ------------------

/// Creation by the owner: mark + record at epoch 0, no mark anywhere.
fn create(s: &mut Store, owner: &str, g: &str) {
    let cmps = NODES.iter().map(|x| Cmp::Absent(mark_key(x, g))).collect();
    s.txn(
        owner,
        cmps,
        vec![
            Op::Put(mark_key(owner, g), "1".into(), None),
            Op::Put(
                rec_key(owner, g),
                Rec::Owned {
                    epoch: 0,
                    received: 0,
                }
                .encode(),
                None,
            ),
        ],
    )
    .unwrap();
}

/// (Re-)claim by the justified owner: next epoch, lease-bound claim, guarded
/// by compares on everything the reader read.
fn claim(s: &mut Store, owner: &str, g: &str, lease: u64) -> Result<u64, TxnErr> {
    let Some((cur, epoch)) = catalog(s, g) else {
        return Err(TxnErr::CompareFailed);
    };
    if cur != owner {
        return Err(TxnErr::CompareFailed);
    }
    let received = Rec::decode(&s.kv[&rec_key(owner, g)].value)
        .unwrap()
        .received();
    let mut cmps: Vec<Cmp> = all_read_keys(g)
        .into_iter()
        .map(|k| {
            let r = s.mod_rev(&k);
            Cmp::ModRev(k, r)
        })
        .collect();
    cmps.push(Cmp::Absent(claim_key(owner, g)));
    let e = epoch + 1;
    s.txn(
        owner,
        cmps,
        vec![
            Op::Put(
                rec_key(owner, g),
                Rec::Owned { epoch: e, received }.encode(),
                None,
            ),
            Op::Put(claim_key(owner, g), e.to_string(), Some(lease)),
        ],
    )?;
    Ok(e)
}

/// Handover, source side: record = handed to (dst, e), claim released.
fn hand_over(s: &mut Store, src: &str, dst: &str, g: &str) {
    let (cur, e) = catalog(s, g).unwrap();
    assert_eq!(cur, src);
    let received = Rec::decode(&s.kv[&rec_key(src, g)].value)
        .unwrap()
        .received();
    let r = s.mod_rev(&rec_key(src, g));
    s.txn(
        src,
        vec![Cmp::ModRev(rec_key(src, g), r)],
        vec![
            Op::Put(
                rec_key(src, g),
                Rec::Handed {
                    to: dst.into(),
                    at: e,
                    received,
                }
                .encode(),
                None,
            ),
            Op::Del(claim_key(src, g)),
        ],
    )
    .unwrap();
}

/// Handover, destination side: claims e + 1 in one transaction requiring the
/// source's record to hand the graph to it at e, no source claim, no claim of
/// its own.
fn take_over(s: &mut Store, src: &str, dst: &str, g: &str, lease: u64) -> u64 {
    let src_rec = Rec::decode(&s.kv[&rec_key(src, g)].value).unwrap();
    let Rec::Handed { to, at, .. } = src_rec else {
        panic!("not handed")
    };
    assert_eq!(to, dst);
    let r = s.mod_rev(&rec_key(src, g));
    let e = at + 1;
    s.txn(
        dst,
        vec![
            Cmp::ModRev(rec_key(src, g), r),
            Cmp::Absent(claim_key(src, g)),
            Cmp::Absent(claim_key(dst, g)),
        ],
        vec![
            Op::Put(
                rec_key(dst, g),
                Rec::Owned {
                    epoch: e,
                    received: e,
                }
                .encode(),
                None,
            ),
            Op::Put(claim_key(dst, g), e.to_string(), Some(lease)),
        ],
    )
    .unwrap();
    e
}

fn live_claims(s: &Store, g: &str) -> Vec<(String, u64)> {
    NODES
        .iter()
        .filter_map(|x| {
            s.kv.get(&claim_key(x, g))
                .map(|kv| ((*x).to_owned(), kv.value.parse().unwrap()))
        })
        .collect()
}

// ----- Counterexamples --------------------------------------------------------

/// Variant 1: the creator's mark justifies the creator for ever.
#[test]
fn creator_regains_a_graph_it_handed_away() {
    let mut s = Store::default();
    let g = "g1";
    let (ln, ly) = (s.grant(10), s.grant(10));
    create(&mut s, "n", g);
    assert_eq!(claim(&mut s, "n", g, ln), Ok(1));
    hand_over(&mut s, "n", "y", g);
    assert_eq!(take_over(&mut s, "n", "y", g, ly), 2);
    assert_eq!(catalog(&s, g), Some(("y".into(), 2)));

    // n is now compromised. Two writes under its own prefix, both allowed:
    s.txn(
        "n",
        vec![],
        vec![
            Op::Put(
                rec_key("n", g),
                Rec::Owned {
                    epoch: 100,
                    received: 0,
                }
                .encode(),
                None,
            ),
            Op::Put(claim_key("n", g), "100".into(), Some(ln)),
        ],
    )
    .unwrap();

    // Readers now name n at epoch 100: y's record lost its justification,
    // n's is justified by its own (oldest) creation mark.
    assert_eq!(catalog(&s, g), Some(("n".into(), 100)));
    // y still holds its lease-bound claim at epoch 2 and serves on its own
    // deadline: two live claims, two nodes able to serve (P1), the owner and
    // epoch of a graph n does not own changed (P4), and y's writes since the
    // handover are not in n's copy (P3).
    assert_eq!(live_claims(&s, g), vec![("n".into(), 100), ("y".into(), 2)]);
    // The honest owner cannot even re-claim after a restart: its record is
    // unjustified.
    s.kv.remove(&claim_key("y", g));
    assert!(claim(&mut s, "y", g, ly).is_err());
}

/// Variant 2: the previous owner's handing record stays (decision 4: "until
/// that node owns the graph again") and keeps justifying a former holder.
#[test]
fn former_holder_regains_a_graph_through_a_stale_handing_record() {
    let mut s = Store::default();
    let g = "g2";
    let (lw, ln, ly) = (s.grant(10), s.grant(10), s.grant(10));
    create(&mut s, "w", g);
    claim(&mut s, "w", g, lw).unwrap();
    hand_over(&mut s, "w", "n", g); // w: handed to n at 1
    let e = take_over(&mut s, "w", "n", g, ln); // n received at 2
    assert_eq!(e, 2);
    hand_over(&mut s, "n", "y", g); // n: handed to y at 2
    assert_eq!(take_over(&mut s, "n", "y", g, ly), 3);
    assert_eq!(catalog(&s, g), Some(("y".into(), 3)));

    // n compromised: rewrite its handing record back to an owning one with
    // the epoch at which it really received the graph.
    s.txn(
        "n",
        vec![],
        vec![
            Op::Put(
                rec_key("n", g),
                Rec::Owned {
                    epoch: 50,
                    received: 2,
                }
                .encode(),
                None,
            ),
            Op::Put(claim_key("n", g), "50".into(), Some(ln)),
        ],
    )
    .unwrap();
    // w's record still hands the graph to n at 1, so n's record is justified;
    // y's is not.
    assert_eq!(catalog(&s, g), Some(("n".into(), 50)));
    assert_eq!(live_claims(&s, g), vec![("n".into(), 50), ("y".into(), 3)]);
}

/// The attacker cannot write another node's keys: RBAC is modelled, the
/// counterexamples use only writes under the attacker's own prefix.
#[test]
fn rbac_holds_in_the_model() {
    let mut s = Store::default();
    assert_eq!(
        s.txn(
            "n",
            vec![],
            vec![Op::Put(rec_key("y", "g"), "x".into(), None)]
        ),
        Err(TxnErr::PermissionDenied("n/y/graphs/g".into()))
    );
    // But keep-alives on any lease are allowed (residual of decision 6).
    let l = s.grant(10);
    s.now = 9;
    s.keep_alive(l, 10);
    assert_eq!(s.leases[&l], 19);
}
