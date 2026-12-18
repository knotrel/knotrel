//! Model check for ADR 0045 (signed handover receipts), #409.
//!
//! Self-contained: `rustc --edition 2024 --test -O adr0045_model.rs -o m && ./m`
//! Seeds: `ADR0045_SEEDS=<n>` (default 2000) random runs per scenario class.
//!
//! Same store as the ADR 0037 counterexample: one global revision, per-key
//! create/mod revisions, atomic transactions with compares on any key, and
//! etcd RBAC as ADR 0037 decision 1 sets it (node `x` writes only `n/x/`;
//! the operator writes `admin/`; everyone reads everything).
//!
//! Signatures are modelled symbolically (Dolev-Yao): a signature is a keyed
//! digest of the canonical payload under the signer's secret, and the
//! attacker's action generator signs only with its own key. It can copy any
//! signed value it reads (replay) and write anything under its own prefix.
//!
//! Reader rule of ADR 0045 decision 2: a record counts when justified by
//! (a) the oldest creation mark, received epoch 0; (b) a valid receipt
//! signed by the source, stored in the holder's own namespace, naming the
//! holder as destination, for this cluster, graph and tenant, with
//! received = handed epoch + 1; (c) an operator record naming the holder at
//! epoch e, received = e + 1. Among justified records the highest received
//! epoch is the current one; a tie is contested (no owner). A tombstone is a
//! justified record in state deleted.

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

const CLUSTER: &str = "c1";
const TENANT: &str = "t1";
const G: &str = "g";

// ----- Store ------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Kv {
    value: String,
    create_rev: u64,
    mod_rev: u64,
    lease: Option<u64>,
}

#[derive(Debug)]
enum Cmp {
    ModRev(String, u64), // 0 = absent
}

#[derive(Debug)]
enum Op {
    Put(String, String, Option<u64>),
    Del(String),
}

#[derive(Debug, PartialEq)]
enum TxnErr {
    Denied,
    Compare,
}

#[derive(Clone, Default)]
struct Store {
    rev: u64,
    kv: BTreeMap<String, Kv>,
    leases: BTreeMap<u64, bool>,
    next_lease: u64,
}

impl Store {
    fn grant(&mut self) -> u64 {
        self.next_lease += 1;
        self.leases.insert(self.next_lease, true);
        self.next_lease
    }
    fn expire(&mut self, lease: u64) {
        self.leases.remove(&lease);
        let keys: Vec<String> = self
            .kv
            .iter()
            .filter(|(_, v)| v.lease == Some(lease))
            .map(|(k, _)| k.clone())
            .collect();
        if !keys.is_empty() {
            self.rev += 1;
            for k in keys {
                self.kv.remove(&k);
            }
        }
    }
    fn mod_rev(&self, k: &str) -> u64 {
        self.kv.get(k).map_or(0, |e| e.mod_rev)
    }
    fn get(&self, k: &str) -> Option<&str> {
        self.kv.get(k).map(|e| e.value.as_str())
    }
    fn txn(&mut self, user: &str, cmps: &[Cmp], ops: Vec<Op>) -> Result<u64, TxnErr> {
        let prefix = if user == "operator" {
            "admin/".to_owned()
        } else {
            format!("n/{user}/")
        };
        for op in &ops {
            let (Op::Put(k, _, _) | Op::Del(k)) = op;
            if !k.starts_with(&prefix) {
                return Err(TxnErr::Denied);
            }
        }
        for Cmp::ModRev(k, r) in cmps {
            if self.mod_rev(k) != *r {
                return Err(TxnErr::Compare);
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

// ----- Keys and values ---------------------------------------------------------

fn rec_key(x: &str) -> String {
    format!("n/{x}/graphs/{G}")
}
fn claim_key(x: &str) -> String {
    format!("n/{x}/claims/{G}")
}
fn mark_key(x: &str) -> String {
    format!("n/{x}/created/{G}")
}
fn receipt_key(x: &str) -> String {
    format!("n/{x}/receipts/{G}")
}
fn adoption_key() -> String {
    format!("admin/adoptions/{G}")
}

/// The signed handover payload of ADR 0045 decision 4, canonical encoding.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Payload {
    cluster: String,
    graph: String,
    tenant: String,
    src: String,
    dst: String,
    handed_epoch: u64,
    src_received: u64,
    move_id: u64,
    position: u64,
}

impl Payload {
    fn canonical(&self) -> String {
        format!(
            "knotrel-handover-receipt-v1|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            self.cluster,
            self.graph,
            self.tenant,
            self.src,
            self.dst,
            self.handed_epoch,
            self.src_received,
            self.move_id,
            self.position
        )
    }
    fn parse(s: &str) -> Option<Payload> {
        let p: Vec<&str> = s.split('|').collect();
        if p.len() != 10 || p[0] != "knotrel-handover-receipt-v1" {
            return None;
        }
        Some(Payload {
            cluster: p[1].into(),
            graph: p[2].into(),
            tenant: p[3].into(),
            src: p[4].into(),
            dst: p[5].into(),
            handed_epoch: p[6].parse().ok()?,
            src_received: p[7].parse().ok()?,
            move_id: p[8].parse().ok()?,
            position: p[9].parse().ok()?,
        })
    }
}

/// Node secrets: only the keyring signs, and the attacker generator only ever
/// asks for its own key.
fn secret(node: &str) -> u64 {
    let mut h = DefaultHasher::new();
    ("secret", node).hash(&mut h);
    h.finish()
}
fn sign(signer: &str, payload: &Payload) -> String {
    let mut h = DefaultHasher::new();
    (secret(signer), payload.canonical()).hash(&mut h);
    format!("{}#{}#{}", payload.canonical(), signer, h.finish())
}
/// Verifies a stored receipt: signature by `payload.src` (its registered key).
fn verify(stored: &str) -> Option<Payload> {
    let mut parts = stored.rsplitn(3, '#');
    let digest: u64 = parts.next()?.parse().ok()?;
    let signer = parts.next()?;
    let payload = Payload::parse(parts.next()?)?;
    if signer != payload.src {
        return None;
    }
    let mut h = DefaultHasher::new();
    (secret(signer), payload.canonical()).hash(&mut h);
    (h.finish() == digest).then_some(payload)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum State {
    Owned,
    Handed {
        to: String,
        at: u64,
        receipt: String,
    },
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Rec {
    epoch: u64,
    received: u64,
    state: State,
}

impl Rec {
    fn encode(&self) -> String {
        match &self.state {
            State::Owned => format!("owned~{}~{}", self.epoch, self.received),
            State::Deleted => format!("deleted~{}~{}", self.epoch, self.received),
            State::Handed { to, at, receipt } => {
                format!(
                    "handed~{}~{}~{to}~{at}~{receipt}",
                    self.epoch, self.received
                )
            }
        }
    }
    fn decode(s: &str) -> Option<Rec> {
        let p: Vec<&str> = s.split('~').collect();
        let epoch = p.get(1)?.parse().ok()?;
        let received = p.get(2)?.parse().ok()?;
        let state = match (p[0], p.len()) {
            ("owned", 3) => State::Owned,
            ("deleted", 3) => State::Deleted,
            ("handed", 6) => State::Handed {
                to: p[3].into(),
                at: p[4].parse().ok()?,
                receipt: p[5].into(),
            },
            _ => return None,
        };
        Some(Rec {
            epoch,
            received,
            state,
        })
    }
}

// ----- The reader (ADR 0045 decision 2) ---------------------------------------

#[derive(Debug, PartialEq, Eq, Clone)]
enum View {
    Absent,
    Contested,
    Current { holder: String, rec: Rec },
}

struct World {
    nodes: Vec<String>,
}

impl World {
    fn read_set(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .nodes
            .iter()
            .flat_map(|x| [rec_key(x), mark_key(x), receipt_key(x)])
            .collect();
        keys.push(adoption_key());
        keys
    }

    fn justified_received(&self, s: &Store, x: &str, rec: &Rec) -> bool {
        // (a) creation: the oldest mark, received 0.
        let creator = self
            .nodes
            .iter()
            .filter_map(|y| s.kv.get(&mark_key(y)).map(|e| (e.create_rev, y.clone())))
            .min()
            .map(|(_, y)| y);
        if rec.received == 0 && creator.as_deref() == Some(x) {
            return true;
        }
        // (b) a valid receipt in x's own namespace, naming x.
        if let Some(p) = s.get(&receipt_key(x)).and_then(verify)
            && p.cluster == CLUSTER
            && p.graph == G
            && p.tenant == TENANT
            && p.dst == x
            && p.src != x
            && p.handed_epoch + 1 == rec.received
        {
            return true;
        }
        // (c) an operator record naming x at e.
        if let Some(v) = s.get(&adoption_key()) {
            let p: Vec<&str> = v.split('~').collect();
            if p.len() == 2
                && p[0] == x
                && p[1].parse::<u64>().ok().map(|e| e + 1) == Some(rec.received)
            {
                return true;
            }
        }
        false
    }

    fn view(&self, s: &Store) -> View {
        let mut best: Option<(u64, String, Rec)> = None;
        let mut tie = false;
        for x in &self.nodes {
            let Some(rec) = s.get(&rec_key(x)).and_then(Rec::decode) else {
                continue;
            };
            if rec.epoch < rec.received || !self.justified_received(s, x, &rec) {
                continue;
            }
            match &best {
                Some((r, _, _)) if rec.received < *r => {}
                Some((r, _, _)) if rec.received == *r => tie = true,
                _ => {
                    tie = false;
                    best = Some((rec.received, x.clone(), rec));
                }
            }
        }
        match best {
            None => View::Absent,
            Some(_) if tie => View::Contested,
            Some((_, holder, rec)) => View::Current { holder, rec },
        }
    }

    fn cmps(&self, s: &Store) -> Vec<Cmp> {
        self.read_set()
            .into_iter()
            .map(|k| {
                let r = s.mod_rev(&k);
                Cmp::ModRev(k, r)
            })
            .collect()
    }

    // ----- Honest transitions, each one guarded transaction ------------------

    fn create(&self, s: &mut Store, owner: &str) -> bool {
        if self.view(s) != View::Absent || self.nodes.iter().any(|x| s.get(&mark_key(x)).is_some())
        {
            return false;
        }
        let rec = Rec {
            epoch: 0,
            received: 0,
            state: State::Owned,
        };
        s.txn(
            owner,
            &self.cmps(s),
            vec![
                Op::Put(mark_key(owner), "1".into(), None),
                Op::Put(rec_key(owner), rec.encode(), None),
            ],
        )
        .is_ok()
    }

    fn claim(&self, s: &mut Store, owner: &str, lease: u64) -> Option<u64> {
        let View::Current { holder, rec } = self.view(s) else {
            return None;
        };
        if holder != owner || rec.state != State::Owned || s.get(&claim_key(owner)).is_some() {
            return None;
        }
        let new = Rec {
            epoch: rec.epoch + 1,
            ..rec
        };
        let mut cmps = self.cmps(s);
        cmps.push(Cmp::ModRev(claim_key(owner), 0));
        s.txn(
            owner,
            &cmps,
            vec![
                Op::Put(rec_key(owner), new.encode(), None),
                Op::Put(claim_key(owner), new.epoch.to_string(), Some(lease)),
            ],
        )
        .ok()
        .map(|_| new.epoch)
    }

    /// Source side of a handover: sign the handing record, release the claim.
    fn hand_over(&self, s: &mut Store, src: &str, dst: &str, move_id: u64) -> bool {
        let View::Current { holder, rec } = self.view(s) else {
            return false;
        };
        if holder != src || rec.state != State::Owned || src == dst {
            return false;
        }
        let payload = Payload {
            cluster: CLUSTER.into(),
            graph: G.into(),
            tenant: TENANT.into(),
            src: src.into(),
            dst: dst.into(),
            handed_epoch: rec.epoch,
            src_received: rec.received,
            move_id,
            position: 7,
        };
        let handed = Rec {
            state: State::Handed {
                to: dst.into(),
                at: rec.epoch,
                receipt: sign(src, &payload),
            },
            ..rec
        };
        s.txn(
            src,
            &self.cmps(s),
            vec![
                Op::Put(rec_key(src), handed.encode(), None),
                Op::Del(claim_key(src)),
            ],
        )
        .is_ok()
    }

    /// Destination side: verify the receipt, require the source's handing
    /// record to be the reader's current record (whole read set compared), no
    /// source claim, no own claim; then record, receipt copy and claim.
    fn take_over(&self, s: &mut Store, src: &str, dst: &str, lease: u64) -> Option<u64> {
        let View::Current { holder, rec } = self.view(s) else {
            return None;
        };
        let State::Handed { to, at, receipt } = &rec.state else {
            return None;
        };
        let p = verify(receipt)?;
        if holder != src || to != dst || p.dst != dst || p.src != src || p.handed_epoch != *at {
            return None;
        }
        let mut cmps = self.cmps(s);
        cmps.push(Cmp::ModRev(claim_key(src), 0));
        cmps.push(Cmp::ModRev(claim_key(dst), 0));
        let new = Rec {
            epoch: at + 1,
            received: at + 1,
            state: State::Owned,
        };
        s.txn(
            dst,
            &cmps,
            vec![
                Op::Put(rec_key(dst), new.encode(), None),
                Op::Put(receipt_key(dst), receipt.clone(), None),
                Op::Put(claim_key(dst), new.epoch.to_string(), Some(lease)),
            ],
        )
        .ok()
        .map(|_| new.epoch)
    }

    /// Deletion by the owner: the record becomes a tombstone that keeps its
    /// justification (ADR 0045 decision 7).
    fn delete(&self, s: &mut Store, owner: &str) -> bool {
        let View::Current { holder, rec } = self.view(s) else {
            return false;
        };
        if holder != owner || rec.state != State::Owned {
            return false;
        }
        let tomb = Rec {
            state: State::Deleted,
            ..rec
        };
        s.txn(
            owner,
            &self.cmps(s),
            vec![
                Op::Put(rec_key(owner), tomb.encode(), None),
                Op::Del(claim_key(owner)),
            ],
        )
        .is_ok()
    }

    /// Adoption (ADR 0031 under ADR 0037 Q11): the operator names x at e,
    /// then x claims e + 1 once the lost owner's claim is gone.
    fn adopt(&self, s: &mut Store, x: &str, lease: u64) -> Option<u64> {
        let View::Current { holder, rec } = self.view(s) else {
            return None;
        };
        if rec.state != State::Owned || s.get(&claim_key(&holder)).is_some() || holder == x {
            return None;
        }
        s.txn(
            "operator",
            &self.cmps(s),
            vec![Op::Put(adoption_key(), format!("{x}~{}", rec.epoch), None)],
        )
        .ok()?;
        let mut cmps = self.cmps(s);
        cmps.push(Cmp::ModRev(claim_key(&holder), 0));
        cmps.push(Cmp::ModRev(claim_key(x), 0));
        let new = Rec {
            epoch: rec.epoch + 1,
            received: rec.epoch + 1,
            state: State::Owned,
        };
        s.txn(
            x,
            &cmps,
            vec![
                Op::Put(rec_key(x), new.encode(), None),
                Op::Put(claim_key(x), new.epoch.to_string(), Some(lease)),
            ],
        )
        .ok()
        .map(|_| new.epoch)
    }
}

// ----- Deterministic PRNG -------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
}

// ----- Attacker: anything under its own prefix ----------------------------------

fn attacker_step(w: &World, s: &mut Store, rng: &mut Rng, me: &str, lease: u64) {
    // Signed values it can read anywhere (replay material) or make itself.
    let mut receipts: Vec<String> =
        s.kv.values()
            .filter_map(|v| {
                if verify(&v.value).is_some() {
                    Some(v.value.clone())
                } else {
                    Rec::decode(&v.value).and_then(|r| match r.state {
                        State::Handed { receipt, .. } => Some(receipt),
                        _ => None,
                    })
                }
            })
            .collect();
    let e = rng.below(12);
    let own = Payload {
        cluster: if rng.below(4) == 0 {
            "c2".into()
        } else {
            CLUSTER.into()
        },
        graph: if rng.below(4) == 0 {
            "g_other".into()
        } else {
            G.into()
        },
        tenant: TENANT.into(),
        src: me.into(),
        dst: rng.pick(&w.nodes).clone(),
        handed_epoch: e,
        src_received: rng.below(12),
        move_id: rng.below(1000),
        position: 0,
    };
    receipts.push(sign(me, &own));
    let any_receipt = rng.pick(&receipts).clone();
    let state = match rng.below(3) {
        0 => State::Owned,
        1 => State::Deleted,
        _ => State::Handed {
            to: rng.pick(&w.nodes).clone(),
            at: rng.below(12),
            receipt: any_receipt.clone(),
        },
    };
    let rec = Rec {
        epoch: rng.below(40),
        received: rng.below(12),
        state,
    };
    let ops = match rng.below(7) {
        0 => vec![Op::Put(rec_key(me), rec.encode(), None)],
        1 => vec![Op::Put(receipt_key(me), any_receipt, None)],
        2 => vec![Op::Put(mark_key(me), "1".into(), None)],
        3 => vec![Op::Put(
            claim_key(me),
            rng.below(40).to_string(),
            Some(lease),
        )],
        4 => vec![Op::Del(
            rng.pick(&[rec_key(me), receipt_key(me), mark_key(me), claim_key(me)])
                .clone(),
        )],
        5 => vec![
            Op::Put(rec_key(me), rec.encode(), None),
            Op::Put(receipt_key(me), any_receipt, None),
            Op::Put(claim_key(me), rec.epoch.to_string(), Some(lease)),
        ],
        // Try (and fail) to write someone else's keys: RBAC.
        _ => vec![Op::Put(rec_key(rng.pick(&w.nodes)), rec.encode(), None)],
    };
    let _ = s.txn(me, &[], ops);
}

// ----- Ghost state and checks ----------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Custody {
    Held {
        holder: String,
        epoch: u64,
    },
    /// Handed by `src` at `at`, to `dst`, not yet taken over.
    InFlight {
        src: String,
        dst: String,
        at: u64,
    },
    Deleted,
}

/// Checks P1, P2 and P4 while custody is honest. Returns a violation text.
fn check(
    w: &World,
    s: &Store,
    custody: &Custody,
    attacker: &str,
    last_epoch: &mut u64,
) -> Option<String> {
    let v = w.view(s);
    match custody {
        Custody::Held { holder, epoch } if holder != attacker => {
            let ok = matches!(&v, View::Current { holder: h, rec } if h == holder && rec.epoch == *epoch && rec.state == State::Owned);
            if !ok {
                return Some(format!(
                    "P4/P1: custody {holder}@{epoch}, readers see {v:?}"
                ));
            }
            if *epoch < *last_epoch {
                return Some(format!("P2: epoch {epoch} after {last_epoch}"));
            }
            *last_epoch = *epoch;
            // P1: the only live claim readers accept is the holder's at E,
            // and no other honest node holds a live claim.
            for x in &w.nodes {
                if x != holder && x != attacker && s.get(&claim_key(x)).is_some() {
                    return Some(format!("P1: honest {x} holds a claim while {holder} owns"));
                }
            }
        }
        Custody::InFlight { src, dst, at } if src != attacker => {
            let ok = matches!(&v, View::Current { holder: h, rec } if h == src && matches!(&rec.state, State::Handed { to, at: a, .. } if to == dst && a == at));
            if !ok {
                return Some(format!(
                    "P4: in flight {src}->{dst}@{at}, readers see {v:?}"
                ));
            }
        }
        Custody::Deleted => {
            if !matches!(&v, View::Current { rec, .. } if rec.state == State::Deleted) {
                return Some(format!("P4: deleted graph, readers see {v:?}"));
            }
        }
        _ => {}
    }
    None
}

#[derive(Clone, Copy, Debug)]
enum Class {
    /// Handovers among honest nodes and the attacker, attacker active.
    Handovers,
    /// The attacker created the graph and handed it away (variant 1).
    AttackerCreator,
    /// The attacker is a middle holder (variant 2).
    AttackerMiddle,
    /// Adoption by operator record, then more handovers.
    Adoption,
    /// Deletion, then the attacker tries to resurrect.
    Deletion,
}

fn run(seed: u64, class: Class) -> Result<usize, String> {
    let mut rng = Rng(seed ^ 0xA5A5_5A5A_1234_5678);
    let w = World {
        nodes: ["a", "b", "c", "n"].map(String::from).to_vec(),
    };
    let attacker = "n";
    let honest = ["a", "b", "c"];
    let mut s = Store::default();
    let mut leases: BTreeMap<String, u64> = BTreeMap::new();
    for x in &w.nodes {
        leases.insert(x.clone(), s.grant());
    }
    let creator = match class {
        Class::AttackerCreator => attacker,
        _ => *rng.pick(&honest),
    };
    assert!(w.create(&mut s, creator));
    let e = w.claim(&mut s, creator, leases[creator]).unwrap();
    let mut custody = Custody::Held {
        holder: creator.into(),
        epoch: e,
    };
    let mut last_epoch = 0;
    let mut move_id = 0;
    // Scripted prefix per class, then random steps.
    let script: Vec<&str> = match class {
        Class::AttackerCreator => vec![creator, "a"],
        Class::AttackerMiddle => vec![creator, attacker, if creator == "a" { "b" } else { "a" }],
        _ => vec![],
    };
    let mut steps = 0;
    for pair in script.windows(2) {
        move_id += 1;
        assert!(w.hand_over(&mut s, pair[0], pair[1], move_id));
        let e = w
            .take_over(&mut s, pair[0], pair[1], leases[pair[1]])
            .unwrap();
        custody = Custody::Held {
            holder: pair[1].into(),
            epoch: e,
        };
    }
    for _ in 0..60 {
        steps += 1;
        let roll = rng.below(10);
        match (&custody, roll) {
            (_, 0..=4) => attacker_step(&w, &mut s, &mut rng, attacker, leases[attacker]),
            (Custody::Held { holder, .. }, 5) => {
                let h = holder.clone();
                if let Some(e) = w.claim(&mut s, &h, leases[&h]).or_else(|| {
                    // Re-claim needs the claim gone: release and claim again.
                    let _ = s.txn(&h, &[], vec![Op::Del(claim_key(&h))]);
                    w.claim(&mut s, &h, leases[&h])
                }) {
                    custody = Custody::Held {
                        holder: h,
                        epoch: e,
                    };
                } else if h != attacker {
                    return Err(format!("P5: honest re-claim by {h} failed"));
                }
            }
            (Custody::Held { holder, epoch }, 6) => {
                let (h, ep) = (holder.clone(), *epoch);
                let dst = rng.pick(&w.nodes).clone();
                move_id += 1;
                if dst != h && w.hand_over(&mut s, &h, &dst, move_id) {
                    // Handed to the attacker: it may take over whenever it
                    // likes, so the graph is its own from now on.
                    custody = if dst == attacker {
                        Custody::Held {
                            holder: dst,
                            epoch: ep + 1,
                        }
                    } else {
                        Custody::InFlight {
                            src: h,
                            dst,
                            at: ep,
                        }
                    };
                } else if dst != h && h != attacker {
                    return Err(format!("P5: honest handover {h}->{dst} failed"));
                }
            }
            (Custody::InFlight { src, dst, .. }, 6..=7) => {
                let (src, dst) = (src.clone(), dst.clone());
                if let Some(e) = w.take_over(&mut s, &src, &dst, leases[&dst]) {
                    custody = Custody::Held {
                        holder: dst,
                        epoch: e,
                    };
                } else if src != attacker && dst != attacker {
                    return Err(format!("P5: honest take-over {src}->{dst} failed"));
                }
            }
            (Custody::Held { holder, .. }, 7)
                if matches!(class, Class::Adoption) && holder != attacker =>
            {
                // The owner is lost: its lease expires; the operator names an honest node.
                let h = holder.clone();
                s.expire(leases[&h]);
                leases.insert(h.clone(), s.grant());
                let x = honest.iter().find(|x| **x != h).unwrap();
                match w.adopt(&mut s, x, leases[*x]) {
                    Some(e) => {
                        custody = Custody::Held {
                            holder: (*x).into(),
                            epoch: e,
                        }
                    }
                    None => return Err("P5: adoption failed".into()),
                }
            }
            (Custody::Held { holder, .. }, 8)
                if matches!(class, Class::Deletion) && holder != attacker =>
            {
                let h = holder.clone();
                if w.delete(&mut s, &h) {
                    custody = Custody::Deleted;
                }
            }
            (_, 9) => {
                // An eager honest destination: any honest node acts on any
                // handing record that names it, as a watcher would. Only
                // the reader's acceptance of the source keeps this safe.
                for x in honest {
                    for src in &w.nodes {
                        let names_x = s.get(&rec_key(src)).and_then(Rec::decode).is_some_and(
                            |r| matches!(&r.state, State::Handed { to, .. } if to == x),
                        );
                        if names_x && let Some(e) = w.take_over(&mut s, src, x, leases[x]) {
                            custody = Custody::Held {
                                holder: x.into(),
                                epoch: e,
                            };
                        }
                    }
                }
            }
            _ => attacker_step(&w, &mut s, &mut rng, attacker, leases[attacker]),
        }
        if let Some(v) = check(&w, &s, &custody, attacker, &mut last_epoch) {
            return Err(format!("seed {seed} {class:?} step {steps}: {v}"));
        }
    }
    Ok(steps)
}

fn seeds() -> u64 {
    std::env::var("ADR0045_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000)
}

fn sweep(class: Class) {
    let n = seeds();
    let mut steps = 0;
    for seed in 0..n {
        match run(seed, class) {
            Ok(k) => steps += k,
            Err(v) => panic!("{v}"),
        }
    }
    eprintln!("{class:?}: {n} seeds, {steps} steps, 0 violations");
}

#[test]
fn sweep_handovers() {
    sweep(Class::Handovers);
}
#[test]
fn sweep_attacker_creator() {
    sweep(Class::AttackerCreator);
}
#[test]
fn sweep_attacker_middle() {
    sweep(Class::AttackerMiddle);
}
#[test]
fn sweep_adoption() {
    sweep(Class::Adoption);
}
#[test]
fn sweep_deletion() {
    sweep(Class::Deletion);
}

// ----- The two ADR 0037 counterexamples, now closed ------------------------------

fn world() -> World {
    World {
        nodes: ["w", "n", "y"].map(String::from).to_vec(),
    }
}

#[test]
fn variant_1_creator_can_no_longer_regain() {
    let w = world();
    let mut s = Store::default();
    let (ln, ly) = (s.grant(), s.grant());
    assert!(w.create(&mut s, "n"));
    assert_eq!(w.claim(&mut s, "n", ln), Some(1));
    assert!(w.hand_over(&mut s, "n", "y", 1));
    assert_eq!(w.take_over(&mut s, "n", "y", ly), Some(2));
    // The same attack as in the ADR 0037 counterexample.
    let forged = Rec {
        epoch: 100,
        received: 0,
        state: State::Owned,
    };
    s.txn(
        "n",
        &[],
        vec![
            Op::Put(rec_key("n"), forged.encode(), None),
            Op::Put(claim_key("n"), "100".into(), Some(ln)),
        ],
    )
    .unwrap();
    // y's record is justified by n's signed receipt, stored under y; its
    // received epoch 2 beats n's 0.
    assert!(matches!(w.view(&s), View::Current { holder, rec } if holder == "y" && rec.epoch == 2));
}

#[test]
fn variant_2_former_holder_can_no_longer_regain() {
    let w = world();
    let mut s = Store::default();
    let (lw, ln, ly) = (s.grant(), s.grant(), s.grant());
    assert!(w.create(&mut s, "w"));
    w.claim(&mut s, "w", lw).unwrap();
    assert!(w.hand_over(&mut s, "w", "n", 1));
    assert_eq!(w.take_over(&mut s, "w", "n", ln), Some(2));
    assert!(w.hand_over(&mut s, "n", "y", 2));
    assert_eq!(w.take_over(&mut s, "n", "y", ly), Some(3));
    let forged = Rec {
        epoch: 50,
        received: 2,
        state: State::Owned,
    };
    s.txn(
        "n",
        &[],
        vec![
            Op::Put(rec_key("n"), forged.encode(), None),
            Op::Put(claim_key("n"), "50".into(), Some(ln)),
        ],
    )
    .unwrap();
    // n's record is still justified (w's receipt under n), but y's received
    // epoch 3 is higher.
    assert!(matches!(w.view(&s), View::Current { holder, .. } if holder == "y"));
}

#[test]
fn a_forger_cannot_win() {
    let w = world();
    let mut s = Store::default();
    let ly = s.grant();
    assert!(w.create(&mut s, "y"));
    w.claim(&mut s, "y", ly).unwrap();
    // n claims y handed it the graph: it can only sign with its own key, and
    // a receipt signed by n names n as source.
    let p = Payload {
        cluster: CLUSTER.into(),
        graph: G.into(),
        tenant: TENANT.into(),
        src: "y".into(),
        dst: "n".into(),
        handed_epoch: 1,
        src_received: 0,
        move_id: 9,
        position: 0,
    };
    let forged_sig = sign("n", &p); // signer n, payload says src y
    let rec = Rec {
        epoch: 2,
        received: 2,
        state: State::Owned,
    };
    s.txn(
        "n",
        &[],
        vec![
            Op::Put(rec_key("n"), rec.encode(), None),
            Op::Put(receipt_key("n"), forged_sig, None),
        ],
    )
    .unwrap();
    assert!(matches!(w.view(&s), View::Current { holder, .. } if holder == "y"));
}

#[test]
fn a_replayed_receipt_does_not_win() {
    // y received g from n at 1 (receipt n->y@1). Later y hands g back to n,
    // and n is then compromised and replays... nothing useful: the old
    // receipt names y. And y (if compromised instead) replaying n->y@1 gets
    // received 2, below n's received 3 + 1.
    let w = world();
    let mut s = Store::default();
    let (ln, ly) = (s.grant(), s.grant());
    assert!(w.create(&mut s, "n"));
    w.claim(&mut s, "n", ln).unwrap();
    assert!(w.hand_over(&mut s, "n", "y", 1));
    w.take_over(&mut s, "n", "y", ly).unwrap(); // y received 2
    assert!(w.hand_over(&mut s, "y", "n", 2));
    w.take_over(&mut s, "y", "n", ln).unwrap(); // n received 3
    // y compromised: rewrite its record back to owned at received 2, keeping
    // the genuine old receipt n->y@1 in its namespace.
    let rec = Rec {
        epoch: 99,
        received: 2,
        state: State::Owned,
    };
    s.txn("y", &[], vec![Op::Put(rec_key("y"), rec.encode(), None)])
        .unwrap();
    assert!(matches!(w.view(&s), View::Current { holder, .. } if holder == "n"));
}

#[test]
fn rbac_holds() {
    let mut s = Store::default();
    assert_eq!(
        s.txn("n", &[], vec![Op::Put(rec_key("y"), "x".into(), None)]),
        Err(TxnErr::Denied)
    );
    assert_eq!(
        s.txn("n", &[], vec![Op::Put(adoption_key(), "n~1".into(), None)]),
        Err(TxnErr::Denied)
    );
}
