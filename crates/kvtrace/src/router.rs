//! Routers: which engine instance a request goes to (step 1 of
//! `docs/design/local-tiers.md`, answer 7).
//!
//! * `round-robin`: request `i` goes to instance `i mod instances`.
//! * `session`: a request with a `session_id` goes to the instance
//!   [`session_instance`] gives for it, the same for every request of the
//!   session. A request without one goes to the next instance of a
//!   round-robin counter that only such requests advance, so a trace with
//!   no sessions routes as `round-robin` does.
//! * `prefix`: production-stack's `prefixaware` router
//!   (`src/vllm_router/routers/routing_logic.py:852-957` at
//!   `vllm-stack-0.1.14`) on chunk ids instead of 128-character text
//!   chunks. A trie maps each prefix of chunk ids to the instances it was
//!   sent to and is never evicted. A request walks the trie along its
//!   chunks; the candidates are the instances on the deepest node reached,
//!   or every instance when the first chunk is not in the trie. One
//!   candidate is chosen with the seeded generator ([`SplitMix64`]), and the
//!   request's chunks are inserted under it.
//!
//! The generator and the session hash are defined here, so the same seed
//! gives the same routing on every platform and Rust version. The prefix
//! router draws from the generator only when there are two or more
//! candidates.
//!
//! Requests arrive one at a time, so every trie node below the root has
//! exactly one instance: all requests with the same first chunk go to the
//! instance the first of them went to. A trace whose requests all start with
//! the same chunk uses one instance.

use std::collections::HashMap;

use crate::{Error, Request};

/// SplitMix64 (Steele, Lea and Flood, 2014), the generator of the `prefix`
/// router's tie-breaks. Its output depends only on the seed.
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

const GOLDEN_GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;

/// SplitMix64's output function.
fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// `floor(x * n / 2^64)`: maps a uniform `u64` onto `0..n`.
fn scale(x: u64, n: u32) -> u32 {
    ((u128::from(x) * u128::from(n)) >> 64) as u32
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN_GAMMA);
        mix64(self.state)
    }

    /// A value in `0..n`, `floor(next_u64() * n / 2^64)`. `n` must be
    /// positive.
    pub fn below(&mut self, n: u32) -> u32 {
        scale(self.next_u64(), n)
    }
}

/// The instance the `session` router sends `session_id` to among
/// `instances`: the first SplitMix64 output for seed `session_id`, scaled
/// to `0..instances` as [`SplitMix64::below`] does. `instances` must be
/// positive.
pub fn session_instance(session_id: u64, instances: u32) -> u32 {
    scale(mix64(session_id.wrapping_add(GOLDEN_GAMMA)), instances)
}

/// The routers the filter implements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RouterKind {
    RoundRobin,
    Session,
    Prefix,
}

impl RouterKind {
    /// Every router.
    pub const ALL: &'static [Self] = &[Self::RoundRobin, Self::Session, Self::Prefix];

    /// The router's name, as recorded in `kvtrace.tiers.router`.
    pub fn name(self) -> &'static str {
        match self {
            Self::RoundRobin => "round-robin",
            Self::Session => "session",
            Self::Prefix => "prefix",
        }
    }

    /// The router whose [`name`](Self::name) is `name`.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|k| k.name() == name)
    }
}

/// Production-stack's hash trie, keyed on chunk ids. Node 0 is the root.
#[derive(Debug, Clone)]
struct Trie {
    /// `(parent, chunk id)` → child.
    edges: HashMap<(u32, u64), u32>,
    /// Per node, the instances sent the prefix it ends, ascending.
    owners: Vec<Vec<u32>>,
}

impl Trie {
    fn new() -> Self {
        Self {
            edges: HashMap::new(),
            owners: vec![Vec::new()],
        }
    }

    /// The deepest node on `chunks`' path, or `None` when `chunks` is empty
    /// or its first chunk is not in the trie.
    fn deepest(&self, chunks: &[u64]) -> Option<u32> {
        let mut node = 0;
        let mut deepest = None;
        for &id in chunks {
            match self.edges.get(&(node, id)) {
                Some(&child) => {
                    node = child;
                    deepest = Some(child);
                }
                None => break,
            }
        }
        deepest
    }

    /// Add `instance` to every node on `chunks`' path, creating nodes.
    fn insert(&mut self, chunks: &[u64], instance: u32) -> Result<(), Error> {
        let mut node = 0;
        for &id in chunks {
            node = match self.edges.get(&(node, id)) {
                Some(&child) => child,
                None => {
                    let child = u32::try_from(self.owners.len()).map_err(|_| {
                        Error::Tiers("the prefix router's trie exceeds 2^32 nodes".into())
                    })?;
                    self.owners.push(Vec::new());
                    self.edges.insert((node, id), child);
                    child
                }
            };
            let owners = &mut self.owners[node as usize];
            if let Err(i) = owners.binary_search(&instance) {
                owners.insert(i, instance);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
enum State {
    RoundRobin { next: u64 },
    Session { next_unsessioned: u64 },
    Prefix { trie: Trie, rng: SplitMix64 },
}

/// A router's state. [`route`](Self::route) must see the requests in trace
/// order.
#[derive(Debug, Clone)]
pub struct Router {
    kind: RouterKind,
    instances: u32,
    seed: u64,
    state: State,
}

impl Router {
    /// A router over `instances` instances. `seed` seeds the `prefix`
    /// router's tie-breaks; the other routers do not use it. Refuses 0
    /// instances.
    pub fn new(kind: RouterKind, instances: u32, seed: u64) -> Result<Self, Error> {
        if instances == 0 {
            return Err(Error::Tiers("instances is 0".into()));
        }
        let state = match kind {
            RouterKind::RoundRobin => State::RoundRobin { next: 0 },
            RouterKind::Session => State::Session {
                next_unsessioned: 0,
            },
            RouterKind::Prefix => State::Prefix {
                trie: Trie::new(),
                rng: SplitMix64::new(seed),
            },
        };
        Ok(Self {
            kind,
            instances,
            seed,
            state,
        })
    }

    pub fn kind(&self) -> RouterKind {
        self.kind
    }

    pub fn instances(&self) -> u32 {
        self.instances
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// The instance for `req`, below [`instances`](Self::instances).
    pub fn route(&mut self, req: &Request) -> Result<u32, Error> {
        let n = self.instances;
        let round_robin = |next: &mut u64| {
            let k = (*next % u64::from(n)) as u32;
            *next += 1;
            k
        };
        Ok(match &mut self.state {
            State::RoundRobin { next } => round_robin(next),
            State::Session { next_unsessioned } => match req.session_id {
                Some(s) => session_instance(s, n),
                None => round_robin(next_unsessioned),
            },
            State::Prefix { trie, rng } => {
                let k = match trie.deepest(&req.chunks) {
                    Some(node) => {
                        let owners = &trie.owners[node as usize];
                        match owners.len() {
                            1 => owners[0],
                            m => owners[rng.below(m as u32) as usize],
                        }
                    }
                    None if n == 1 => 0,
                    None => rng.below(n),
                };
                trie.insert(&req.chunks, k)?;
                k
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(chunks: &[u64], session: Option<u64>) -> Request {
        let mut r = Request::new(0, 0, 1000, 0, chunks.to_vec());
        r.session_id = session;
        r
    }

    fn route_all(router: &mut Router, reqs: &[Request]) -> Vec<u32> {
        reqs.iter().map(|r| router.route(r).unwrap()).collect()
    }

    /// The published SplitMix64 outputs for seed 0, so the generator cannot
    /// change without this test failing.
    #[test]
    fn splitmix64_reference_outputs() {
        let mut g = SplitMix64::new(0);
        assert_eq!(g.next_u64(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(g.next_u64(), 0x6e78_9e6a_a1b9_65f4);
        assert_eq!(g.next_u64(), 0x06c4_5d18_8009_454f);
        assert_eq!(g.next_u64(), 0xf88b_b8a8_724c_81ec);
        // below(): the top bits of the output.
        let mut g = SplitMix64::new(0);
        assert_eq!([g.below(2), g.below(3), g.below(4)], [1, 1, 0]);
    }

    #[test]
    fn round_robin_cycles() {
        let mut r = Router::new(RouterKind::RoundRobin, 3, 0).unwrap();
        let reqs: Vec<Request> = (0..7).map(|i| req(&[i], Some(5))).collect();
        assert_eq!(route_all(&mut r, &reqs), [0, 1, 2, 0, 1, 2, 0]);
    }

    #[test]
    fn session_routes_a_session_to_one_instance_and_null_round_robin() {
        let n = 4;
        let mut r = Router::new(RouterKind::Session, n, 0).unwrap();
        // The expected instances for sessions 0 and 1, from SplitMix64's
        // first outputs for seeds 0 and 1 (top two bits).
        let s0 = session_instance(0, n);
        let s1 = session_instance(1, n);
        assert_eq!(s0, 3); // 0xe220a8397b1dcdaf
        assert_eq!(s1, 2); // 0x910a2dec89025cc1
        let reqs = [
            req(&[1], None),
            req(&[2], Some(0)),
            req(&[3], None),
            req(&[4], Some(1)),
            req(&[5], Some(0)),
            req(&[6], None),
            req(&[7], None),
            req(&[8], None),
            req(&[9], Some(1)),
        ];
        // Null sessions take 0, 1, 2, 3, 0 in turn; sessioned requests do
        // not advance that counter.
        assert_eq!(route_all(&mut r, &reqs), [0, s0, 1, s1, s0, 2, 3, 0, s1]);
        // With no sessions at all it is round-robin.
        let mut s = Router::new(RouterKind::Session, n, 0).unwrap();
        let mut rr = Router::new(RouterKind::RoundRobin, n, 0).unwrap();
        let plain: Vec<Request> = (0..9).map(|i| req(&[i], None)).collect();
        assert_eq!(route_all(&mut s, &plain), route_all(&mut rr, &plain));
    }

    /// Expected instances worked out by hand. Seed 0, 3 instances. The
    /// generator's outputs are 0xe220…, 0x6e78…, 0x06c4…, 0xf88b…, 0x1b39…;
    /// `below(3)` is `floor(x * 3 / 2^64)`: 2, 1, 0, 2, 0.
    ///
    /// | req | chunks | deepest node: owners | candidates | draw | instance |
    /// |-----|--------|----------------------|------------|------|----------|
    /// | A | 1,2,3 | none | 0,1,2 (tie) | 0xe220… → 2 | 2 |
    /// | B | 1,2,4 | [1,2]: {2} | {2} | none | 2 |
    /// | C | 5,6 | none | 0,1,2 (tie) | 0x6e78… → 1 | 1 |
    /// | D | 5,7 | [5]: {1} | {1} | none | 1 |
    /// | E | 9 | none | 0,1,2 (tie) | 0x06c4… → 0 | 0 |
    /// | F | 9,5 | [9]: {0} | {0} | none | 0 |
    /// | G | 1 | [1]: {2} | {2} | none | 2 |
    /// | H | (none) | none | 0,1,2 (tie) | 0xf88b… → 2 | 2 |
    /// | I | 4,1 | none | 0,1,2 (tie) | 0x1b39… → 0 | 0 |
    ///
    /// F shows that the match starts at the first chunk: [5] is owned by 1,
    /// but F starts with 9. A tie arises only at the root: the owners along
    /// a path are nested (a request is inserted under one of the owners of
    /// the deepest node it reached), so every node has one owner and the
    /// first request with a given first chunk decides where all later ones
    /// go.
    #[test]
    fn prefix_router_hand_worked() {
        let mut r = Router::new(RouterKind::Prefix, 3, 0).unwrap();
        let reqs = [
            req(&[1, 2, 3], None),
            req(&[1, 2, 4], None),
            req(&[5, 6], None),
            req(&[5, 7], None),
            req(&[9], None),
            req(&[9, 5], None),
            req(&[1], None),
            req(&[], None),
            req(&[4, 1], None),
        ];
        assert_eq!(route_all(&mut r, &reqs), [2, 2, 1, 1, 0, 0, 2, 2, 0]);
    }

    #[test]
    fn prefix_router_same_seed_same_output() {
        let reqs: Vec<Request> = (0..200u64)
            .map(|i| req(&[i % 17, 1000 + i], None))
            .collect();
        let run = |seed| {
            route_all(
                &mut Router::new(RouterKind::Prefix, 4, seed).unwrap(),
                &reqs,
            )
        };
        let a = run(7);
        assert_eq!(a, run(7));
        // Requests 0 to 16 each have a new first chunk, so each takes the
        // generator's next draw over 4 instances.
        let mut g = SplitMix64::new(7);
        let draws: Vec<u32> = (0..17).map(|_| g.below(4)).collect();
        assert_eq!(&a[..17], &draws[..]);
        // Later requests follow their first chunk.
        for (i, &k) in a.iter().enumerate() {
            assert_eq!(k, a[i % 17], "request {i}");
        }
        assert_ne!(a, run(8));
    }
}
