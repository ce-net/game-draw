//! Tiles — how an **infinite** shared canvas is sharded across the mesh.
//!
//! Co-Draw's canvas is unbounded: a player can pan forever in any direction and keep drawing. A
//! single authoritative node owning "the board" cannot represent that — there is no finite board to
//! own, and broadcasting every stroke on the plane to every client is a quadratic firehose. The
//! infinite canvas is therefore cut into a lattice of fixed-size square **tiles** addressed by signed
//! integer coordinates `(tx, ty)` over the whole `(−∞, +∞)²` plane. Each tile is an independent unit
//! of **authority**, **interest**, and **replication**:
//!
//! * **Distribution / concurrency** — every populated tile is assigned to one owning mesh node by
//!   *rendezvous hashing* (HRW — highest random weight) over the live capacity atlas. Tiles spread
//!   across the fabric, so authority for the canvas is spread across many nodes and many tile
//!   simulations tick in parallel. Adding a node steals only `~1/N` of the live tiles (minimal
//!   reshuffle); losing a node re-homes only that node's tiles. The plane is infinite but the live
//!   tile *set* (tiles anyone has actually drawn in or is looking at) is finite, so the ring only ever
//!   ranges over real work.
//! * **Interest management / latency** — a client subscribes only to the tiles inside its viewport
//!   (plus a one-tile margin), so a player drawing in one region never receives — and a tile host
//!   never sends them — strokes from a region a billion pixels away. Traffic scales with *local
//!   density*, not with the global canvas.
//!
//! This module is pure and deterministic: given the same `(tile, candidate node ids)` every node
//! computes the **same** owner with no coordinator, which the unit/property tests pin down. The live
//! atlas comes from [`ce_rs::CeClient::atlas`]; turning an atlas into an owner is
//! [`owner_of`](TileRing::owner_of) on a [`TileRing`].

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::wire::{BOARD_H, BOARD_W};

/// Tile edge length in logical canvas units. One tile is exactly the legacy single-board resolution
/// ([`BOARD_W`] × [`BOARD_H`]), so a single tile is a drop-in for the old finite board and the world
/// is "infinitely many boards" stitched edge to edge.
pub const TILE_W: i64 = BOARD_W as i64;
pub const TILE_H: i64 = BOARD_H as i64;

/// A tile coordinate on the infinite canvas lattice. `(0, 0)` is the home tile; tiles extend in every
/// direction over the full signed integer range, so the canvas has no edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Tile {
    /// Tile column (canvas x divided by [`TILE_W`], floored toward −∞).
    pub tx: i64,
    /// Tile row (canvas y divided by [`TILE_H`], floored toward −∞).
    pub ty: i64,
}

impl Tile {
    /// New tile at `(tx, ty)`.
    pub fn new(tx: i64, ty: i64) -> Self {
        Tile { tx, ty }
    }

    /// The tile containing an absolute canvas point `(x, y)`. Uses floor division so negative
    /// coordinates map to the correct tile (e.g. `x = -1` is in tile column `-1`, not `0`).
    pub fn at(x: i64, y: i64) -> Tile {
        Tile { tx: x.div_euclid(TILE_W), ty: y.div_euclid(TILE_H) }
    }

    /// The local-within-tile coordinate of an absolute canvas point, in `0..TILE_W` × `0..TILE_H`.
    /// A tile host stores and reasons about its strokes in this tile-local space, so each tile is an
    /// independent board regardless of where it sits on the infinite plane.
    pub fn local(x: i64, y: i64) -> (i32, i32) {
        (x.rem_euclid(TILE_W) as i32, y.rem_euclid(TILE_H) as i32)
    }

    /// The absolute canvas origin (top-left) of this tile.
    pub fn origin(self) -> (i64, i64) {
        (self.tx * TILE_W, self.ty * TILE_H)
    }

    /// A stable, filesystem/topic-safe key for this tile (`t<tx>_<ty>`, with `m` for minus so no
    /// `-` appears). Used to build per-tile gossipsub topics, service names, and snapshot keys.
    pub fn key(self) -> String {
        fn part(v: i64) -> String {
            if v < 0 { format!("m{}", v.unsigned_abs()) } else { v.to_string() }
        }
        format!("t{}_{}", part(self.tx), part(self.ty))
    }
}

/// A rectangular viewport on the canvas, in absolute coordinates. A client reports it so the system
/// can compute exactly which tiles it needs (interest management).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Viewport {
    pub x0: i64,
    pub y0: i64,
    pub x1: i64,
    pub y1: i64,
}

/// Hard cap on tiles a single viewport can demand, so a client cannot ask to subscribe to a
/// near-infinite span (a zoomed-all-the-way-out / malformed viewport) and fan out the whole mesh.
pub const MAX_INTEREST_TILES: usize = 64;

impl Viewport {
    /// New viewport; the corners are normalized so `x0<=x1`, `y0<=y1`.
    pub fn new(x0: i64, y0: i64, x1: i64, y1: i64) -> Self {
        Viewport { x0: x0.min(x1), y0: y0.min(y1), x1: x0.max(x1), y1: y0.max(y1) }
    }

    /// The set of tiles this viewport overlaps, expanded by a one-tile `margin` so strokes that
    /// straddle a tile edge and pre-fetch of adjacent tiles work smoothly. Bounded by
    /// [`MAX_INTEREST_TILES`]: an over-large viewport is clamped to the tiles nearest its centre, so a
    /// client always gets a finite, bounded interest set. Returned sorted + deduplicated.
    pub fn interest(self, margin: i64) -> Vec<Tile> {
        let m = margin.max(0);
        let lo = Tile::at(self.x0, self.y0);
        let hi = Tile::at(self.x1, self.y1);
        let (cx0, cx1) = (lo.tx - m, hi.tx + m);
        let (cy0, cy1) = (lo.ty - m, hi.ty + m);

        // If the raw span exceeds the cap, clamp to a centred window that fits the budget.
        let span_x = (cx1 - cx0 + 1).max(1);
        let span_y = (cy1 - cy0 + 1).max(1);
        let (cx0, cx1, cy0, cy1) = if (span_x.saturating_mul(span_y)) as usize > MAX_INTEREST_TILES {
            let side = (MAX_INTEREST_TILES as f64).sqrt() as i64;
            let half = (side / 2).max(0);
            let mcx = (lo.tx + hi.tx) / 2;
            let mcy = (lo.ty + hi.ty) / 2;
            (mcx - half, mcx + half, mcy - half, mcy + half)
        } else {
            (cx0, cx1, cy0, cy1)
        };

        let mut out = BTreeSet::new();
        for ty in cy0..=cy1 {
            for tx in cx0..=cx1 {
                out.insert(Tile { tx, ty });
                if out.len() >= MAX_INTEREST_TILES {
                    return out.into_iter().collect();
                }
            }
        }
        out.into_iter().collect()
    }
}

/// FNV-1a 64-bit hash — small, deterministic, dependency-free, good enough to mix a tile id with a
/// node id for rendezvous weighting. Determinism across nodes/platforms is the only requirement (every
/// node must compute the identical weight), which a fixed-constant FNV gives.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// A SplitMix64 finalizer: a bijective avalanche that scrambles every input bit across all 64 output
/// bits. FNV-1a alone has weak high-bit avalanche, so its raw output makes a poor HRW score (one new
/// candidate can win ~half the tiles instead of ~1/n, breaking the minimal-disruption property). Run
/// the FNV digest through this and the weights become uniform, restoring proper rendezvous behavior.
/// It is a fixed-constant pure function, so it stays deterministic across nodes and platforms.
fn mix64(mut h: u64) -> u64 {
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// The rendezvous weight of `(tile, node)`: the node that maximizes this weight owns the tile. Mixing
/// the tile coordinates into the node-id hash means each tile independently prefers a (likely)
/// different node, spreading the live tile set across the candidate set.
fn weight(tile: Tile, node_id: &str) -> u64 {
    let mut buf = Vec::with_capacity(node_id.len() + 16);
    buf.extend_from_slice(&tile.tx.to_le_bytes());
    buf.extend_from_slice(&tile.ty.to_le_bytes());
    buf.extend_from_slice(node_id.as_bytes());
    mix64(fnv1a64(&buf))
}

/// A snapshot of the candidate hosts a tile can be assigned to. Built from the live atlas
/// ([`from_atlas`](TileRing::from_atlas)); kept sorted + deduplicated so ownership is a pure function
/// of the *set* of candidates, independent of atlas ordering.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TileRing {
    nodes: Vec<String>,
}

impl TileRing {
    /// Build a ring from explicit candidate node ids (sorted + deduplicated, empties dropped).
    pub fn new(nodes: impl IntoIterator<Item = String>) -> Self {
        let set: BTreeSet<String> = nodes.into_iter().filter(|n| !n.is_empty()).collect();
        TileRing { nodes: set.into_iter().collect() }
    }

    /// Build a ring from a live capacity atlas. Only nodes seen within `max_age_secs` (relative to
    /// `now_secs`) and advertising at least one CPU core are eligible — a stale or zero-capacity entry
    /// must not be handed authority. `self_id` is always included (the local node is always a valid
    /// candidate to host its own tiles in the single-node / bootstrap case).
    pub fn from_atlas(
        atlas: &[ce_rs::AtlasEntry],
        self_id: &str,
        now_secs: u64,
        max_age_secs: u64,
    ) -> Self {
        let mut nodes: BTreeSet<String> = atlas
            .iter()
            .filter(|e| e.cpu_cores >= 1)
            .filter(|e| now_secs.saturating_sub(e.last_seen_secs) <= max_age_secs)
            .map(|e| e.node_id.clone())
            .collect();
        if !self_id.is_empty() {
            nodes.insert(self_id.to_string());
        }
        TileRing { nodes: nodes.into_iter().collect() }
    }

    /// The candidate node ids (sorted).
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    /// Number of candidate hosts.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// True when there are no candidates.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// The owner of a tile: the candidate with the highest rendezvous weight, ties broken by the
    /// lexicographically smallest node id (so the choice is total and reproducible everywhere). `None`
    /// only when the ring is empty.
    pub fn owner_of(&self, tile: Tile) -> Option<&str> {
        self.nodes
            .iter()
            .max_by(|a, b| {
                let (wa, wb) = (weight(tile, a), weight(tile, b));
                // Highest weight wins; on a weight tie prefer the smaller id (reverse, because max_by
                // keeps the larger element and we want the *smaller* id to win the tie).
                wa.cmp(&wb).then_with(|| b.cmp(a))
            })
            .map(|s| s.as_str())
    }

    /// Of a set of live (populated / observed) tiles, those this `me` node owns under the current
    /// ring. The plane is infinite, so unlike a fixed grid we never enumerate all tiles — we only ever
    /// shard the *live* set the room actually uses. The union of `tiles_owned_by` across all live
    /// nodes is the whole live set, with no tile owned twice.
    pub fn tiles_owned_by<'a>(&self, me: &str, live: impl IntoIterator<Item = &'a Tile>) -> Vec<Tile> {
        live.into_iter().copied().filter(|&t| self.owner_of(t) == Some(me)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(ids: &[&str]) -> TileRing {
        TileRing::new(ids.iter().map(|s| s.to_string()))
    }

    #[test]
    fn point_maps_into_the_right_tile_including_negatives() {
        assert_eq!(Tile::at(0, 0), Tile::new(0, 0));
        assert_eq!(Tile::at(TILE_W - 1, TILE_H - 1), Tile::new(0, 0));
        assert_eq!(Tile::at(TILE_W, TILE_H), Tile::new(1, 1));
        // Negative coordinates floor toward −∞: x=-1 is in tile column -1.
        assert_eq!(Tile::at(-1, -1), Tile::new(-1, -1));
        assert_eq!(Tile::at(-TILE_W, -TILE_H), Tile::new(-1, -1));
        assert_eq!(Tile::at(-TILE_W - 1, 0), Tile::new(-2, 0));
    }

    #[test]
    fn local_coords_are_always_in_tile_bounds() {
        for (x, y) in [(0, 0), (-1, -1), (TILE_W + 5, TILE_H + 7), (-TILE_W - 3, -2)] {
            let (lx, ly) = Tile::local(x, y);
            assert!((0..TILE_W as i32).contains(&lx), "lx {lx} out of bounds for {x}");
            assert!((0..TILE_H as i32).contains(&ly), "ly {ly} out of bounds for {y}");
        }
    }

    #[test]
    fn tile_key_is_topic_safe_and_unique() {
        assert_eq!(Tile::new(0, 0).key(), "t0_0");
        assert_eq!(Tile::new(3, 7).key(), "t3_7");
        assert_eq!(Tile::new(-2, 5).key(), "tm2_5");
        assert_ne!(Tile::new(-2, 5).key(), Tile::new(2, 5).key());
        // No raw minus signs (topic-safe).
        assert!(!Tile::new(-2, -5).key().contains('-'));
    }

    #[test]
    fn viewport_interest_is_the_overlapped_tiles_plus_margin() {
        // A viewport fully inside tile (0,0) with margin 1 sees a 3×3 block.
        let vp = Viewport::new(10, 10, 20, 20);
        let tiles = vp.interest(1);
        assert_eq!(tiles.len(), 9);
        assert!(tiles.contains(&Tile::new(0, 0)));
        assert!(tiles.contains(&Tile::new(-1, -1)));
        assert!(tiles.contains(&Tile::new(1, 1)));
        // Margin 0 = just the overlapped tile.
        assert_eq!(Viewport::new(10, 10, 20, 20).interest(0), vec![Tile::new(0, 0)]);
    }

    #[test]
    fn viewport_interest_is_bounded_for_a_huge_span() {
        // A pathological viewport spanning a million tiles must clamp to the budget, not explode.
        let vp = Viewport::new(-5_000_000, -5_000_000, 5_000_000, 5_000_000);
        let tiles = vp.interest(2);
        assert!(tiles.len() <= MAX_INTEREST_TILES, "interest set must stay bounded");
        assert!(!tiles.is_empty());
    }

    #[test]
    fn owner_is_deterministic_and_coordinator_free() {
        // Two independently-built rings over the same candidate SET agree on every tile's owner.
        let a = ring(&["nodeA", "nodeB", "nodeC", "nodeD"]);
        let b = ring(&["nodeD", "nodeC", "nodeB", "nodeA"]); // different order, same set
        assert_eq!(a, b, "ring is order-independent");
        for tx in -3..3 {
            for ty in -3..3 {
                assert_eq!(a.owner_of(Tile::new(tx, ty)), b.owner_of(Tile::new(tx, ty)));
            }
        }
    }

    #[test]
    fn live_tiles_partition_with_no_gaps_or_overlap() {
        let r = ring(&["n1", "n2", "n3", "n4", "n5"]);
        let live: Vec<Tile> = (-4..4).flat_map(|tx| (-4..4).map(move |ty| Tile::new(tx, ty))).collect();
        let mut covered = 0usize;
        for n in r.nodes() {
            covered += r.tiles_owned_by(n, &live).len();
        }
        assert_eq!(covered, live.len(), "every live tile owned by exactly one node");
        for t in &live {
            let o = r.owner_of(*t).unwrap();
            assert!(r.nodes().iter().any(|n| n == o));
        }
    }

    #[test]
    fn empty_ring_owns_nothing() {
        let r = TileRing::new(Vec::<String>::new());
        assert!(r.is_empty());
        assert_eq!(r.owner_of(Tile::new(0, 0)), None);
    }

    #[test]
    fn single_node_owns_every_live_tile() {
        let r = ring(&["solo"]);
        let live: Vec<Tile> = (0..20).map(|i| Tile::new(i, i * 3 - 7)).collect();
        assert_eq!(r.tiles_owned_by("solo", &live).len(), live.len());
    }

    #[test]
    fn from_atlas_excludes_stale_and_zero_capacity() {
        let atlas: Vec<ce_rs::AtlasEntry> = vec![
            serde_json::from_str(r#"{"node_id":"good","cpu_cores":4,"mem_mb":8000,"running_jobs":0,"last_seen_secs":100,"tags":[]}"#).unwrap(),
            serde_json::from_str(r#"{"node_id":"stale","cpu_cores":4,"mem_mb":8000,"running_jobs":0,"last_seen_secs":1,"tags":[]}"#).unwrap(),
            serde_json::from_str(r#"{"node_id":"nocpu","cpu_cores":0,"mem_mb":8000,"running_jobs":0,"last_seen_secs":100,"tags":[]}"#).unwrap(),
        ];
        let r = TileRing::from_atlas(&atlas, "me", 120, 60);
        // good + me survive; stale (seen at 1, now 120, age 119>60) and nocpu (0 cores) are excluded.
        assert!(r.nodes().iter().any(|n| n == "good"));
        assert!(r.nodes().iter().any(|n| n == "me"));
        assert!(!r.nodes().iter().any(|n| n == "stale"));
        assert!(!r.nodes().iter().any(|n| n == "nocpu"));
    }

    use proptest::prelude::*;

    proptest! {
        /// Adding a node re-homes only a small fraction of the live tiles (minimal disruption — the
        /// HRW property that makes the canvas elastic). Most tiles keep their owner when the candidate
        /// set grows by one.
        #[test]
        fn prop_adding_a_node_moves_few_tiles(
            seed in any::<u64>(),
        ) {
            let base: Vec<String> = (0..6).map(|i| format!("node-{i}")).collect();
            let before = TileRing::new(base.clone());
            let mut after_nodes = base.clone();
            after_nodes.push("node-new".to_string());
            let after = TileRing::new(after_nodes);

            // A deterministic spread of live tiles derived from the seed.
            let mut moved = 0usize;
            let mut total = 0usize;
            let mut s = seed | 1;
            for _ in 0..200 {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let tx = (s >> 20) as i64 % 1000 - 500;
                let ty = (s >> 40) as i64 % 1000 - 500;
                let t = Tile::new(tx, ty);
                total += 1;
                if before.owner_of(t) != after.owner_of(t) {
                    moved += 1;
                }
            }
            // With 6→7 nodes, expected reshuffle is ~1/7 ≈ 14%; allow generous headroom for variance.
            prop_assert!(moved * 3 <= total, "too many tiles re-homed: {moved}/{total}");
        }
    }
}
