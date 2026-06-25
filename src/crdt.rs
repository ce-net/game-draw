//! The canvas as a **multi-writer CRDT** — a conflict-free, leaderless, offline-capable stroke log.
//!
//! A whiteboard is the textbook case for a CRDT: many people draw at once, strokes only ever *add*
//! to the picture, undo removes *your own* last stroke, and two people drawing in the same place must
//! both keep their work — there is no "correct" global order to fight over. Co-Draw models a tile's
//! board as a [`Merged`](ce_coord::Merged) over [`StrokeLog`]: each writer (a tile host, or a peer
//! that drew offline) appends ops to its own log, and every replica folds the **key-ordered union**
//! of all logs into the identical board. That makes the canvas:
//!
//! * **conflict-free** — concurrent strokes from different writers never collide; each carries a
//!   globally-unique [`StrokeId`] `(lamport, writer)`, so the union keeps them all in a stable order,
//! * **leaderless / offline-capable** — a host partitioned from the mesh keeps accepting strokes into
//!   its local log; when it reconnects, its ops merge in and every replica converges to the same
//!   board (the property the tests prove: any interleaving + duplication folds to one board),
//! * **deterministic** — the fold is a pure function of the op *set*, independent of delivery order or
//!   duplicates, which is what makes content-addressed snapshots ([`crate::replication`]) and failover
//!   correct.
//!
//! This is exactly the state a CRDT gives you that an authoritative-per-tile server can't on its own:
//! the board *survives any tile host vanishing and any network split*. (A live tile still has one host
//! ticking the realtime broadcast — see [`crate::room`] — for low-latency segment relay; the
//! durable board *truth* is this CRDT, which any node can rebuild from the op union or a snapshot.)
//!
//! ## The state machine
//!
//! [`StrokeLog`] is a [`MergeMachine`]. Its op [`StrokeOp`] carries a strict total-order
//! [`StrokeId`] `(lamport, writer)`, so two ops never collide. Commits add a stroke; undos tombstone a
//! specific `(author, lamport)` (so a writer can only erase *its own* stroke); clear is a
//! last-writer-wins epoch bump. Every op is monotone-additive or an idempotent tombstone keyed by a
//! unique id, so the fold is order-independent — the CRDT convergence guarantee.

use std::collections::{BTreeMap, BTreeSet};

use ce_coord::MergeMachine;
use serde::{Deserialize, Serialize};

use crate::wire::{Point, Stroke};

/// Serde adapter that (de)serializes a `BTreeMap` with a non-string (struct) key as an ordered
/// sequence of `(key, value)` pairs. JSON object keys must be strings, so a `BTreeMap<StrokeId, _>`
/// cannot be a JSON object; a sequence both round-trips and stays deterministic (the map iterates in
/// key order), which is required for content-addressed snapshots.
mod map_as_seq {
    use std::collections::BTreeMap;

    use serde::de::{Deserialize, Deserializer};
    use serde::ser::{Serialize, Serializer};

    pub fn serialize<K, V, S>(map: &BTreeMap<K, V>, serializer: S) -> Result<S::Ok, S::Error>
    where
        K: Serialize + Ord,
        V: Serialize,
        S: Serializer,
    {
        serializer.collect_seq(map.iter())
    }

    pub fn deserialize<'de, K, V, D>(deserializer: D) -> Result<BTreeMap<K, V>, D::Error>
    where
        K: Deserialize<'de> + Ord,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        let pairs: Vec<(K, V)> = Vec::deserialize(deserializer)?;
        Ok(pairs.into_iter().collect())
    }
}

/// A strict total-order id for a stroke op: a Lamport clock paired with the writer (author) NodeId.
/// Distinct ops always get distinct ids, so the merge union never drops a real stroke, and ordering
/// is the natural `(lamport, writer)` tuple order — stable on every replica.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Hash, Serialize, Deserialize)]
pub struct StrokeId {
    /// Per-writer monotonic logical clock, bumped on every op that writer proposes.
    pub lamport: u64,
    /// The writer's NodeId hex (the authenticated author).
    pub writer: String,
}

/// One conflict-free contribution to a tile's board.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum StrokeOp {
    /// Commit a stroke. `c`/`w`/`pts` are the stroke; the author is `id.writer`, so a writer can only
    /// ever add strokes attributed to itself.
    Commit {
        /// Stroke color (CSS).
        c: String,
        /// Brush width (logical units).
        w: i32,
        /// Tile-local polyline points (`0..TILE_W` × `0..TILE_H`).
        pts: Vec<Point>,
    },
    /// Tombstone a previously committed stroke. Author-scoped by construction: a writer may only
    /// undo a `target` whose `writer == this op's writer` — enforced in [`StrokeLog::apply`] — so one
    /// client can never erase another's work.
    Undo {
        /// The id of the stroke being removed.
        target: StrokeId,
    },
    /// Wipe the whole tile board. Last-writer-wins by `epoch`: the board shows only strokes whose id
    /// is causally newer than the highest cleared epoch's high-water mark. Clears are idempotent.
    Clear {
        /// The clear generation this op establishes (monotone; max wins).
        epoch: u64,
    },
}

/// The converged board for one tile: the deterministic fold of the key-ordered union of every
/// writer's ops. Identical on every replica once they have seen the same op set.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrokeLog {
    /// Live strokes keyed by their unique id, in id order (the stable render order). A `BTreeMap`
    /// keeps the fold order-independent: inserting ops in any sequence yields the same map.
    ///
    /// Serialized as an ordered sequence of `(id, stroke)` pairs rather than a JSON object, because
    /// the key is a struct (`StrokeId`) and JSON object keys must be strings. The sequence keeps the
    /// content-addressed bytes deterministic (the `BTreeMap` always iterates in id order).
    #[serde(with = "map_as_seq")]
    live: BTreeMap<StrokeId, StoredStroke>,
    /// Tombstoned stroke ids (undone). An undo can arrive before the commit it targets, so we keep
    /// the tombstone set and never resurrect a tombstoned id.
    tombstones: BTreeSet<StrokeId>,
    /// Current clear epoch (max of every `Clear { epoch }` seen). Strokes committed at or before this
    /// epoch's cut are hidden.
    clear_epoch: u64,
    /// The id high-water mark at the moment the highest clear epoch was applied: strokes with an id
    /// `<=` this are considered pre-clear and hidden. `None` means nothing has been cleared.
    clear_cut: Option<StrokeId>,
}

/// A stored stroke (the op payload without the id, which is the map key).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct StoredStroke {
    c: String,
    w: i32,
    pts: Vec<Point>,
}

impl StrokeLog {
    /// Number of live (visible) strokes on the board.
    pub fn len(&self) -> usize {
        self.visible_ids().count()
    }

    /// True when the board has no visible strokes.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current clear generation.
    pub fn clear_epoch(&self) -> u64 {
        self.clear_epoch
    }

    /// The ids of strokes that are currently visible: present in `live`, not tombstoned, and not cut
    /// by a clear.
    fn visible_ids(&self) -> impl Iterator<Item = &StrokeId> {
        self.live.keys().filter(move |id| {
            if self.tombstones.contains(*id) {
                return false;
            }
            match &self.clear_cut {
                Some(cut) => *id > cut, // only strokes after the clear cut survive
                None => true,
            }
        })
    }

    /// The board as an ordered list of wire [`Stroke`]s (id order). `seq` is a 1-based render order
    /// derived from the position in the converged union, and `by` is the author NodeId — both stable
    /// across replicas because the union order is. This is what a host renders / broadcasts.
    pub fn strokes(&self) -> Vec<Stroke> {
        self.visible_ids()
            .enumerate()
            .map(|(i, id)| {
                let s = &self.live[id];
                Stroke {
                    seq: i as u64 + 1,
                    by: id.writer.clone(),
                    c: s.c.clone(),
                    w: s.w,
                    pts: s.pts.clone(),
                }
            })
            .collect()
    }

    /// The id of `writer`'s most recently committed, still-visible stroke (what an `Undo` from that
    /// writer would tombstone). `None` if the writer has no visible stroke.
    pub fn last_visible_of(&self, writer: &str) -> Option<StrokeId> {
        // The most recent visible stroke is the one with the maximum StrokeId `(lamport, writer)`.
        // `max()` works on any iterator (the opaque `visible_ids()` is only `Iterator`, not
        // `DoubleEndedIterator`) and is deterministic because `StrokeId` is a total order, so every
        // replica picks the same element regardless of map iteration nuances.
        self.visible_ids().filter(|id| id.writer == writer).max().cloned()
    }

    /// The highest `lamport` value this log has ever seen for `writer` across commits and tombstones
    /// (so a fresh clock re-derived from the log never re-issues an id `writer` already used). `0` if
    /// the writer has no ops in the log.
    pub fn high_water(&self, writer: &str) -> u64 {
        let live = self.live.keys().filter(|id| id.writer == writer).map(|id| id.lamport).max();
        let tomb = self.tombstones.iter().filter(|id| id.writer == writer).map(|id| id.lamport).max();
        live.into_iter().chain(tomb).max().unwrap_or(0)
    }

    /// Apply a self-keyed op to the log directly (the `MergeMachine::apply` exposed for the host loop,
    /// which folds ops into the local board before / alongside proposing them to peers).
    pub fn apply_keyed(&mut self, op: KeyedStrokeOp) {
        <Self as MergeMachine>::apply(self, op);
    }
}

impl MergeMachine for StrokeLog {
    type Op = KeyedStrokeOp;
    type Key = StrokeId;

    fn key(op: &KeyedStrokeOp) -> StrokeId {
        op.id.clone()
    }

    fn apply(&mut self, op: KeyedStrokeOp) {
        match op.op {
            StrokeOp::Commit { c, w, pts } => {
                // Idempotent: a duplicate commit for the same id is a no-op (the map already holds it).
                self.live.entry(op.id).or_insert(StoredStroke { c, w, pts });
            }
            StrokeOp::Undo { target } => {
                // Author-scoped: a writer may only tombstone a stroke it authored. An undo that targets
                // another writer's stroke is dropped (cannot erase others' work). Out-of-order undos
                // (before the commit) still record the tombstone so the commit never becomes visible.
                if target.writer == op.id.writer {
                    self.tombstones.insert(target);
                }
            }
            StrokeOp::Clear { epoch } => {
                // LWW: only a strictly higher epoch advances the clear; equal/lower is idempotent. The
                // cut is the op's own id (everything committed causally before this clear is hidden).
                if epoch > self.clear_epoch {
                    self.clear_epoch = epoch;
                    self.clear_cut = Some(op.id);
                }
            }
        }
    }
}

/// A self-keyed stroke op: the [`StrokeOp`] plus the strict total-order [`StrokeId`] that orders it in
/// the merge union. This is the type actually proposed to / folded by [`StrokeLog`]; carrying the id
/// in the op (rather than deriving it from the payload) is the pattern `ce-coord`'s [`MergeMachine`]
/// documents, since two strokes with identical payloads must still be distinct ops.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeyedStrokeOp {
    /// The total-order id `(lamport, writer)`.
    pub id: StrokeId,
    /// The contribution.
    pub op: StrokeOp,
}

/// A per-writer Lamport clock for stamping outbound ops with a strictly increasing, globally unique
/// [`StrokeId`]. Each tile host keeps one per writer identity; the writer id makes ids unique across
/// hosts even at the same counter value.
#[derive(Debug, Clone)]
pub struct Clock {
    writer: String,
    lamport: u64,
}

impl Clock {
    /// New clock for `writer` (the author NodeId hex), starting at 0.
    pub fn new(writer: impl Into<String>) -> Self {
        Clock { writer: writer.into(), lamport: 0 }
    }

    /// Stamp `op` with the next id for this writer, producing a [`KeyedStrokeOp`] ready to propose.
    pub fn stamp(&mut self, op: StrokeOp) -> KeyedStrokeOp {
        self.lamport += 1;
        KeyedStrokeOp { id: StrokeId { lamport: self.lamport, writer: self.writer.clone() }, op }
    }

    /// Fold an observed id into the clock so a host that restarts (or re-derives its clock from a
    /// snapshot) never re-issues an id it already used: advance past any `lamport` seen for us.
    pub fn observe(&mut self, id: &StrokeId) {
        if id.writer == self.writer {
            self.lamport = self.lamport.max(id.lamport);
        }
    }

    /// Advance this clock past the highest id `log` already holds for `writer` (this clock's writer
    /// must equal `writer`). This is how a tile host re-derives a per-author clock from the converged
    /// CRDT board without re-issuing an id that author already used — e.g. after a failover restore.
    pub fn observe_from(&mut self, log: &StrokeLog, writer: &str) {
        if writer == self.writer {
            self.lamport = self.lamport.max(log.high_water(writer));
        }
    }

    /// The current lamport value (status / tests).
    pub fn lamport(&self) -> u64 {
        self.lamport
    }

    /// This clock's writer id.
    pub fn writer(&self) -> &str {
        &self.writer
    }
}

/// Fold a set of keyed ops the way [`Merged`](ce_coord::Merged) does — dedup into an id-ordered map,
/// then apply in ascending id order. Exposed so the deterministic core is testable and re-usable by a
/// host to compute a tile's board locally before any peer has delivered ops (and to rebuild from a
/// snapshot's op set).
pub fn fold(ops: &[KeyedStrokeOp]) -> StrokeLog {
    let mut union: BTreeMap<StrokeId, KeyedStrokeOp> = BTreeMap::new();
    for op in ops {
        union.insert(op.id.clone(), op.clone());
    }
    let mut log = StrokeLog::default();
    for op in union.values() {
        log.apply(op.clone());
    }
    log
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pts(n: usize) -> Vec<Point> {
        (0..n).map(|i| Point(i as i32 * 4, i as i32 * 3)).collect()
    }
    fn commit() -> StrokeOp {
        StrokeOp::Commit { c: "#37c6ff".into(), w: 5, pts: pts(3) }
    }

    #[test]
    fn clock_produces_strictly_increasing_unique_ids() {
        let mut a = Clock::new("alice");
        let k1 = a.stamp(commit()).id;
        let k2 = a.stamp(commit()).id;
        assert!(k2 > k1);
        // A different writer at the same counter is still distinct.
        let mut b = Clock::new("bob");
        let kb = b.stamp(commit()).id;
        assert_ne!(k1, kb);
    }

    #[test]
    fn clock_observe_prevents_reuse_after_restart() {
        let mut a = Clock::new("alice");
        let _ = a.stamp(commit());
        let k2 = a.stamp(commit()).id; // lamport 2
        let mut restarted = Clock::new("alice");
        restarted.observe(&k2);
        let k3 = restarted.stamp(commit()).id;
        assert!(k3.lamport > k2.lamport, "restarted clock re-issued a used id");
    }

    #[test]
    fn commits_from_two_writers_both_survive() {
        let mut a = Clock::new("alice");
        let mut b = Clock::new("bob");
        let log = fold(&[a.stamp(commit()), b.stamp(commit())]);
        assert_eq!(log.len(), 2);
        let s = log.strokes();
        // Stable id order; both authors present.
        assert!(s.iter().any(|x| x.by == "alice"));
        assert!(s.iter().any(|x| x.by == "bob"));
        // seq is a 1-based dense render order.
        assert_eq!(s.iter().map(|x| x.seq).collect::<Vec<_>>(), vec![1, 2]);
    }

    #[test]
    fn undo_is_author_scoped() {
        let mut a = Clock::new("alice");
        let mut b = Clock::new("bob");
        let ca = a.stamp(commit());
        let cb = b.stamp(commit());
        // Bob tries to undo Alice's stroke (target = alice's id): must be ignored.
        let bob_attacks = b.stamp(StrokeOp::Undo { target: ca.id.clone() });
        let log = fold(&[ca.clone(), cb.clone(), bob_attacks]);
        assert_eq!(log.len(), 2, "cross-author undo must not remove the victim's stroke");

        // Alice undoes her own stroke: it disappears.
        let alice_undo = a.stamp(StrokeOp::Undo { target: ca.id.clone() });
        let log2 = fold(&[ca, cb, alice_undo]);
        assert_eq!(log2.len(), 1);
        assert_eq!(log2.strokes()[0].by, "bob");
    }

    #[test]
    fn undo_before_commit_still_tombstones() {
        // An undo can be delivered before the commit it targets; the fold must still hide the stroke.
        let mut a = Clock::new("alice");
        let c = a.stamp(commit());
        let u = a.stamp(StrokeOp::Undo { target: c.id.clone() });
        // Apply undo first, then the commit.
        let log = fold(&[u, c]);
        assert_eq!(log.len(), 0, "tombstone must win regardless of delivery order");
    }

    #[test]
    fn clear_hides_prior_strokes_but_keeps_later_ones() {
        let mut a = Clock::new("alice");
        let c1 = a.stamp(commit());
        let clr = a.stamp(StrokeOp::Clear { epoch: 1 });
        let c2 = a.stamp(commit()); // after the clear
        let log = fold(&[c1, clr, c2]);
        assert_eq!(log.clear_epoch(), 1);
        assert_eq!(log.len(), 1, "only the post-clear stroke is visible");
    }

    #[test]
    fn higher_clear_epoch_wins_lww() {
        let mut a = Clock::new("a");
        let mut b = Clock::new("b");
        let c = a.stamp(commit());
        let clr_lo = a.stamp(StrokeOp::Clear { epoch: 1 });
        let clr_hi = b.stamp(StrokeOp::Clear { epoch: 5 });
        let log = fold(&[c, clr_lo, clr_hi]);
        assert_eq!(log.clear_epoch(), 5, "max epoch wins regardless of writer/order");
    }

    #[test]
    fn last_visible_of_finds_writers_newest_stroke() {
        let mut a = Clock::new("alice");
        let c1 = a.stamp(commit());
        let c2 = a.stamp(commit());
        let log = fold(&[c1.clone(), c2.clone()]);
        assert_eq!(log.last_visible_of("alice"), Some(c2.id));
        assert_eq!(log.last_visible_of("nobody"), None);
    }

    #[test]
    fn fold_is_order_independent_and_idempotent() {
        let mut a = Clock::new("alice");
        let mut b = Clock::new("bob");
        let c1 = a.stamp(commit());
        let c2 = b.stamp(commit());
        let u = a.stamp(StrokeOp::Undo { target: c1.id.clone() });
        let c3 = b.stamp(commit());
        let ops = vec![c1, c2, u, c3];
        let reference = fold(&ops);

        let mut rev = ops.clone();
        rev.reverse();
        assert_eq!(fold(&rev), reference, "reversed order diverged");

        let mut dup = ops.clone();
        dup.extend(ops.iter().cloned());
        dup.push(ops[0].clone());
        assert_eq!(fold(&dup), reference, "duplicate delivery changed the fold");
    }

    #[test]
    fn log_serializes_for_content_addressed_snapshots() {
        let mut a = Clock::new("alice");
        let log = fold(&[a.stamp(commit()), a.stamp(commit())]);
        let bytes = serde_json::to_vec(&log).unwrap();
        let back: StrokeLog = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(log, back);
    }

    use proptest::prelude::*;

    // Build a deterministic op stream for N writers from raw tuples.
    fn build_ops(raw: &[(u8, u8, u32)]) -> Vec<KeyedStrokeOp> {
        let mut clocks: std::collections::HashMap<u8, Clock> = std::collections::HashMap::new();
        // Track each writer's committed ids so undos target real strokes.
        let mut committed: std::collections::HashMap<u8, Vec<StrokeId>> = std::collections::HashMap::new();
        let mut out = Vec::new();
        for (w, kind, val) in raw {
            let clock = clocks.entry(*w).or_insert_with(|| Clock::new(format!("w{w}")));
            match kind % 3 {
                0 => {
                    let op = clock.stamp(StrokeOp::Commit {
                        c: "#fff".into(),
                        w: (*val % 50 + 1) as i32,
                        pts: vec![Point((*val % 100) as i32, (*val % 80) as i32)],
                    });
                    committed.entry(*w).or_default().push(op.id.clone());
                    out.push(op);
                }
                1 => {
                    if let Some(target) = committed.get(w).and_then(|v| v.last()).cloned() {
                        out.push(clock.stamp(StrokeOp::Undo { target }));
                    }
                }
                _ => out.push(clock.stamp(StrokeOp::Clear { epoch: (*val % 8) as u64 })),
            }
        }
        out
    }

    proptest! {
        /// N concurrent writers: every interleaving + duplication of the same op set converges to one
        /// identical board. This is the CRDT convergence guarantee for the canvas.
        #[test]
        fn prop_multiwriter_canvas_converges(
            raw in proptest::collection::vec((0u8..5, 0u8..3, 0u32..2000), 1..80),
            seed in any::<u64>(),
        ) {
            let ops = build_ops(&raw);
            let reference = fold(&ops);

            // Shuffle (LCG) and reverse — same op set, different delivery — converge equally.
            let mut shuffled = ops.clone();
            let mut s = seed | 1;
            for i in (1..shuffled.len()).rev() {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let j = (s >> 33) as usize % (i + 1);
                shuffled.swap(i, j);
            }
            let mut reversed = ops.clone();
            reversed.reverse();

            prop_assert_eq!(fold(&shuffled), reference.clone());
            prop_assert_eq!(fold(&reversed), reference.clone());

            // Idempotent under duplication.
            let mut dup = ops.clone();
            dup.extend(ops.iter().cloned());
            prop_assert_eq!(fold(&dup), reference);
        }
    }
}
