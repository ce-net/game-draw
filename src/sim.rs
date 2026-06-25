//! Authoritative draw board — the single source of truth for the shared whiteboard.
//!
//! The board is a monotonically-growing, ordered list of committed [`Stroke`]s plus a *clear epoch*
//! that bumps whenever the board is wiped. It runs ONLY on the room host. Clients send stroke
//! commits, undos, and clears; the host validates, clamps, stamps each stroke with an authoritative
//! `seq` and the **authenticated author NodeId**, and appends it. Because authority is structural,
//! a client cannot forge a stroke as someone else, undo another player's work, or place points
//! outside the board.
//!
//! The simulation is deterministic given the same ordered inputs (no wall clock, no IO), which is
//! what the tests exercise. The host derives wire deltas from [`Board::changes_since`] /
//! [`Board::full_view`] so per-tick broadcasts stay O(new strokes) instead of O(board).

use std::collections::VecDeque;

use crate::wire::{LiveSeg, Point, Stroke, BOARD_H, BOARD_W};

/// Hard cap on committed strokes kept on a board. Beyond this the oldest are dropped (a rolling
/// canvas) so memory and full-snapshot size stay bounded under sustained drawing / abuse.
pub const MAX_STROKES: usize = 20_000;

/// Hard cap on points in a single committed stroke (frame-size / abuse guard). Longer polylines are
/// truncated; the visual loss is negligible and a client cannot blow up a snapshot with one stroke.
pub const MAX_STROKE_POINTS: usize = 4_096;

/// Minimum and maximum brush width the host will accept (clamped on commit).
pub const MIN_WIDTH: i32 = 1;
pub const MAX_WIDTH: i32 = 200;

/// How many recent committed-stroke seqs to remember for incremental delta broadcast. A client that
/// has fallen further behind than this is told to do a full resync instead.
const DELTA_WINDOW: usize = 4_096;

/// The result of applying a client action to the board, so the room loop can fold it into the next
/// broadcast delta.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Applied {
    /// Seq of a stroke that was newly committed (if any).
    pub committed: Option<u64>,
    /// Seq of a stroke that was removed by an undo (if any).
    pub undone: Option<u64>,
    /// True when the board was wiped (clear epoch bumped).
    pub cleared: bool,
}

impl Applied {
    fn nothing() -> Self {
        Applied::default()
    }
}

/// The authoritative shared whiteboard.
#[derive(Debug, Clone)]
pub struct Board {
    /// Committed strokes in board order. `seq` is strictly increasing across this list.
    strokes: VecDeque<Stroke>,
    /// Next stroke seq to assign.
    next_seq: u64,
    /// Clear generation; bumped on every wipe.
    clear_epoch: u64,
}

impl Default for Board {
    fn default() -> Self {
        Board::new()
    }
}

impl Board {
    /// A fresh, empty board.
    pub fn new() -> Self {
        Board { strokes: VecDeque::new(), next_seq: 1, clear_epoch: 0 }
    }

    /// Highest committed stroke seq on the board (0 if empty/just cleared).
    pub fn head(&self) -> u64 {
        self.strokes.back().map(|s| s.seq).unwrap_or(0)
    }

    /// Current clear generation.
    pub fn clear_epoch(&self) -> u64 {
        self.clear_epoch
    }

    /// Number of committed strokes currently on the board.
    pub fn stroke_count(&self) -> usize {
        self.strokes.len()
    }

    /// Commit a stroke for the authenticated author `by`. Clamps width and points into the board,
    /// truncates over-long polylines, assigns a monotonic seq, and appends. Returns the assigned seq,
    /// or `None` if the stroke had no usable points.
    pub fn commit(&mut self, by: &str, color: &str, width: i32, pts: &[Point]) -> Option<u64> {
        let clamped: Vec<Point> = pts
            .iter()
            .take(MAX_STROKE_POINTS)
            .map(|p| Point(p.0.clamp(0, BOARD_W), p.1.clamp(0, BOARD_H)))
            .collect();
        if clamped.is_empty() {
            return None;
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.strokes.push_back(Stroke {
            seq,
            by: by.to_string(),
            c: sanitize_color(color),
            w: width.clamp(MIN_WIDTH, MAX_WIDTH),
            pts: clamped,
        });
        // Enforce the rolling cap.
        while self.strokes.len() > MAX_STROKES {
            self.strokes.pop_front();
        }
        Some(seq)
    }

    /// Remove the author's most recently committed stroke. Author-scoped: only a stroke whose `by`
    /// equals `author` can be removed, so one client can never undo another's work. Returns the seq
    /// removed, or `None` if the author has no stroke on the board.
    pub fn undo_last(&mut self, author: &str) -> Option<u64> {
        let idx = self.strokes.iter().rposition(|s| s.by == author)?;
        self.strokes.remove(idx).map(|s| s.seq)
    }

    /// Wipe the whole board and bump the clear epoch. Idempotent in effect but always advances the
    /// epoch so every client observes the wipe exactly once.
    pub fn clear(&mut self) {
        self.strokes.clear();
        self.clear_epoch += 1;
        // The clear itself consumes a seq so post-clear strokes never reuse a pre-clear seq for a
        // *different* stroke in any client still catching up: `next_seq` keeps climbing (it is never
        // reset), and the wipe burns one more slot so the first post-clear seq is strictly past the
        // pre-clear head.
        self.next_seq += 1;
    }

    /// Apply a single client action. `by` is the authenticated author NodeId.
    pub fn apply(&mut self, by: &str, msg: &crate::wire::ClientMsg) -> Applied {
        use crate::wire::ClientMsg::*;
        match msg {
            StrokeCommit { c, w, pts } => {
                Applied { committed: self.commit(by, c, *w, pts), ..Applied::nothing() }
            }
            Undo => Applied { undone: self.undo_last(by), ..Applied::nothing() },
            Clear => {
                self.clear();
                Applied { cleared: true, ..Applied::nothing() }
            }
            // Hello / Seg / Ping never mutate the board.
            Hello | Seg { .. } | Ping => Applied::nothing(),
        }
    }

    /// The full board, in order — used to answer a newcomer's hello with a `full` snapshot.
    pub fn full_view(&self) -> Vec<Stroke> {
        self.strokes.iter().cloned().collect()
    }

    /// The strokes committed strictly after `since_seq`, in order. Used to build a per-tick delta.
    /// If `since_seq` is older than this board can still serve incrementally (it has rolled past the
    /// [`DELTA_WINDOW`]), returns `None` so the caller sends a full snapshot instead.
    pub fn changes_since(&self, since_seq: u64) -> Option<Vec<Stroke>> {
        if since_seq >= self.head() {
            return Some(Vec::new());
        }
        // The oldest seq we can still serve incrementally.
        let oldest = self.strokes.front().map(|s| s.seq).unwrap_or(self.next_seq);
        if since_seq + 1 < oldest && self.strokes.len() >= DELTA_WINDOW {
            return None; // caller should full-resync this client
        }
        Some(self.strokes.iter().filter(|s| s.seq > since_seq).cloned().collect())
    }

    /// Restore a board from a list of strokes + a clear epoch (failover / persistence). The strokes
    /// are taken in the given order; `next_seq` is set just past the highest seq seen.
    pub fn from_parts(strokes: Vec<Stroke>, clear_epoch: u64) -> Self {
        let next_seq = strokes.iter().map(|s| s.seq).max().map(|m| m + 1).unwrap_or(1);
        let mut deque: VecDeque<Stroke> = strokes.into();
        while deque.len() > MAX_STROKES {
            deque.pop_front();
        }
        Board { strokes: deque, next_seq, clear_epoch }
    }
}

/// A bounded buffer of the live, in-progress segments seen during one tick. The host re-broadcasts
/// these so other clients see a stroke being drawn, then clears them — they are never persisted.
#[derive(Debug, Default)]
pub struct SegBuffer {
    segs: Vec<LiveSeg>,
}

/// Cap on live segments re-broadcast per tick (frame-size guard).
pub const MAX_SEGS_PER_TICK: usize = 512;

impl SegBuffer {
    /// New empty buffer.
    pub fn new() -> Self {
        SegBuffer { segs: Vec::new() }
    }

    /// Record a live segment authored by `by`, clamped into the board. Drops it once the per-tick cap
    /// is reached.
    pub fn push(&mut self, by: &str, color: &str, width: i32, a: Point, b: Point) {
        if self.segs.len() >= MAX_SEGS_PER_TICK {
            return;
        }
        self.segs.push(LiveSeg {
            by: by.to_string(),
            c: sanitize_color(color),
            w: width.clamp(MIN_WIDTH, MAX_WIDTH),
            a: Point(a.0.clamp(0, BOARD_W), a.1.clamp(0, BOARD_H)),
            b: Point(b.0.clamp(0, BOARD_W), b.1.clamp(0, BOARD_H)),
        });
    }

    /// Take and clear the buffered segments for broadcast.
    pub fn drain(&mut self) -> Vec<LiveSeg> {
        std::mem::take(&mut self.segs)
    }

    /// Number of buffered segments.
    pub fn len(&self) -> usize {
        self.segs.len()
    }

    /// True when no segments are buffered.
    pub fn is_empty(&self) -> bool {
        self.segs.is_empty()
    }
}

/// Clamp a CSS color string to a sane length, defaulting to the brand cyan when empty. We do not try
/// to validate CSS (the canvas ignores garbage); we only bound the length so a client cannot bloat a
/// stroke with a megabyte "color".
fn sanitize_color(color: &str) -> String {
    let trimmed: String = color.chars().take(32).collect();
    if trimmed.trim().is_empty() { "#37c6ff".into() } else { trimmed }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::ClientMsg;

    fn pts(n: usize) -> Vec<Point> {
        (0..n).map(|i| Point(i as i32 * 5, i as i32 * 3)).collect()
    }

    #[test]
    fn commit_assigns_monotonic_seqs_and_author() {
        let mut b = Board::new();
        let s1 = b.commit("alice", "#fff", 5, &pts(3)).unwrap();
        let s2 = b.commit("bob", "#000", 5, &pts(2)).unwrap();
        assert_eq!(s1, 1);
        assert_eq!(s2, 2);
        assert_eq!(b.head(), 2);
        let view = b.full_view();
        assert_eq!(view[0].by, "alice");
        assert_eq!(view[1].by, "bob");
    }

    #[test]
    fn commit_clamps_points_into_board() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &[Point(-50, 99999), Point(BOARD_W + 100, -10)]);
        let s = &b.full_view()[0];
        assert_eq!(s.pts[0], Point(0, BOARD_H));
        assert_eq!(s.pts[1], Point(BOARD_W, 0));
    }

    #[test]
    fn commit_clamps_width() {
        let mut b = Board::new();
        b.commit("p", "#fff", 9999, &pts(1));
        b.commit("p", "#fff", -5, &pts(1));
        let v = b.full_view();
        assert_eq!(v[0].w, MAX_WIDTH);
        assert_eq!(v[1].w, MIN_WIDTH);
    }

    #[test]
    fn empty_stroke_is_rejected() {
        let mut b = Board::new();
        assert!(b.commit("p", "#fff", 5, &[]).is_none());
        assert_eq!(b.stroke_count(), 0);
    }

    #[test]
    fn over_long_stroke_is_truncated() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &pts(MAX_STROKE_POINTS + 500));
        assert_eq!(b.full_view()[0].pts.len(), MAX_STROKE_POINTS);
    }

    #[test]
    fn undo_is_author_scoped() {
        let mut b = Board::new();
        b.commit("alice", "#fff", 5, &pts(2)); // seq 1
        b.commit("bob", "#000", 5, &pts(2)); // seq 2
        b.commit("alice", "#f00", 5, &pts(2)); // seq 3
        // Alice undoes her most recent (seq 3), leaving bob's seq 2 and alice's seq 1.
        assert_eq!(b.undo_last("alice"), Some(3));
        let v = b.full_view();
        assert_eq!(v.len(), 2);
        assert_eq!(v.iter().map(|s| s.seq).collect::<Vec<_>>(), vec![1, 2]);
        // Bob cannot undo alice's stroke; he can only remove his own (seq 2).
        assert_eq!(b.undo_last("bob"), Some(2));
        // A stranger with no strokes undoes nothing.
        assert_eq!(b.undo_last("carol"), None);
    }

    #[test]
    fn one_client_cannot_undo_anothers_stroke() {
        let mut b = Board::new();
        b.commit("victim", "#fff", 5, &pts(2)); // seq 1, only stroke
        // The attacker has no strokes; their undo is a no-op and the victim's stroke survives.
        assert_eq!(b.apply("attacker", &ClientMsg::Undo), Applied::nothing());
        assert_eq!(b.stroke_count(), 1);
        assert_eq!(b.full_view()[0].by, "victim");
    }

    #[test]
    fn clear_wipes_board_and_bumps_epoch() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &pts(2));
        assert_eq!(b.clear_epoch(), 0);
        b.clear();
        assert_eq!(b.stroke_count(), 0);
        assert_eq!(b.clear_epoch(), 1);
        // Post-clear strokes keep advancing seqs (no collision with pre-clear ones).
        let s = b.commit("p", "#fff", 5, &pts(2)).unwrap();
        assert!(s > 2);
    }

    #[test]
    fn changes_since_returns_only_newer_strokes() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &pts(1)); // 1
        b.commit("p", "#fff", 5, &pts(1)); // 2
        b.commit("p", "#fff", 5, &pts(1)); // 3
        let delta = b.changes_since(1).unwrap();
        assert_eq!(delta.iter().map(|s| s.seq).collect::<Vec<_>>(), vec![2, 3]);
        // Up to date: empty delta.
        assert!(b.changes_since(3).unwrap().is_empty());
        // A client claiming to be ahead also gets an empty delta (never negative).
        assert!(b.changes_since(99).unwrap().is_empty());
    }

    #[test]
    fn rolling_cap_drops_oldest_strokes() {
        let mut b = Board::new();
        for _ in 0..(MAX_STROKES + 10) {
            b.commit("p", "#fff", 1, &pts(1));
        }
        assert_eq!(b.stroke_count(), MAX_STROKES);
        // The oldest seqs were dropped; head keeps climbing.
        assert!(b.head() as usize >= MAX_STROKES);
    }

    #[test]
    fn from_parts_restores_seq_and_epoch() {
        let strokes = vec![
            Stroke { seq: 5, by: "a".into(), c: "#fff".into(), w: 3, pts: pts(2) },
            Stroke { seq: 6, by: "b".into(), c: "#000".into(), w: 3, pts: pts(2) },
        ];
        let mut b = Board::from_parts(strokes, 2);
        assert_eq!(b.head(), 6);
        assert_eq!(b.clear_epoch(), 2);
        // Next commit continues past the restored head.
        assert_eq!(b.commit("c", "#0f0", 3, &pts(1)), Some(7));
    }

    #[test]
    fn apply_dispatches_each_message_kind() {
        let mut b = Board::new();
        let committed = b.apply("p", &ClientMsg::StrokeCommit { c: "#fff".into(), w: 4, pts: pts(3) });
        assert_eq!(committed.committed, Some(1));
        let undone = b.apply("p", &ClientMsg::Undo);
        assert_eq!(undone.undone, Some(1));
        let cleared = b.apply("p", &ClientMsg::Clear);
        assert!(cleared.cleared);
        // Non-mutating kinds do nothing.
        assert_eq!(b.apply("p", &ClientMsg::Hello), Applied::nothing());
        assert_eq!(b.apply("p", &ClientMsg::Ping), Applied::nothing());
    }

    #[test]
    fn deterministic_for_same_ordered_inputs() {
        let actions = [
            ("alice", ClientMsg::StrokeCommit { c: "#fff".into(), w: 5, pts: pts(4) }),
            ("bob", ClientMsg::StrokeCommit { c: "#000".into(), w: 8, pts: pts(2) }),
            ("alice", ClientMsg::Undo),
            ("carol", ClientMsg::StrokeCommit { c: "#0f0".into(), w: 3, pts: pts(6) }),
        ];
        let mut b1 = Board::new();
        let mut b2 = Board::new();
        for (by, m) in &actions {
            b1.apply(by, m);
            b2.apply(by, m);
        }
        assert_eq!(b1.full_view(), b2.full_view());
        assert_eq!(b1.head(), b2.head());
        assert_eq!(b1.clear_epoch(), b2.clear_epoch());
    }

    #[test]
    fn seg_buffer_clamps_and_caps() {
        let mut sb = SegBuffer::new();
        sb.push("p", "", 9999, Point(-10, 99999), Point(5, 5));
        let segs = sb.drain();
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].c, "#37c6ff"); // empty color defaulted
        assert_eq!(segs[0].w, MAX_WIDTH);
        assert_eq!(segs[0].a, Point(0, BOARD_H));
        assert!(sb.is_empty(), "drain clears the buffer");

        for _ in 0..(MAX_SEGS_PER_TICK + 50) {
            sb.push("p", "#fff", 3, Point(1, 1), Point(2, 2));
        }
        assert_eq!(sb.len(), MAX_SEGS_PER_TICK, "segments per tick are capped");
    }

    #[test]
    fn color_is_length_bounded() {
        let mut b = Board::new();
        let huge = "x".repeat(10_000);
        b.commit("p", &huge, 5, &pts(1));
        assert!(b.full_view()[0].c.chars().count() <= 32);
    }
}
