//! Room host: the authoritative loop that connects the deterministic [`Board`](crate::sim::Board)
//! to the CE mesh via the ce-rs SDK.
//!
//! Responsibilities each tick:
//! * drain authenticated [`ClientMsg`] frames the inbox pump queued since the last tick and apply
//!   them to the board (commit / undo / clear) and the live-segment buffer (seg);
//! * decide whether this tick's broadcast must be a **full** board (a client said hello, or the
//!   board was just cleared) or an incremental **delta** (only strokes committed since last tick);
//! * publish the resulting [`StateMsg`] on the room state topic;
//! * keep the discovery service record warm.
//!
//! The pure bookkeeping ([`PlayerTable`] and [`build_state`]) is split out so it is unit-testable
//! with no node / IO. The async loop is thin glue over `CeClient`.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use ce_rs::CeClient;
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::sim::{Applied, Board, SegBuffer};
use crate::wire::{self, ClientMsg, LiveSeg, StateMsg, StateTag};

/// Default authoritative tick rate (Hz). 15 is plenty for a whiteboard — strokes are bursty, not
/// continuous, and live segments are re-broadcast as they arrive so motion still reads smoothly.
pub const DEFAULT_HZ: u32 = 15;

/// Drop a player from the live tally after this much silence (no inputs/pings), in logical ms.
pub const PLAYER_SILENCE_MS: u64 = 6_000;

/// Re-advertise the room service this often (DHT provider records expire).
const READVERTISE_SECS: u64 = 30;

/// An authenticated client message ready for the tick loop: the verified author plus the payload.
#[derive(Debug, Clone, PartialEq)]
pub struct Incoming {
    /// Authenticated sender NodeId (hex) from the mesh envelope.
    pub from: String,
    /// The decoded client message.
    pub msg: ClientMsg,
}

/// Pure liveness table: which authors are currently "drawing" and who has asked for a full board
/// this tick. Split from the async loop so it can be unit-tested without a node.
#[derive(Debug, Default)]
pub struct PlayerTable {
    /// author -> logical ms last seen.
    seen: BTreeMap<String, u64>,
    /// authors who sent a hello and still need a full board.
    pending_hello: bool,
}

impl PlayerTable {
    /// New empty table.
    pub fn new() -> Self {
        PlayerTable { seen: BTreeMap::new(), pending_hello: false }
    }

    /// Mark an author as live at `now_ms` (any inbound message counts as presence).
    pub fn touch(&mut self, author: &str, now_ms: u64) {
        self.seen.insert(author.to_string(), now_ms);
    }

    /// Note that a client requested the full board on the next snapshot.
    pub fn request_full(&mut self) {
        self.pending_hello = true;
    }

    /// True if a full board is owed this tick (and clears the flag).
    pub fn take_full_request(&mut self) -> bool {
        std::mem::replace(&mut self.pending_hello, false)
    }

    /// Prune silent authors and return the current live player count.
    pub fn live_count(&mut self, now_ms: u64) -> u32 {
        self.seen.retain(|_, t| now_ms.saturating_sub(*t) <= PLAYER_SILENCE_MS);
        self.seen.len() as u32
    }
}

/// The accumulated effects of a tick's worth of applied client messages, used to build the delta.
#[derive(Debug, Default)]
pub struct TickEffects {
    /// Stroke seqs removed by undos this tick.
    pub undone: Vec<u64>,
    /// A clear happened this tick (forces a full broadcast so every client wipes).
    pub cleared: bool,
}

impl TickEffects {
    /// Fold one [`Applied`] result into the running effects.
    pub fn fold(&mut self, applied: &Applied) {
        if let Some(seq) = applied.undone {
            self.undone.push(seq);
        }
        if applied.cleared {
            self.cleared = true;
        }
    }
}

/// Build the [`StateMsg`] to broadcast for this tick. Pure: given the board, the strokes to send,
/// and the tick context, it assembles the wire frame. `full` selects whether `strokes` is the whole
/// board (hydrate/clear) or just the incremental new strokes.
#[allow(clippy::too_many_arguments)]
pub fn build_state(
    board: &Board,
    host: &str,
    tile: (i64, i64),
    seq: u64,
    full: bool,
    strokes: Vec<wire::Stroke>,
    undone: Vec<u64>,
    segs: Vec<LiveSeg>,
    players: u32,
    snapshot_cid: Option<String>,
    now_ms: u64,
) -> StateMsg {
    StateMsg {
        t: StateTag::St,
        host: host.to_string(),
        tx: tile.0,
        ty: tile.1,
        seq,
        full,
        head: board.head(),
        clear_epoch: board.clear_epoch(),
        strokes,
        undone,
        segs,
        players,
        snapshot_cid,
        ts: now_ms,
    }
}

/// Configuration for a hosted room.
#[derive(Debug, Clone)]
pub struct RoomConfig {
    /// Room id (shard key) — determines the topics + service name.
    pub room: String,
    /// Authoritative tick rate.
    pub hz: u32,
}

impl RoomConfig {
    /// New config for `room` at the default tick rate.
    pub fn new(room: impl Into<String>) -> Self {
        RoomConfig { room: room.into(), hz: DEFAULT_HZ }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Host a room: subscribe, advertise, then run the authoritative tick loop until cancelled.
///
/// Real mesh integration over documented ce-rs methods only: `subscribe`, `messages_stream`,
/// `publish`, `advertise_service`. Inbound `ClientMsg`s arrive as authenticated pubsub `AppMessage`s
/// on the room input topic; authoritative `StateMsg` deltas go out via `publish` on the state topic.
pub async fn host_room(ce: CeClient, cfg: RoomConfig) -> Result<()> {
    let in_topic = wire::input_topic(&cfg.room);
    let state_topic = wire::state_topic(&cfg.room);
    let service = wire::service_name(&cfg.room);
    let hz = cfg.hz.max(1);

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "host".into());
    info!(room = %cfg.room, host = %host_id, hz, "hosting draw room");

    ce.subscribe(&in_topic).await?;
    if let Err(e) = ce.advertise_service(&service).await {
        warn!(error = %e, "initial service advertise failed (continuing)");
    }

    // Pump inbound mesh messages into a channel so the tick loop never blocks on the SSE stream.
    // We forward the authenticated sender NodeId (`AppMessage.from`) alongside the decoded message.
    let (tx, mut rx) = mpsc::unbounded_channel::<Incoming>();
    let in_topic_for_pump = in_topic.clone();
    let ce_pump = ce.clone();
    tokio::spawn(async move {
        loop {
            match ce_pump.messages_stream().await {
                Ok(stream) => {
                    futures_util::pin_mut!(stream);
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(m) if m.topic == in_topic_for_pump => {
                                if let Ok(bytes) = m.payload() {
                                    match ClientMsg::decode(&bytes) {
                                        Ok(msg) => {
                                            let _ = tx.send(Incoming { from: m.from, msg });
                                        }
                                        Err(e) => debug!(error = %e, "dropping malformed input"),
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(e) => debug!(error = %e, "input stream item error"),
                        }
                    }
                }
                Err(e) => warn!(error = %e, "input stream open failed; retrying"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    let mut board = Board::new();
    let mut players = PlayerTable::new();
    let mut segs = SegBuffer::new();
    let dt = Duration::from_millis((1000 / hz).max(1) as u64);
    let mut interval = tokio::time::interval(dt);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut seq: u64 = 0;
    // The board head we have already broadcast as a delta — strokes past it are "new this tick".
    let mut broadcast_head: u64 = 0;
    let mut last_advert = now_ms();

    loop {
        interval.tick().await;
        let t_ms = now_ms();
        let mut effects = TickEffects::default();

        // Drain everything queued since the last tick. The author is the authenticated envelope id,
        // never a wire field, so a client cannot act as anyone else.
        while let Ok(Incoming { from, msg }) = rx.try_recv() {
            players.touch(&from, t_ms);
            match &msg {
                ClientMsg::Hello => players.request_full(),
                ClientMsg::Ping => {}
                ClientMsg::Seg { c, w, a, b } => segs.push(&from, c, *w, *a, *b),
                other => {
                    let applied = board.apply(&from, other);
                    effects.fold(&applied);
                }
            }
        }

        let want_full = players.take_full_request() || effects.cleared;
        seq += 1;

        // After a clear the board is empty and broadcast_head must reset so we do not try to send a
        // stale delta range; a full frame re-syncs everyone to the wiped board.
        if effects.cleared {
            broadcast_head = 0;
        }

        let (full, strokes) = if want_full {
            (true, board.full_view())
        } else {
            // Incremental: only the strokes committed since our last broadcast head.
            match board.changes_since(broadcast_head) {
                Some(delta) => (false, delta),
                // The client window rolled past what we can serve incrementally — send full.
                None => (true, board.full_view()),
            }
        };
        broadcast_head = board.head();

        let live = players.live_count(t_ms);
        let state = build_state(
            &board,
            &host_id,
            (0, 0),
            seq,
            full,
            strokes,
            std::mem::take(&mut effects.undone),
            segs.drain(),
            live,
            None,
            t_ms,
        );

        match state.encode() {
            Ok(bytes) => {
                if let Err(e) = ce.publish(&state_topic, &bytes).await {
                    debug!(error = %e, "state publish failed (will retry next tick)");
                }
            }
            Err(e) => warn!(error = %e, "failed to serialize snapshot"),
        }

        // Keep the discovery record warm.
        if t_ms.saturating_sub(last_advert) > READVERTISE_SECS * 1000 {
            last_advert = t_ms;
            if let Err(e) = ce.advertise_service(&service).await {
                debug!(error = %e, "re-advertise failed");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Point;

    fn pts(n: usize) -> Vec<Point> {
        (0..n).map(|i| Point(i as i32 * 4, i as i32 * 4)).collect()
    }

    #[test]
    fn player_table_tracks_liveness_and_culls() {
        let mut p = PlayerTable::new();
        p.touch("a", 1000);
        p.touch("b", 1000);
        assert_eq!(p.live_count(1000), 2);
        // b stays alive, a goes silent past the window.
        p.touch("b", 1000 + PLAYER_SILENCE_MS);
        assert_eq!(p.live_count(1000 + PLAYER_SILENCE_MS + 1), 1);
    }

    #[test]
    fn hello_request_is_one_shot() {
        let mut p = PlayerTable::new();
        assert!(!p.take_full_request());
        p.request_full();
        assert!(p.take_full_request(), "first take sees the request");
        assert!(!p.take_full_request(), "the flag is cleared after taking");
    }

    #[test]
    fn tick_effects_fold_undo_and_clear() {
        let mut e = TickEffects::default();
        e.fold(&Applied { committed: Some(1), undone: None, cleared: false });
        e.fold(&Applied { committed: None, undone: Some(2), cleared: false });
        e.fold(&Applied { committed: None, undone: None, cleared: true });
        assert_eq!(e.undone, vec![2]);
        assert!(e.cleared);
    }

    #[test]
    fn build_state_full_carries_whole_board() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &pts(2));
        b.commit("p", "#fff", 5, &pts(2));
        let st = build_state(&b, "host", (0, 0), 1, true, b.full_view(), vec![], vec![], 1, None, 0);
        assert!(st.full);
        assert_eq!(st.strokes.len(), 2);
        assert_eq!(st.head, 2);
        assert_eq!(st.t, StateTag::St);
    }

    #[test]
    fn build_state_delta_carries_only_new_strokes() {
        let mut b = Board::new();
        b.commit("p", "#fff", 5, &pts(1)); // 1
        b.commit("p", "#fff", 5, &pts(1)); // 2
        b.commit("p", "#fff", 5, &pts(1)); // 3
        // Simulate having already broadcast up to head 1: delta should be strokes 2 and 3.
        let delta = b.changes_since(1).unwrap();
        let st = build_state(&b, "host", (1, -1), 7, false, delta, vec![], vec![], 1, None, 1234);
        assert!(!st.full);
        assert_eq!(st.strokes.iter().map(|s| s.seq).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(st.head, 3);
        assert_eq!(st.tx, 1);
        assert_eq!(st.ty, -1);
        assert_eq!(st.ts, 1234);
    }

    #[test]
    fn snapshot_encode_decode_roundtrips() {
        let mut b = Board::new();
        b.commit("p", "#37c6ff", 7, &pts(3));
        let st = build_state(&b, "host", (0, 0), 3, true, b.full_view(), vec![9], vec![], 4, None, 999);
        let bytes = st.encode().unwrap();
        let back = StateMsg::decode(&bytes).unwrap();
        assert_eq!(st, back);
        assert_eq!(back.undone, vec![9]);
    }
}
