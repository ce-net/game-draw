//! Per-tile authoritative host loop — the sharded, infinite-canvas path.
//!
//! Where [`host_room`](crate::room::host_room) owns one finite board, [`host_tile`] owns exactly one
//! tile of the infinite canvas ([`crate::tile::Tile`]). It is what a rendezvous-hashed owner runs, and
//! what a mesh-placed cell runs when launched with `--tile <tx> <ty>`. Each tile is fully independent:
//! its own gossipsub topics ([`wire::tile_input_topic`] / [`wire::tile_state_topic`]), its own
//! discovery service, its own [`StrokeLog`](crate::crdt::StrokeLog) CRDT board, and its own durable
//! snapshot. Many tile loops tick concurrently in one process, and across the mesh across many nodes.
//!
//! ## State is the conflict-free CRDT, not a lone board
//!
//! The tile's board is a [`StrokeLog`] folded from keyed ops. The host:
//!
//! * stamps each client stroke/undo/clear with a Lamport-clock [`StrokeId`](crate::crdt::StrokeId)
//!   and applies it to the log (and, in a live multi-node deployment, proposes it on the tile's
//!   [`Merged`](ce_coord::Merged) so peers converge — see the README's live-mesh notes);
//! * renders the converged log into a wire [`Board`](crate::sim::Board) view each tick to reuse the
//!   battle-tested delta broadcast (`changes_since` / `full_view`);
//! * periodically snapshots the log to a content-addressed blob and replicates the CID to the K
//!   nearest peers ([`crate::replication`]) so the tile survives this host vanishing.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use ce_rs::CeClient;
use futures_util::StreamExt;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::crdt::{Clock, StrokeLog, StrokeOp};
use crate::placement;
use crate::replication::{Snapshotter, TileSnapshot};
use crate::room::{build_state, Incoming, PlayerTable, DEFAULT_HZ};
use crate::sim::{Board, SegBuffer};
use crate::tile::Tile;
use crate::wire::{self, ClientMsg};

/// How often (in ticks) a tile host writes a durable snapshot of its CRDT board and replicates the CID.
pub const SNAPSHOT_EVERY_TICKS: u64 = 60;

/// How many nearest peers a tile snapshot is replicated to (the "pin to N nodes" redundancy factor).
pub const REPLICATION_FACTOR: usize = 2;

/// Re-advertise the tile service this often (DHT provider records expire).
const READVERTISE_SECS: u64 = 30;

/// Configuration for a hosted tile.
#[derive(Debug, Clone)]
pub struct TileConfig {
    /// Room id.
    pub room: String,
    /// The tile this loop owns.
    pub tile: Tile,
    /// Authoritative tick rate.
    pub hz: u32,
    /// Replication factor for durable snapshots.
    pub replicas: usize,
}

impl TileConfig {
    /// New config for `room`/`tile` at the default tick rate and replication factor.
    pub fn new(room: impl Into<String>, tile: Tile) -> Self {
        TileConfig { room: room.into(), tile, hz: DEFAULT_HZ, replicas: REPLICATION_FACTOR }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}
fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// Render the converged CRDT log into the wire [`Board`] used by the delta broadcaster. The log's
/// stable id order becomes the board's seq order, so `changes_since` deltas stay correct across ticks.
fn board_from_log(log: &StrokeLog) -> Board {
    Board::from_parts(log.strokes(), log.clear_epoch())
}

/// Stamp an op under `author`'s identity, re-deriving the author's Lamport clock from the converged
/// log so the id is globally unique and strictly newer than anything that author already has in the
/// board (correct even after a failover restore that rebuilt the log from a snapshot).
fn stamp_for(log: &StrokeLog, author: &str, op: StrokeOp) -> crate::crdt::KeyedStrokeOp {
    let mut c = Clock::new(author);
    c.observe_from(log, author);
    c.stamp(op)
}

/// Host one tile of the infinite canvas until cancelled. Real mesh integration over documented ce-rs
/// methods only: `subscribe`, `messages_stream`, `publish`, `advertise_service`, plus `put_object` +
/// `send_message` for durable replication. Inbound `ClientMsg`s are authenticated pubsub `AppMessage`s
/// on the tile input topic; authoritative `StateMsg` deltas go out on the tile state topic.
pub async fn host_tile(ce: CeClient, cfg: TileConfig) -> Result<()> {
    let tile = cfg.tile;
    let tk = tile.key();
    let in_topic = wire::tile_input_topic(&cfg.room, &tk);
    let state_topic = wire::tile_state_topic(&cfg.room, &tk);
    let service = wire::tile_service_name(&cfg.room, &tk);
    let hz = cfg.hz.max(1);

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "host".into());
    info!(room = %cfg.room, tile = %tk, host = %host_id, hz, "hosting draw tile");

    ce.subscribe(&in_topic).await?;
    if let Err(e) = ce.advertise_service(&service).await {
        warn!(error = %e, "initial tile service advertise failed (continuing)");
    }

    // Inbound pump: forward authenticated (from, ClientMsg) into a channel so the tick never blocks.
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
                                        Err(e) => debug!(error = %e, "dropping malformed tile input"),
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(e) => debug!(error = %e, "tile input stream item error"),
                        }
                    }
                }
                Err(e) => warn!(error = %e, "tile input stream open failed; retrying"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    // The CRDT board for this tile (the durable, conflict-free truth) plus a per-writer clock keyed by
    // this host's identity (so the ops this host stamps carry globally-unique ids).
    let mut log = StrokeLog::default();
    let mut clock = Clock::new(host_id.clone());
    let snapshotter = Snapshotter::new(ce.clone());

    let mut players = PlayerTable::new();
    let mut segs = SegBuffer::new();
    let dt = Duration::from_millis((1000 / hz).max(1) as u64);
    let mut interval = tokio::time::interval(dt);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut seq: u64 = 0;
    let mut broadcast_head: u64 = 0;
    let mut last_advert = now_ms();
    let mut last_snapshot_cid: Option<String> = None;
    let mut dirty = false; // log changed since the last snapshot

    loop {
        interval.tick().await;
        let t_ms = now_ms();
        let mut cleared = false;
        // An undo renumbers the dense render seqs, so any undo this tick forces a full refresh rather
        // than an incremental delta (the CRDT is the truth; the wire board is a derived view).
        let mut undone_this_tick = false;

        // Drain everything queued since the last tick. The author is the authenticated envelope id, so
        // every op is stamped under and attributed to its real author — undo stays author-scoped.
        while let Ok(Incoming { from, msg }) = rx.try_recv() {
            players.touch(&from, t_ms);
            match &msg {
                ClientMsg::Hello => players.request_full(),
                ClientMsg::Ping => {}
                ClientMsg::Seg { c, w, a, b } => segs.push(&from, c, *w, *a, *b),
                ClientMsg::StrokeCommit { c, w, pts } => {
                    let op = stamp_for(&log, &from, StrokeOp::Commit { c: c.clone(), w: *w, pts: pts.clone() });
                    clock.observe(&op.id);
                    log.apply_keyed(op);
                    dirty = true;
                }
                ClientMsg::Undo => {
                    if let Some(target) = log.last_visible_of(&from) {
                        let op = stamp_for(&log, &from, StrokeOp::Undo { target });
                        clock.observe(&op.id);
                        log.apply_keyed(op);
                        undone_this_tick = true;
                        dirty = true;
                    }
                }
                ClientMsg::Clear => {
                    let next_epoch = log.clear_epoch() + 1;
                    let op = clock.stamp(StrokeOp::Clear { epoch: next_epoch });
                    log.apply_keyed(op);
                    cleared = true;
                    dirty = true;
                }
            }
        }

        // Render the converged log into the broadcast board.
        let board = board_from_log(&log);
        let want_full = players.take_full_request() || cleared || undone_this_tick;
        seq += 1;
        if cleared {
            broadcast_head = 0;
        }

        let (full, strokes) = if want_full {
            (true, board.full_view())
        } else {
            match board.changes_since(broadcast_head) {
                Some(delta) => (false, delta),
                None => (true, board.full_view()),
            }
        };
        broadcast_head = board.head();

        // Durable, content-addressed snapshot + replication every N ticks when the board changed.
        if dirty && seq % SNAPSHOT_EVERY_TICKS == 0 {
            dirty = false;
            let snap = TileSnapshot::of(&cfg.room, tile, seq, t_ms, &log);
            let replicas = pick_replicas(&ce, &host_id, cfg.replicas).await;
            match snapshotter.replicate(&snap, &replicas).await {
                Ok((cid, n)) => {
                    debug!(tile = %tk, %cid, replicas = n, "tile board snapshotted + replicated");
                    last_snapshot_cid = Some(cid);
                }
                Err(e) => debug!(error = %e, "tile snapshot/replicate failed (will retry)"),
            }
        }

        let live = players.live_count(t_ms);
        let state = build_state(
            &board,
            &host_id,
            (tile.tx, tile.ty),
            seq,
            full,
            strokes,
            Vec::new(),
            segs.drain(),
            live,
            last_snapshot_cid.clone(),
            t_ms,
        );

        match state.encode() {
            Ok(bytes) => {
                if let Err(e) = ce.publish(&state_topic, &bytes).await {
                    debug!(error = %e, "tile state publish failed (will retry next tick)");
                }
            }
            Err(e) => warn!(error = %e, "failed to serialize tile snapshot"),
        }

        if t_ms.saturating_sub(last_advert) > READVERTISE_SECS * 1000 {
            last_advert = t_ms;
            if let Err(e) = ce.advertise_service(&service).await {
                debug!(error = %e, "tile re-advertise failed");
            }
        }
    }
}

/// The K nearest capable peers to replicate this tile's snapshot to (latency-aware, excluding self).
/// Best-effort: on an atlas/netgraph read failure it returns an empty set (the object is still in the
/// content-addressed store and fetchable by any node, so replication degrades gracefully).
async fn pick_replicas(ce: &CeClient, self_id: &str, k: usize) -> Vec<String> {
    let atlas = ce.atlas().await.unwrap_or_default();
    let netgraph = ce.netgraph().await.unwrap_or_default();
    placement::redundancy_set(&atlas, &netgraph, self_id, now_secs(), k)
        .into_iter()
        .map(|c| c.node_id)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::{fold, StrokeOp};
    use crate::wire::Point;

    fn commit(c: &str) -> StrokeOp {
        StrokeOp::Commit { c: c.into(), w: 5, pts: vec![Point(1, 1), Point(2, 2)] }
    }

    #[test]
    fn board_from_log_renders_converged_strokes_in_id_order() {
        let mut a = Clock::new("alice");
        let mut b = Clock::new("bob");
        let log = fold(&[a.stamp(commit("#fff")), b.stamp(commit("#000"))]);
        let board = board_from_log(&log);
        assert_eq!(board.stroke_count(), 2);
        // Board seqs are dense 1..=n in the CRDT's stable id order.
        let v = board.full_view();
        assert_eq!(v.iter().map(|s| s.seq).collect::<Vec<_>>(), vec![1, 2]);
    }

    #[test]
    fn board_from_log_reflects_clear() {
        let mut a = Clock::new("alice");
        let c1 = a.stamp(commit("#fff"));
        let clr = a.stamp(StrokeOp::Clear { epoch: 1 });
        let log = fold(&[c1, clr]);
        let board = board_from_log(&log);
        assert_eq!(board.stroke_count(), 0);
        assert_eq!(board.clear_epoch(), 1);
    }

    #[test]
    fn tile_config_defaults() {
        let cfg = TileConfig::new("main", Tile::new(2, -3));
        assert_eq!(cfg.tile, Tile::new(2, -3));
        assert_eq!(cfg.hz, DEFAULT_HZ);
        assert_eq!(cfg.replicas, REPLICATION_FACTOR);
    }
}
