//! Snapshot replication — durable, content-addressed, multi-node failover for a tile's board.
//!
//! A tile host owns the live broadcast for its tile, but a host can vanish (a laptop closes, a node is
//! reaped). For the picture to survive that, the tile's converged board has to live somewhere every
//! other node can fetch it, verified, with no trusted server. CE's content-addressed blob layer is
//! exactly that store: [`ce_rs::CeClient::put_object`] chunks + stores bytes and returns a **CID**
//! (the content hash); [`ce_rs::CeClient::get_object`] fetches any CID back and verifies every chunk
//! against its hash — so *every node is a CDN edge* for the snapshot, and a forged snapshot is
//! impossible (the CID wouldn't match).
//!
//! The board snapshotted here is the [`StrokeLog`](crate::crdt::StrokeLog) CRDT itself, so a restore
//! reconstructs the exact converged board — and, because the CRDT fold is deterministic, identical
//! bytes (hence the same CID) for an unchanged tile (free dedup).
//!
//! The flow:
//!
//! 1. The tile host periodically [`snapshot`](Snapshotter::snapshot)s its [`StrokeLog`] to a CID.
//! 2. It [`replicate`](Snapshotter::replicate)s the CID to the **K nearest capable peers** (a
//!    [`SnapshotRef`] over directed `send_message`), so several nodes hold a warm pointer — the
//!    redundancy / "pin to N nodes" path. It also publishes the ref on the tile's state topic so
//!    clients and standbys learn where the durable copy is without re-broadcasting the board.
//! 3. If the host disappears and rendezvous hashing re-homes the tile, the new owner
//!    [`restore`](Snapshotter::restore)s from the last advertised CID and continues — worst-case state
//!    loss is one snapshot interval, and a partitioned writer's offline strokes still merge in (the
//!    CRDT guarantee) once it reconnects.
//!
//! The snapshot *bytes* are a deterministic serialization, unit-tested here; the put/get round-trip
//! and the peer fan-out are exercised against a live node (they need the blob store + the mesh),
//! documented in the README.

use anyhow::{Context, Result};
use ce_rs::CeClient;
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::crdt::StrokeLog;
use crate::tile::Tile;

/// Current snapshot format version (forward-compat guard).
pub const SNAPSHOT_V: u32 = 1;

/// The gossipsub / directed-message topic on which tile snapshot refs are announced to replicas.
pub const SNAPSHOT_TOPIC: &str = "ce-game/draw/snapshot";

/// A durable tile snapshot: the converged CRDT board plus the metadata a restorer needs to validate it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TileSnapshot {
    /// Snapshot format version.
    pub v: u32,
    /// Room id this snapshot belongs to.
    pub room: String,
    /// Tile column.
    pub tx: i64,
    /// Tile row.
    pub ty: i64,
    /// Authoritative tick at snapshot time (freshness ordering).
    pub tick: u64,
    /// Host wall-clock millis when written.
    pub ts: u64,
    /// The converged conflict-free stroke log — the whole board for this tile.
    pub board: StrokeLog,
}

impl TileSnapshot {
    /// Build a snapshot of `board` for `room`/`tile`.
    pub fn of(room: &str, tile: Tile, tick: u64, ts: u64, board: &StrokeLog) -> Self {
        TileSnapshot { v: SNAPSHOT_V, room: room.to_string(), tx: tile.tx, ty: tile.ty, tick, ts, board: board.clone() }
    }

    /// The tile this snapshot is for.
    pub fn tile(&self) -> Tile {
        Tile::new(self.tx, self.ty)
    }

    /// Deterministic serialization for content addressing — the same board always yields the same
    /// bytes (and the same CID), so an unchanged tile re-snapshots to the same blob (free dedup).
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Parse snapshot bytes, rejecting an unknown format version.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let snap: TileSnapshot = serde_json::from_slice(bytes).context("decode tile snapshot")?;
        if snap.v != SNAPSHOT_V {
            anyhow::bail!("unsupported snapshot version {}", snap.v);
        }
        Ok(snap)
    }
}

/// A small pointer announced to replicas so they know where the durable copy of a tile lives, without
/// re-broadcasting the (potentially large) board. The newest by `tick` wins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    /// Room id.
    pub room: String,
    /// Tile column.
    pub tx: i64,
    /// Tile row.
    pub ty: i64,
    /// Authoritative tick at snapshot time (freshness selector).
    pub tick: u64,
    /// Content id of the snapshot bytes in the object store.
    pub cid: String,
}

impl SnapshotRef {
    /// Encode for a directed mesh message.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Decode a ref from a mesh message payload.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// True if this ref is strictly fresher (higher tick) than `other` for the same tile.
    pub fn is_newer_than(&self, other: &SnapshotRef) -> bool {
        self.tx == other.tx && self.ty == other.ty && self.tick > other.tick
    }
}

/// Persists, replicates, and restores tile snapshots through the CE content-addressed object store.
/// Thin glue over a [`CeClient`]; all deterministic logic lives in [`TileSnapshot`].
#[derive(Clone)]
pub struct Snapshotter {
    ce: CeClient,
}

impl Snapshotter {
    /// New snapshotter over a node client.
    pub fn new(ce: CeClient) -> Self {
        Snapshotter { ce }
    }

    /// Store a snapshot and return its CID. The CID is what gets advertised so any node can fetch and
    /// verify the snapshot (content addressing makes that trustless).
    pub async fn snapshot(&self, snap: &TileSnapshot) -> Result<String> {
        let bytes = snap.to_bytes()?;
        let cid = self.ce.put_object(&bytes).await.context("put snapshot object")?;
        debug!(room = %snap.room, tile = %snap.tile().key(), tick = snap.tick, %cid, "tile snapshot stored");
        Ok(cid)
    }

    /// Replicate a snapshot CID to `replicas` for redundancy — the "pin to N nodes" path. Stores the
    /// object once (content-addressed, so any node can already fetch it), then directs a
    /// [`SnapshotRef`] to each replica via `send_message` so those nodes hold a warm pointer and can
    /// take over fast on failover. Returns the CID and how many replicas were notified. Push failures
    /// to individual peers are tolerated — the object is in the store regardless.
    pub async fn replicate(&self, snap: &TileSnapshot, replicas: &[String]) -> Result<(String, usize)> {
        let cid = self.snapshot(snap).await?;
        let ann = SnapshotRef { room: snap.room.clone(), tx: snap.tx, ty: snap.ty, tick: snap.tick, cid: cid.clone() };
        let payload = ann.to_bytes()?;
        let mut pushed = 0usize;
        for peer in replicas {
            match self.ce.send_message(peer, SNAPSHOT_TOPIC, &payload).await {
                Ok(()) => pushed += 1,
                Err(e) => debug!(error = %e, %peer, "snapshot push to replica failed"),
            }
        }
        info!(room = %snap.room, tile = %snap.tile().key(), %cid, replicas = pushed, "tile snapshot replicated");
        Ok((cid, pushed))
    }

    /// Fetch and verify a snapshot by CID, returning the restored snapshot (with its CRDT board).
    /// Content addressing makes this trustless: `get_object` verifies every chunk against its hash, so
    /// a tampered snapshot fails to reassemble.
    pub async fn restore(&self, cid: &str) -> Result<TileSnapshot> {
        let bytes = self.ce.get_object(cid).await.context("get snapshot object")?;
        let snap = TileSnapshot::from_bytes(&bytes)?;
        info!(room = %snap.room, tile = %snap.tile().key(), tick = snap.tick, %cid, "tile snapshot restored");
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::{fold, Clock, StrokeOp};
    use crate::wire::Point;

    fn board() -> StrokeLog {
        let mut a = Clock::new("alice");
        let mut b = Clock::new("bob");
        fold(&[
            a.stamp(StrokeOp::Commit { c: "#37c6ff".into(), w: 5, pts: vec![Point(1, 1), Point(2, 2)] }),
            b.stamp(StrokeOp::Commit { c: "#fff".into(), w: 3, pts: vec![Point(3, 3)] }),
        ])
    }

    #[test]
    fn snapshot_bytes_roundtrip_preserves_the_board() {
        let snap = TileSnapshot::of("main", Tile::new(2, -1), 42, 1700, &board());
        let bytes = snap.to_bytes().unwrap();
        let back = TileSnapshot::from_bytes(&bytes).unwrap();
        assert_eq!(snap, back);
        assert_eq!(back.board.len(), 2, "restored board keeps both strokes");
        assert_eq!(back.tile(), Tile::new(2, -1));
    }

    #[test]
    fn snapshot_is_deterministic_for_dedup() {
        // Identical board + metadata → identical bytes → identical CID.
        let a = TileSnapshot::of("r", Tile::new(0, 0), 7, 1000, &board()).to_bytes().unwrap();
        let b = TileSnapshot::of("r", Tile::new(0, 0), 7, 1000, &board()).to_bytes().unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn unknown_version_is_rejected() {
        let mut snap = TileSnapshot::of("r", Tile::new(0, 0), 1, 1, &board());
        snap.v = 999;
        let bytes = serde_json::to_vec(&snap).unwrap();
        assert!(TileSnapshot::from_bytes(&bytes).is_err());
    }

    #[test]
    fn snapshot_ref_orders_by_tick_per_tile() {
        let old = SnapshotRef { room: "g".into(), tx: 1, ty: 2, tick: 100, cid: "a".into() };
        let new = SnapshotRef { room: "g".into(), tx: 1, ty: 2, tick: 140, cid: "b".into() };
        assert!(new.is_newer_than(&old));
        assert!(!old.is_newer_than(&new));
        // A ref for a different tile is never "newer" (different tile entirely).
        let other = SnapshotRef { room: "g".into(), tx: 9, ty: 9, tick: 999, cid: "c".into() };
        assert!(!other.is_newer_than(&old));
    }

    #[test]
    fn snapshot_ref_roundtrips() {
        let r = SnapshotRef { room: "main".into(), tx: -3, ty: 4, tick: 12, cid: "cid123".into() };
        assert_eq!(SnapshotRef::from_bytes(&r.to_bytes().unwrap()).unwrap(), r);
    }
}
