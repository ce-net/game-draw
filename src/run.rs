//! Top-level helpers to host one or many draw rooms against a CE node.
//!
//! Horizontal scale is just "more rooms" and/or "more processes". A single process can host several
//! rooms concurrently (each its own authoritative board + topics); operators run additional
//! `game-draw` processes on other mesh machines to spread rooms across hosts. Discovery
//! (`advertise_service` / `find_service`) lets clients locate whichever node is hosting a room, so a
//! room is reachable across the mesh no matter which machine its authoritative host runs on.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use ce_rs::CeClient;
use tracing::{info, warn};

use crate::placement;
use crate::room::{host_room, RoomConfig};
use crate::room_tile::{host_tile, TileConfig};
use crate::tile::{Tile, TileRing};

/// The default seed window of tiles the sharded/place modes range over: tiles `(tx, ty)` with
/// `|tx|, |ty| <= SEED_RADIUS`. The canvas is infinite, so we never enumerate the whole plane — we
/// shard the *live* set, seeded by the region around the home tile that clients land on first. (A
/// production deployment grows this set from observed viewports; the seed keeps the demo bounded.)
pub const SEED_RADIUS: i64 = 2;

/// The seed set of live tiles to shard/place: the `(2*SEED_RADIUS+1)²` block around the home tile.
pub fn seed_tiles() -> Vec<Tile> {
    let mut v = Vec::new();
    for ty in -SEED_RADIUS..=SEED_RADIUS {
        for tx in -SEED_RADIUS..=SEED_RADIUS {
            v.push(Tile::new(tx, ty));
        }
    }
    v
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// Compute the current tile ring from the live capacity atlas. The local node id is always a
/// candidate (so a single-node mesh owns the whole live set). Stale / zero-capacity atlas entries are
/// excluded inside [`TileRing::from_atlas`].
pub async fn current_ring(ce: &CeClient, self_id: &str) -> Result<TileRing> {
    let atlas = ce.atlas().await.unwrap_or_default();
    Ok(TileRing::from_atlas(&atlas, self_id, now_secs(), 60))
}

/// Host a single room until the process is cancelled.
pub async fn host_one(ce: CeClient, room: impl Into<String>, hz: u32) -> Result<()> {
    let mut cfg = RoomConfig::new(room);
    cfg.hz = hz;
    host_room(ce, cfg).await
}

/// Host exactly the tiles of `room` (from the seed set) that this node owns under the current ring.
/// This is the worker half of the sharded, infinite-canvas story: it queries the atlas, asks the ring
/// which seed tiles are ours, and spawns a [`host_tile`] loop for each — many tile simulations running
/// concurrently in one process, and across the mesh across many nodes. Returns when the first tile
/// loop returns.
pub async fn host_owned_tiles(ce: CeClient, room: String, hz: u32) -> Result<()> {
    let self_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "host".into());
    let ring = current_ring(&ce, &self_id).await?;
    let live = seed_tiles();
    let owned = ring.tiles_owned_by(&self_id, &live);
    info!(
        room = %room,
        candidates = ring.len(),
        owned = owned.len(),
        live = live.len(),
        "hosting owned tiles (rendezvous-hashed across the mesh)"
    );
    if owned.is_empty() {
        warn!("no tiles currently owned by this node; idling (a future re-home can pick us)");
        let () = std::future::pending().await;
    }
    let mut handles = Vec::new();
    for tile in owned {
        let ce = ce.clone();
        let mut cfg = TileConfig::new(room.clone(), tile);
        cfg.hz = hz;
        handles.push(tokio::spawn(async move { host_tile(ce, cfg).await }));
    }
    let (res, _idx, _rest) = futures_util::future::select_all(handles).await;
    match res {
        Ok(inner) => inner,
        Err(join_err) => Err(anyhow::anyhow!("tile task panicked: {join_err}")),
    }
}

/// Host one explicit tile of a room (used by a mesh-placed cell launched with `--tile <tx> <ty>`).
pub async fn host_one_tile(ce: CeClient, room: String, tx: i64, ty: i64, hz: u32) -> Result<()> {
    let mut cfg = TileConfig::new(room, Tile::new(tx, ty));
    cfg.hz = hz;
    host_tile(ce, cfg).await
}

/// **Place the world**: for every seed tile, ask the ring who should own it, and for tiles this node
/// does *not* own, deploy an authoritative tile host onto the owning node over the mesh
/// (`mesh_deploy`). The conductor role — one operator process spreads authority for the live region
/// across the fabric. Tiles this node owns are left for [`host_owned_tiles`] to run locally. Returns
/// the `(tile, owner, job_id)` placements made; per-tile deploy failures are logged and skipped.
pub async fn place_world(
    ce: &CeClient,
    room: &str,
    grant: Option<&str>,
) -> Result<Vec<(Tile, String, String)>> {
    let self_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "host".into());
    let ring = current_ring(ce, &self_id).await?;
    if ring.is_empty() {
        anyhow::bail!("no candidate hosts in the atlas; cannot place tiles");
    }
    let mut placed = Vec::new();
    for tile in seed_tiles() {
        let owner = match ring.owner_of(tile) {
            Some(o) => o.to_string(),
            None => continue,
        };
        if owner == self_id {
            continue; // we host our own tiles locally
        }
        match placement::deploy_tile(ce, &owner, room, tile, grant).await {
            Ok(job_id) => {
                info!(tile = %tile.key(), owner = %owner, job_id, "placed tile on owner");
                placed.push((tile, owner, job_id));
            }
            Err(e) => warn!(tile = %tile.key(), owner = %owner, error = %e, "tile placement failed; will retry"),
        }
    }
    info!(room, placed = placed.len(), "world placement pass complete");
    Ok(placed)
}

/// Host several rooms concurrently in one process — the simplest form of vertical scale. Each room
/// gets its own authoritative board and its own topics, so they are fully independent. Returns when
/// the first room loop returns (loops run forever in normal operation), surfacing any error.
pub async fn host_rooms(ce: CeClient, rooms: Vec<String>, hz: u32) -> Result<()> {
    if rooms.is_empty() {
        anyhow::bail!("no rooms to host");
    }
    info!(count = rooms.len(), "starting draw room hosts");
    let mut handles = Vec::new();
    for room in rooms {
        let ce = ce.clone();
        let mut cfg = RoomConfig::new(room);
        cfg.hz = hz;
        handles.push(tokio::spawn(async move { host_room(ce, cfg).await }));
    }
    let (res, _idx, _rest) = futures_util::future::select_all(handles).await;
    match res {
        Ok(inner) => inner,
        Err(join_err) => Err(anyhow::anyhow!("room task panicked: {join_err}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn host_rooms_rejects_empty_room_list() {
        let ce = CeClient::with_token("http://127.0.0.1:1", None);
        let err = host_rooms(ce, vec![], 15).await.unwrap_err();
        assert!(err.to_string().contains("no rooms"));
    }

    #[test]
    fn seed_tiles_is_the_square_block_around_home() {
        let tiles = seed_tiles();
        let side = (2 * SEED_RADIUS + 1) as usize;
        assert_eq!(tiles.len(), side * side);
        assert!(tiles.contains(&Tile::new(0, 0)));
        assert!(tiles.contains(&Tile::new(-SEED_RADIUS, SEED_RADIUS)));
        // No tile outside the seed radius.
        assert!(tiles.iter().all(|t| t.tx.abs() <= SEED_RADIUS && t.ty.abs() <= SEED_RADIUS));
    }

    #[test]
    fn seed_tiles_partition_cleanly_across_a_ring() {
        // Every seed tile is owned by exactly one ring member (no gaps / overlaps).
        let ring = TileRing::new(["a", "b", "c"].map(String::from));
        let seed = seed_tiles();
        let mut covered = 0;
        for n in ring.nodes() {
            covered += ring.tiles_owned_by(n, &seed).len();
        }
        assert_eq!(covered, seed.len());
    }
}
