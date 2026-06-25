//! Latency-aware tile placement — choose the *best* mesh node to host each tile, and deploy it there.
//!
//! Rendezvous hashing ([`tile`](crate::tile)) spreads tiles *evenly* across whoever is in the atlas,
//! but "even" is not "fast": for a live canvas the tile a player is drawing on should run on the node
//! with the **lowest latency and the most spare capacity**, not just whatever the hash picks. This
//! module is the latency-optimization layer.
//!
//! It scores candidate hosts from two live CE primitives:
//!
//! * the **capacity atlas** ([`ce_rs::CeClient::atlas`]) — free cores, current job load, capability
//!   tags; and
//! * the **latency graph** ([`ce_rs::CeClient::netgraph`]) — the local node's smoothed RTT to peers.
//!
//! [`score_host`] combines them (lower RTT, more free capacity, fewer running jobs → higher score);
//! [`best_host`] returns the winner. [`deploy_tile`] then places an authoritative tile-host **cell**
//! on the chosen node over the mesh with [`ce_rs::CeClient::mesh_deploy`] — the real "run logic on
//! another node" path. The scoring is pure and unit-tested; only [`deploy_tile`] touches the network.

use anyhow::Result;
use ce_rs::{Amount, AtlasEntry, BidSpec, CeClient, NetEdge};
use tracing::{debug, info};

use crate::tile::Tile;

/// A scored placement candidate.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    /// Node id (hex).
    pub node_id: String,
    /// Combined placement score (higher is better).
    pub score: f64,
    /// Smoothed RTT to this node in ms (`f64::INFINITY` if unknown / not directly connected).
    pub rtt_ms: f64,
    /// Free CPU cores estimated from the atlas.
    pub free_cores: u32,
}

/// Weight on latency: a host one RTT-constant slower than another loses this fraction of its score.
/// 40ms is the same knee the netgame host scorer uses (`1000/(40+rtt)`), so server-class low-latency
/// nodes dominate without a far node ever scoring zero.
const RTT_KNEE_MS: f64 = 40.0;

/// Score one atlas host for hosting a tile. Stale or capacity-less hosts score 0 (unplaceable).
pub fn score_host(entry: &AtlasEntry, rtt_ms: f64, now_secs: u64) -> f64 {
    if entry.cpu_cores == 0 || now_secs.saturating_sub(entry.last_seen_secs) > 60 {
        return 0.0;
    }
    let rtt = if rtt_ms.is_finite() && rtt_ms >= 0.0 { rtt_ms } else { 250.0 };
    let latency_factor = 1000.0 / (RTT_KNEE_MS + rtt);
    let free = entry.cpu_cores.saturating_sub(entry.running_jobs.min(entry.cpu_cores)) as f64;
    let capacity_factor = 0.5 + free;
    let cap_bonus = if entry.has_tag("docker") || entry.has_tag("server") { 1.4 } else { 1.0 };
    latency_factor * capacity_factor * cap_bonus
}

/// The fabric median RTT from the netgraph — the honest amount of latency signal the SDK exposes for
/// arbitrary nodes (edges are keyed by PeerId, not joinable to atlas NodeIds), used as a uniform hint
/// for non-local hosts. `INFINITY` when there are no edges.
pub fn fabric_rtt_hint(netgraph: &[NetEdge]) -> f64 {
    let mut rtts: Vec<f64> =
        netgraph.iter().map(|e| e.rtt_ms).filter(|r| r.is_finite() && *r >= 0.0).collect();
    if rtts.is_empty() {
        return f64::INFINITY;
    }
    rtts.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    rtts[rtts.len() / 2]
}

/// Rank every atlas host for placement, best first. `self_id` always scores as zero-RTT (hosting a
/// tile locally has no network hop), so a single-node mesh trivially places everything on itself.
pub fn rank_hosts(
    atlas: &[AtlasEntry],
    netgraph: &[NetEdge],
    self_id: &str,
    now_secs: u64,
) -> Vec<Candidate> {
    let hint = fabric_rtt_hint(netgraph);
    let mut out: Vec<Candidate> = atlas
        .iter()
        .map(|e| {
            let rtt = if e.node_id == self_id { 0.0 } else { hint };
            Candidate {
                node_id: e.node_id.clone(),
                score: score_host(e, rtt, now_secs),
                rtt_ms: rtt,
                free_cores: e.cpu_cores.saturating_sub(e.running_jobs.min(e.cpu_cores)),
            }
        })
        .filter(|c| c.score > 0.0)
        .collect();
    out.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    out
}

/// The single best host to place a tile on, or `None` if nothing is placeable.
pub fn best_host(
    atlas: &[AtlasEntry],
    netgraph: &[NetEdge],
    self_id: &str,
    now_secs: u64,
) -> Option<Candidate> {
    rank_hosts(atlas, netgraph, self_id, now_secs).into_iter().next()
}

/// The K lowest-latency capable peers to replicate a tile snapshot to, excluding `self_id` (the origin
/// host already holds it). Reuses the latency-aware [`rank_hosts`] ordering so replicas are the peers a
/// standby is most likely to reach quickly. This is the redundancy set behind
/// [`crate::replication::Snapshotter::replicate`].
pub fn redundancy_set(
    atlas: &[AtlasEntry],
    netgraph: &[NetEdge],
    self_id: &str,
    now_secs: u64,
    k: usize,
) -> Vec<Candidate> {
    rank_hosts(atlas, netgraph, self_id, now_secs)
        .into_iter()
        .filter(|c| c.node_id != self_id)
        .take(k)
        .collect()
}

/// The container image a deployed tile host runs. The same `game-draw` binary, invoked in
/// single-tile mode (`--tile <tx> <ty>`), is the authoritative cell for a tile — so a placed tile host
/// is just this crate running remotely. Operators override the image via `TILE_IMAGE`.
pub fn tile_image() -> String {
    std::env::var("TILE_IMAGE").unwrap_or_else(|_| "ghcr.io/ce-net/game-draw:latest".into())
}

/// Deploy an authoritative host for `room`/`tile` onto a specific node over the mesh (`mesh_deploy`).
/// This is the real distribution path: the chosen node runs the tile's tick loop as a CE cell,
/// advertises the tile service, and publishes that tile's state topic. Returns the host-assigned job
/// id. `grant` is an optional capability token authorizing the placement.
pub async fn deploy_tile(
    ce: &CeClient,
    node_id: &str,
    room: &str,
    tile: Tile,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: tile_image(),
        cmd: vec![
            "game-draw".into(),
            "--room".into(),
            room.to_string(),
            "--tile".into(),
            tile.tx.to_string(),
            tile.ty.to_string(),
        ],
        cpu_cores: 1,
        mem_mb: 256,
        duration_secs: 3600,
        // A nominal bid funds the cell's runtime on the host (the marketplace angle); the host settles
        // against it. Operators size this to their pricing.
        bid: Amount::from_credits(1),
    };
    info!(node_id, room, tile = %tile.key(), "deploying authoritative tile host over the mesh");
    let job_id = ce.mesh_deploy(node_id, &spec, grant).await?;
    debug!(job_id, "tile host deployed");
    Ok(job_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, cores: u32, jobs: u32, seen: u64, tags: &[&str]) -> AtlasEntry {
        let tags_json = serde_json::to_string(tags).unwrap();
        serde_json::from_str(&format!(
            r#"{{"node_id":"{id}","cpu_cores":{cores},"mem_mb":4000,"running_jobs":{jobs},"last_seen_secs":{seen},"tags":{tags_json}}}"#
        ))
        .unwrap()
    }
    fn edge(peer: &str, rtt: f64) -> NetEdge {
        serde_json::from_str(&format!(
            r#"{{"peer":"{peer}","rtt_ms":{rtt},"samples":10,"last_seen_secs":1000}}"#
        ))
        .unwrap()
    }

    #[test]
    fn stale_or_zero_capacity_hosts_score_zero() {
        assert_eq!(score_host(&entry("a", 0, 0, 1000, &[]), 5.0, 1000), 0.0);
        assert_eq!(score_host(&entry("a", 4, 0, 10, &[]), 5.0, 1000), 0.0);
    }

    #[test]
    fn lower_rtt_scores_higher_all_else_equal() {
        let e = entry("a", 4, 0, 1000, &["docker"]);
        assert!(score_host(&e, 5.0, 1000) > score_host(&e, 200.0, 1000));
    }

    #[test]
    fn more_free_capacity_scores_higher() {
        let idle = score_host(&entry("a", 8, 0, 1000, &[]), 20.0, 1000);
        let busy = score_host(&entry("a", 8, 7, 1000, &[]), 20.0, 1000);
        assert!(idle > busy);
    }

    #[test]
    fn fabric_rtt_hint_is_the_median() {
        let g = vec![edge("p1", 10.0), edge("p2", 50.0), edge("p3", 30.0)];
        assert_eq!(fabric_rtt_hint(&g), 30.0);
        assert!(fabric_rtt_hint(&[]).is_infinite());
    }

    #[test]
    fn rank_prefers_self_for_local_hosting() {
        let atlas =
            vec![entry("me", 4, 0, 1000, &["docker"]), entry("remote", 4, 0, 1000, &["docker"])];
        let ranked = rank_hosts(&atlas, &[edge("p", 80.0)], "me", 1000);
        assert_eq!(ranked.first().unwrap().node_id, "me");
        assert_eq!(ranked.first().unwrap().rtt_ms, 0.0);
    }

    #[test]
    fn best_host_picks_the_strongest_capable_node() {
        let atlas = vec![
            entry("weak", 1, 0, 1000, &[]),
            entry("strong", 16, 0, 1000, &["server", "docker"]),
            entry("dead", 0, 0, 1000, &[]),
        ];
        let best = best_host(&atlas, &[edge("p", 20.0)], "someone-else", 1000).unwrap();
        assert_eq!(best.node_id, "strong");
    }

    #[test]
    fn redundancy_set_is_nearest_peers_excluding_self() {
        let atlas = vec![
            entry("self", 8, 0, 1000, &["docker"]),
            entry("near", 8, 0, 1000, &["docker"]),
            entry("far", 8, 0, 1000, &["docker"]),
        ];
        // Self is zero-RTT but excluded; the other two share the fabric hint, so the tie-break is by id.
        let set = redundancy_set(&atlas, &[edge("p", 30.0)], "self", 1000, 2);
        assert_eq!(set.len(), 2);
        assert!(set.iter().all(|c| c.node_id != "self"));
    }

    #[test]
    fn ranking_is_deterministic_on_score_ties() {
        let atlas =
            vec![entry("bbb", 4, 0, 1000, &["docker"]), entry("aaa", 4, 0, 1000, &["docker"])];
        let r1 = rank_hosts(&atlas, &[edge("p", 20.0)], "self", 1000);
        let r2 = rank_hosts(&atlas, &[edge("p", 20.0)], "self", 1000);
        assert_eq!(r1, r2);
        assert_eq!(r1[0].node_id, "aaa", "tie breaks to the smaller id");
    }
}
