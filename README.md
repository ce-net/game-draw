# game-draw — CE Co-Draw: an infinite shared canvas on the mesh

Co-Draw is a flagship demonstration that **CE is a global supercomputer**, not one shallow server. It
is a collaborative *infinite* drawing canvas whose authority, state, and durability are spread across
the mesh:

- the canvas is unbounded and cut into fixed **tiles**; each tile is independently **sharded** across
  mesh nodes by rendezvous hashing, so authority for the canvas is distributed and many tile
  simulations tick **concurrently** across the fabric;
- each tile's board is a **conflict-free CRDT** stroke log (`ce-coord` multi-writer `Merged`), so
  concurrent and offline strokes converge with no central server;
- every tile snapshots its board to **content-addressed blobs** and **replicates** the CID to the K
  nearest peers, so a tile survives its host vanishing (every node is a CDN edge for the snapshot);
- placement is **latency-aware** (atlas + latency graph), clients only subscribe to the tiles in
  their **viewport** (interest management), and realtime flows over **SSE**, not polling.

Players are CE **NodeIds** — the authenticated mesh sender of every message — so authorship and undo
are unforgeable with no auth server.

The backend is a Rust binary (`game-draw`) plus a tested library (`game_draw`). It talks only to the
**local** CE node via [`ce-rs`](../ce-rs) (which does the libp2p mesh) and the
[`ce-coord`](../ce-coord) CRDT layer over it. The frontend (`web/demos/draw`) drives it **only** over
the same-origin node bridge (`window.__ceNode`, else `/ce`) using `/mesh/subscribe`, `/mesh/publish`,
and the `/mesh/messages/stream` SSE — never a remote origin, never `/db` or `/rt`.

---

## What each CE capability maps to

| Capability | Where it is wired | What a live multi-node mesh shows |
|---|---|---|
| **Distribution** (run logic on other nodes) | `placement::deploy_tile` → `ce.mesh_deploy(owner, spec, grant)` places an authoritative tile-host **cell** on the rendezvous owner; `run::place_world` does it for the whole live region. `advertise_service` / `find_service` register & discover tile hosts. | Tiles' authoritative loops run on *different* machines; `--place` on a conductor node spreads them across the fabric; clients find a tile's host via discovery. |
| **Sharding** (infinite canvas) | `tile::TileRing` — rendezvous hashing (HRW) over the live atlas assigns every tile `(tx,ty)` to one owning node; `tiles_owned_by` selects this node's tiles; `Tile::at`/`Viewport::interest` map the unbounded plane to a finite live tile set. | Each node owns ~`1/N` of the live tiles; adding/removing a node re-homes only its share (minimal disruption, property-tested). |
| **Concurrency** | `run::host_owned_tiles` spawns a `room_tile::host_tile` loop per owned tile (tokio tasks); many tiles tick in one process and across many nodes. | Dozens of tile simulations run in parallel; pan into a new region and a different node is authoritative. |
| **State** (distributed, conflict-free, offline) | `crdt::StrokeLog` is a `ce_coord::MergeMachine`: every writer (tile host / offline peer) appends Lamport-keyed ops to its own log; the key-ordered union folds to the identical board. Commits add, undos tombstone author-scoped, clears are LWW epochs. | A host partitioned from the mesh keeps accepting strokes; on reconnect its ops merge and every replica converges to the same picture. |
| **Replication** | `replication::Snapshotter` → `ce.put_object()` stores the CRDT board as a content-addressed object (returns a CID); `replicate()` pushes the CID (`SnapshotRef`) to the K nearest capable peers via `send_message` (the *pin-to-N-nodes* path); `restore()` fetches+verifies any CID via `ce.get_object()`. | Kill a tile host; its rendezvous successor restores the latest snapshot from a blob (trustlessly, content-addressed) and play continues with ≤ one snapshot interval of loss. |
| **Latency** | `placement::score_host` combines `ce.atlas()` (free cores / load / tags) and `ce.netgraph()` (smoothed RTT) into a placement score; `best_host` / `redundancy_set` rank by it; clients subscribe only to in-viewport tiles (interest management); realtime is `/mesh/messages/stream` SSE. | Tiles place on the lowest-latency capable node; clients receive only nearby strokes; no polling. |
| **Economy** (marketplace) | `placement::deploy_tile` funds each placed tile cell with a `bid: Amount::from_credits(1)` in the `mesh_deploy` spec; the host settles the cell's runtime against it. | A placed tile host is paid for the compute it runs (the CE compute-marketplace angle). |
| **Auth** | Every mesh message carries the authenticated sender NodeId (`AppMessage.from`); the wire payload never carries an author. Strokes are stamped under and attributed to that id, so undo is author-scoped and impersonation is impossible. `--grant` carries a `ce-cap` capability authorizing remote placement. | No auth server: a client can only ever add/undo *its own* strokes; placement requires a valid capability. |

---

## Architecture

```
infinite canvas  =  lattice of tiles  ( Tile { tx, ty } over (−∞,+∞)² )
       │
       ├── tile::TileRing.owner_of(tile)        rendezvous-hash → owning node   (distribution/sharding)
       │
   per owned tile: room_tile::host_tile
       ├── subscribe  ce-game/draw/<room>/<tile>/in     (authenticated client inputs)
       ├── crdt::StrokeLog  (ce-coord MergeMachine)     conflict-free board       (state)
       ├── publish    ce-game/draw/<room>/<tile>/state  (delta StateMsg per tick) (latency/realtime)
       ├── put_object(board) → CID  +  send_message(K nearest peers, SnapshotRef) (replication)
       └── advertise_service(game-draw/<room>/<tile>)                             (discovery)
```

Layering (each module's deterministic core is unit/property tested with no node/IO):

- `wire` — the JSON wire protocol shared with the browser (tile-keyed topics, `StateMsg` deltas).
- `tile` — infinite tile lattice, viewport interest, rendezvous-hash `TileRing` (sharding).
- `crdt` — the multi-writer `StrokeLog` CRDT (`MergeMachine` + Lamport `Clock`), conflict-free merge.
- `sim` — the legacy finite `Board` view used to derive per-tick deltas from the converged log.
- `placement` — atlas + latency-graph host scoring and `mesh_deploy` of tile cells.
- `replication` — content-addressed `TileSnapshot` (put/get) + redundancy fan-out.
- `room` — the whole-room (single-board) host loop (simple / single-node mode).
- `room_tile` — the per-tile authoritative loop (the sharded, infinite-canvas path).
- `run` / `main` — orchestration (`--shard`, `--tile tx ty`, `--place`) and CLI.

---

## Running

Requires a local CE node (`ce start`). Then:

```bash
# Whole-room (simplest; one finite board — good for a single-node demo):
game-draw --room main

# Sharded infinite canvas: host the tiles THIS node owns under rendezvous hashing over the atlas:
game-draw --room main --shard

# Host exactly one tile (this is what a mesh-placed cell is launched as):
game-draw --room main --tile 1 -2

# Conductor: place every seed tile on its rendezvous owner across the mesh, then host our own locally:
game-draw --room main --place              # CE_GRANT=<cap> authorizes remote placement
```

The frontend at `web/demos/draw` connects through the same-origin node bridge and renders the
authoritative state. Pan (the **Pan** button, Space, or right-drag) across the infinite canvas; the
client subscribes to exactly the tiles in view, and the HUD shows the mesh status, the tile hosts in
view, the live snapshot CID, and RTT to the authoritative host.

---

## What is real vs. what needs a live multi-node mesh

**Real, tested, no mesh required (`cargo test`):**

- the rendezvous tile sharding and viewport interest (`tile`): deterministic owner, clean partition,
  bounded interest, minimal-disruption property test;
- the conflict-free CRDT merge (`crdt`): author-scoped undo, out-of-order tombstones, LWW clears, and
  a property test that any interleaving + duplication of an op set converges to one board;
- snapshot (de)serialization + ordering (`replication`), board-view rendering from the log
  (`room_tile`), latency-aware host scoring / ranking / redundancy set (`placement`), the wire
  protocol and finite-board delta logic (`wire`, `sim`, `room`).

**Needs a running multi-node mesh to observe end-to-end** (the real code paths are wired over
documented `ce-rs` / `ce-coord` calls; they exercise the local node, and the *cross-node* behaviour
shows only with peers):

- tiles actually placed on **other** nodes via `mesh_deploy` and discovered via `find_service`;
- snapshot CIDs fetched by a **standby** node from the content-addressed store on failover;
- the CRDT converging across **separate** hosts' logs (single-process convergence is tested; the
  cross-host `Merged` sync rides `ce-coord` gossip);
- atlas/latency-graph-driven placement choosing a genuinely lower-latency remote host.

Nothing here fakes a capability: every capability above is wired to a real `ce-rs`/`ce-coord` call.

---

## Tested on Hetzner (never locally — the dev laptop disk is tiny)

```bash
cd ~/ce-net && tools/remote-test.sh game-draw --clippy
```
