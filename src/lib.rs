//! # game-draw — authoritative, mesh-distributed backend for **CE Co-Draw**
//!
//! Co-Draw is a collaborative whiteboard: every stroke a player draws appears live for everyone and
//! the finished picture is the shared, persistent board. It is a multiplayer game in the netgame
//! sense — the server is the single source of truth, and clients only ever send their input (a
//! committed stroke, a live in-progress segment, an undo, a clear) and render the authoritative
//! board the host broadcasts. This crate is the **backend**: a Rust binary that connects to the
//! local CE node via the [`ce-rs`](ce_rs) SDK and hosts a draw **room** on the mesh.
//!
//! ## How a room is a mesh app
//!
//! Each room is keyed by a `room` string and uses two gossipsub topics derived from it:
//!
//! * clients publish inputs on `ce-game/draw/<room>/in` ([`wire::input_topic`]);
//! * the authoritative host publishes board state on `ce-game/draw/<room>/state`
//!   ([`wire::state_topic`]).
//!
//! The host [`subscribe`](ce_rs::CeClient::subscribe)s to the input topic, owns the canonical
//! [`sim::Board`], and each tick [`publish`](ce_rs::CeClient::publish)es a [`wire::StateMsg`] — a
//! **delta** of the strokes committed since the last tick (a *full* board when a client says hello or
//! after a clear). It [`advertise_service`](ce_rs::CeClient::advertise_service)s the room
//! ([`wire::service_name`]) so a client (or another backend) can
//! [`find_service`](ce_rs::CeClient::find_service) the authoritative host for a room.
//!
//! ## Why server-authoritative (not peer broadcast)
//!
//! The original `web/demos/draw` client cheated: each browser persisted its strokes to a central
//! `/db` and broadcast live segments over a central `/rt` relay that every other browser trusted and
//! drew directly. That is a shared scratchpad over a central server, not an authoritative *game*:
//! there is no single source of truth for stroke order, no anti-grief (anyone could delete anyone's
//! strokes), and it depended on a remote origin. Here the backend owns the canonical
//! [`sim::Board`]: it assigns each stroke a monotonic order, stamps it with the **authenticated
//! author NodeId** (so undo is author-scoped and a client cannot erase another's work), clamps every
//! point into the board, and broadcasts only what changed. Clients render exactly what the host
//! broadcasts.
//!
//! ## Distributed + scalable
//!
//! Everything is room-keyed, so many rooms — and many backend instances across the mesh — run
//! independently: one process can host several rooms ([`run::host_rooms`]) and additional processes
//! can host different rooms on different machines. The board is the one place draw genuinely needs
//! **delta** broadcasts (it only grows), which keeps per-tick mesh traffic O(new strokes) instead of
//! O(board). Players are identified by their CE NodeId (free, cryptographic auth on every mesh
//! message), so there is no separate auth server.
//!
//! ## Layering
//!
//! * [`sim`] — the pure, deterministic, IO-free authoritative board (heavily unit-tested).
//! * [`wire`] — the JSON wire protocol shared with the browser frontend.
//! * [`room`] — the async host loop that wires the mesh to the board, plus the pure
//!   [`room::PlayerTable`] / [`room::build_state`].
//! * [`run`] — top-level helpers to host one or many rooms against a [`ce_rs::CeClient`].

pub mod crdt;
pub mod placement;
pub mod replication;
pub mod room;
pub mod room_tile;
pub mod run;
pub mod sim;
pub mod tile;
pub mod wire;

pub use crdt::{fold, Clock, KeyedStrokeOp, StrokeId, StrokeLog, StrokeOp};
pub use placement::{best_host, deploy_tile, rank_hosts, redundancy_set, score_host, Candidate};
pub use replication::{SnapshotRef, Snapshotter, TileSnapshot};
pub use room::{build_state, host_room, Incoming, PlayerTable, RoomConfig, TickEffects, DEFAULT_HZ};
pub use room_tile::{host_tile, TileConfig, REPLICATION_FACTOR, SNAPSHOT_EVERY_TICKS};
pub use sim::{Applied, Board, SegBuffer};
pub use tile::{Tile, TileRing, Viewport, MAX_INTEREST_TILES, TILE_H, TILE_W};
pub use wire::{ClientMsg, LiveSeg, Point, StateMsg, Stroke};
