//! Wire protocol between the Co-Draw frontend and the authoritative backend.
//!
//! Two pubsub topics per room (see [`input_topic`] / [`state_topic`]):
//!
//! * clients publish [`ClientMsg`] on `ce-game/draw/<room>/in` (commit a stroke, draw a live
//!   segment, undo, clear, or say hello to request a full board);
//! * the authoritative host publishes [`StateMsg`] on `ce-game/draw/<room>/state` every tick.
//!
//! Messages are JSON so the browser publishes/decodes them directly through the same-origin node
//! bridge with no codec. The node delivers every pubsub message with the **authenticated sender
//! NodeId** (`AppMessage.from`), so a stroke's author is free and unspoofable — the wire payload
//! never carries a player id. A client can therefore only undo or be attributed *its own* strokes;
//! it cannot forge, move, or delete another player's work. Every type is `#[serde(tag = "t")]`-tagged
//! so the frontend selects the variant from the `t` field.
//!
//! ## Why deltas (the one place draw genuinely needs them)
//!
//! Unlike a cursor or an orb, the draw board is *cumulative*: it only grows. Broadcasting the whole
//! board every tick would be O(strokes) per tick and quickly saturate the mesh. So the per-tick
//! [`StateMsg`] is a **delta**: the strokes committed since the client's last-seen `seq`, the live
//! in-progress segments for this tick, and the current `clear_epoch`. A joining client sends
//! [`ClientMsg::Hello`]; the host answers with a `StateMsg` whose `full` board is populated so the
//! newcomer hydrates in one frame, then follows deltas from there.

use serde::{Deserialize, Serialize};

/// Topic prefix shared by every draw room. Combined with the room id to form the two per-room
/// gossipsub topics (`<PREFIX>/<room>/in` and `<PREFIX>/<room>/state`).
pub const TOPIC_PREFIX: &str = "ce-game/draw";

/// The DHT service name a room host advertises so clients (or other backends) can discover an
/// authoritative host for a given room (`advertise_service` / `find_service`).
pub const SERVICE_PREFIX: &str = "game-draw";

/// Logical board resolution. Clients send and receive coordinates in this fixed space and scale to
/// their own viewport, so every screen agrees on where a stroke is. Must match the frontend's `W`/`H`.
pub const BOARD_W: i32 = 1200;
pub const BOARD_H: i32 = 900;

/// The whole-room input topic: clients publish [`ClientMsg`] here in single-node / non-sharded mode.
pub fn input_topic(room: &str) -> String {
    format!("{TOPIC_PREFIX}/{room}/in")
}

/// The whole-room state topic: the authoritative host publishes [`StateMsg`] here in single-node mode.
pub fn state_topic(room: &str) -> String {
    format!("{TOPIC_PREFIX}/{room}/state")
}

/// The discovery service name for a room. A host advertises it; clients find it.
pub fn service_name(room: &str) -> String {
    format!("{SERVICE_PREFIX}/{room}")
}

/// The per-tile input topic: clients publish [`ClientMsg`] for strokes in tile `tile_key` here. In the
/// sharded (infinite-canvas) mode each tile is an independent unit of authority with its own topics,
/// so a client only publishes to — and a tile host only owns — the tiles in view. `tile_key` is
/// [`crate::tile::Tile::key`] (`t<tx>_<ty>`).
pub fn tile_input_topic(room: &str, tile_key: &str) -> String {
    format!("{TOPIC_PREFIX}/{room}/{tile_key}/in")
}

/// The per-tile state topic: the tile host publishes that tile's [`StateMsg`] here. Clients subscribe
/// only to the tiles inside their viewport (interest management).
pub fn tile_state_topic(room: &str, tile_key: &str) -> String {
    format!("{TOPIC_PREFIX}/{room}/{tile_key}/state")
}

/// The discovery service name for a specific tile host, so a client (or another backend) can find the
/// authoritative host for a tile across the mesh.
pub fn tile_service_name(room: &str, tile_key: &str) -> String {
    format!("{SERVICE_PREFIX}/{room}/{tile_key}")
}

/// A single point in the logical board space (`[0,BOARD_W] x [0,BOARD_H]`), quantized to whole units
/// to keep payloads compact. Serialized as a two-element array `[x, y]` so the JSON is tiny and the
/// browser builds it as a plain array.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Point(pub i32, pub i32);

/// A live, in-progress segment a client publishes while dragging, so other players see the stroke
/// appear *before* it is committed. The host re-broadcasts recent segments for one tick but never
/// persists them — only the committed [`Stroke`] is authoritative board state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveSeg {
    /// Author NodeId (filled in by the host from the authenticated envelope; clients leave it empty).
    #[serde(default)]
    pub by: String,
    /// Stroke color (CSS string).
    pub c: String,
    /// Brush width in logical units.
    pub w: i32,
    /// Segment start.
    pub a: Point,
    /// Segment end.
    pub b: Point,
}

/// A committed stroke: an ordered polyline with a color and width, owned by the author. Strokes are
/// the canonical, persistent board state. Each carries the host-assigned monotonic `seq` (its order
/// on the board) and the authenticated author `by` (so undo is author-scoped). Clients send the
/// `c`/`w`/`pts`; the host stamps `seq` and `by`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stroke {
    /// Monotonic board sequence number assigned by the host (stroke order).
    #[serde(default)]
    pub seq: u64,
    /// Author NodeId (hex), assigned by the host from the authenticated envelope.
    #[serde(default)]
    pub by: String,
    /// Stroke color (CSS string).
    pub c: String,
    /// Brush width in logical units.
    pub w: i32,
    /// The polyline points (>=1).
    pub pts: Vec<Point>,
}

/// A message a client publishes on the room `/in` topic. The author is **not** carried in the
/// payload: the node authenticates it as `AppMessage.from`, so spoofing is impossible.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum ClientMsg {
    /// A newly-arrived client asking the host to send the full board on the next snapshot.
    #[serde(rename = "hello")]
    Hello,

    /// A live, in-progress segment to re-broadcast this tick (not persisted).
    #[serde(rename = "seg")]
    Seg {
        /// Stroke color.
        c: String,
        /// Brush width.
        w: i32,
        /// Segment start.
        a: Point,
        /// Segment end.
        b: Point,
    },

    /// Commit a finished stroke. The host assigns its `seq` + `by` and appends it to the board.
    #[serde(rename = "stroke")]
    StrokeCommit {
        /// Stroke color.
        c: String,
        /// Brush width.
        w: i32,
        /// The polyline points.
        pts: Vec<Point>,
    },

    /// Remove the author's most recently committed stroke (author-scoped; cannot touch others').
    #[serde(rename = "undo")]
    Undo,

    /// Wipe the whole board for everyone (bumps the clear epoch).
    #[serde(rename = "clear")]
    Clear,

    /// A presence ping so the host counts this client as live (keeps the player tally honest).
    #[serde(rename = "ping")]
    Ping,
}

impl ClientMsg {
    /// Decode a client message from raw JSON bytes.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Encode to JSON bytes (used by tests and any Rust client).
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

/// The single allowed tag value for [`StateMsg::t`] (`"st"`), matching the frontend's `t === "st"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum StateTag {
    #[serde(rename = "st")]
    #[default]
    St,
}

/// The authoritative state the host broadcasts each tick on the `/state` topic.
///
/// This is a **delta-by-default** frame:
///
/// * `head` is the highest committed stroke seq on the board, and `clear_epoch` the current clear
///   generation. A client knows it is in sync when its own `(head, clear_epoch)` match.
/// * `strokes` carries the strokes the host chose to (re)send this tick — for a normal tick, just the
///   ones committed since the last tick; for a `full` frame (answer to a [`ClientMsg::Hello`] or after
///   a clear), the **entire** current board so a client can rebuild from scratch.
/// * `segs` are the live in-progress segments seen this tick (ephemeral).
/// * `undone` lists stroke seqs removed since the last tick so clients drop them without a full resync.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateMsg {
    /// Constant frame tag.
    #[serde(rename = "t")]
    pub t: StateTag,
    /// Host NodeId (hex) — who authored this snapshot.
    pub host: String,
    /// Tile column this snapshot is authoritative for (`0` in whole-room mode). The client places the
    /// tile's strokes at canvas origin `(tx*TILE_W, ty*TILE_H)` to assemble the infinite canvas.
    #[serde(default)]
    pub tx: i64,
    /// Tile row this snapshot is authoritative for (`0` in whole-room mode).
    #[serde(default)]
    pub ty: i64,
    /// Monotonic snapshot sequence number (increments every tick).
    pub seq: u64,
    /// True when `strokes` is the complete board (rebuild from scratch), false for an incremental delta.
    pub full: bool,
    /// Highest committed stroke seq currently on the board.
    pub head: u64,
    /// Clear generation; a bump means the board was wiped and clients must clear their canvas.
    pub clear_epoch: u64,
    /// The strokes carried this frame (all of them when `full`, else only the new ones). Points are
    /// tile-local (`0..TILE_W` × `0..TILE_H`); the client offsets them by the tile origin.
    pub strokes: Vec<Stroke>,
    /// Stroke seqs removed since the previous frame (author undos), so clients erase incrementally.
    pub undone: Vec<u64>,
    /// Live, in-progress segments seen this tick (re-broadcast, not persisted).
    pub segs: Vec<LiveSeg>,
    /// Number of live players, for the "drawing now" tally.
    pub players: u32,
    /// Content id of the latest durable snapshot of this tile's board in the object store, if any.
    /// Clients/standbys can fetch and verify it to bootstrap or fail over without trusting a server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_cid: Option<String>,
    /// Host wall-clock millis when produced (clients estimate RTT from it).
    pub ts: u64,
}

impl StateMsg {
    /// Encode to JSON bytes for publishing on the `/state` topic.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Decode a snapshot from raw JSON bytes.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topics_are_room_keyed_and_distinct() {
        assert_eq!(input_topic("main"), "ce-game/draw/main/in");
        assert_eq!(state_topic("main"), "ce-game/draw/main/state");
        assert_eq!(service_name("main"), "game-draw/main");
        assert_ne!(input_topic("g1"), input_topic("g2"));
    }

    #[test]
    fn tile_topics_are_tile_keyed_and_distinct() {
        assert_eq!(tile_input_topic("main", "t0_0"), "ce-game/draw/main/t0_0/in");
        assert_eq!(tile_state_topic("main", "t0_0"), "ce-game/draw/main/t0_0/state");
        assert_eq!(tile_service_name("main", "tm2_3"), "game-draw/main/tm2_3");
        // Different tiles → different topics; tile topics differ from the whole-room topics.
        assert_ne!(tile_input_topic("main", "t0_0"), tile_input_topic("main", "t1_0"));
        assert_ne!(tile_state_topic("main", "t0_0"), state_topic("main"));
    }

    #[test]
    fn point_serializes_as_pair() {
        let v = serde_json::to_value(Point(12, 34)).unwrap();
        assert_eq!(v, serde_json::json!([12, 34]));
        let back: Point = serde_json::from_value(serde_json::json!([5, 6])).unwrap();
        assert_eq!(back, Point(5, 6));
    }

    #[test]
    fn stroke_commit_roundtrips_and_is_tagged() {
        let m = ClientMsg::StrokeCommit {
            c: "#37c6ff".into(),
            w: 7,
            pts: vec![Point(10, 10), Point(20, 30), Point(40, 35)],
        };
        let bytes = m.encode().unwrap();
        assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "stroke");
    }

    #[test]
    fn client_payload_never_carries_author_id() {
        // The author is the authenticated envelope id, never a wire field. A commit JSON has no
        // `by`/`id` key the browser could spoof.
        let m = ClientMsg::StrokeCommit { c: "#fff".into(), w: 3, pts: vec![Point(1, 1)] };
        let v: serde_json::Value = serde_json::from_slice(&m.encode().unwrap()).unwrap();
        assert!(v.get("by").is_none());
        assert!(v.get("id").is_none());
    }

    #[test]
    fn seg_and_control_messages_decode() {
        assert_eq!(
            ClientMsg::decode(br##"{"t":"seg","c":"#f00","w":4,"a":[1,2],"b":[3,4]}"##).unwrap(),
            ClientMsg::Seg { c: "#f00".into(), w: 4, a: Point(1, 2), b: Point(3, 4) }
        );
        assert_eq!(ClientMsg::decode(br#"{"t":"undo"}"#).unwrap(), ClientMsg::Undo);
        assert_eq!(ClientMsg::decode(br#"{"t":"clear"}"#).unwrap(), ClientMsg::Clear);
        assert_eq!(ClientMsg::decode(br#"{"t":"hello"}"#).unwrap(), ClientMsg::Hello);
        assert_eq!(ClientMsg::decode(br#"{"t":"ping"}"#).unwrap(), ClientMsg::Ping);
    }

    #[test]
    fn unknown_tag_is_error_not_panic() {
        assert!(ClientMsg::decode(br#"{"t":"garbage"}"#).is_err());
    }

    #[test]
    fn state_msg_roundtrips_through_json() {
        let s = StateMsg {
            t: StateTag::St,
            host: "host_abc".into(),
            tx: -2,
            ty: 3,
            seq: 9,
            full: true,
            head: 2,
            clear_epoch: 1,
            strokes: vec![Stroke {
                seq: 1,
                by: "p1".into(),
                c: "#37c6ff".into(),
                w: 7,
                pts: vec![Point(0, 0), Point(5, 5)],
            }],
            undone: vec![3],
            segs: vec![LiveSeg {
                by: "p2".into(),
                c: "#fff".into(),
                w: 3,
                a: Point(1, 1),
                b: Point(2, 2),
            }],
            players: 2,
            snapshot_cid: Some("cid_abc".into()),
            ts: 1234,
        };
        let bytes = s.encode().unwrap();
        assert_eq!(StateMsg::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "st");
        assert_eq!(v["tx"], -2);
        assert_eq!(v["snapshot_cid"], "cid_abc");
    }
}
