//! `game-draw` — run authoritative Co-Draw rooms / tiles on the CE mesh, at scale.
//!
//! Connects to the LOCAL CE node (default `http://127.0.0.1:8844`, the same node that does the
//! libp2p mesh) and hosts authority for the shared canvas. Clients reach it only over the mesh — see
//! the crate docs and the frontend in `web/demos/draw`. Four modes:
//!
//! ```text
//! # Whole-room hosting (simple; one finite-board authoritative loop):
//! game-draw --room main                 # host one room at 15Hz
//! game-draw --room main --room g2       # host two rooms in one process
//!
//! # Sharded, infinite-canvas hosting (flagship scale path):
//! game-draw --room main --shard         # host the TILES this node owns (rendezvous-hashed)
//! game-draw --room main --tile 1 -2     # host exactly tile (1,-2) (used by a mesh-placed cell)
//! game-draw --room main --place         # place every seed tile on its owner over the mesh, then
//!                                       # host this node's own tiles locally
//!
//! CE_API_BASE=http://127.0.0.1:9000 game-draw --room main   # custom node
//! ```

use anyhow::Result;
use ce_rs::CeClient;
use clap::Parser;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "game-draw", about = "Authoritative, mesh-sharded Co-Draw host on the CE mesh")]
struct Args {
    /// Room id(s) to host. Repeat for multiple rooms (whole-room mode only).
    #[arg(long = "room", default_values_t = vec!["main".to_string()])]
    rooms: Vec<String>,

    /// Sharded mode: host the tiles this node owns under rendezvous hashing over the live atlas.
    /// Mutually exclusive with `--tile`. Uses the first `--room`.
    #[arg(long)]
    shard: bool,

    /// Host exactly this tile `(tx ty)` of the first `--room` (used by a mesh-placed tile cell).
    /// Takes two values: the tile column and row.
    #[arg(long, num_args = 2, value_names = ["TX", "TY"], allow_negative_numbers = true)]
    tile: Option<Vec<i64>>,

    /// Placement pass: deploy each seed tile onto its rendezvous owner over the mesh (`mesh_deploy`),
    /// then host this node's own tiles locally. Uses the first `--room`.
    #[arg(long)]
    place: bool,

    /// Authoritative tick rate (Hz).
    #[arg(long, default_value_t = game_draw::DEFAULT_HZ)]
    hz: u32,

    /// Optional capability grant token authorizing remote tile placement (`--place`).
    #[arg(long, env = "CE_GRANT")]
    grant: Option<String>,

    /// Base URL of the local CE node HTTP API.
    #[arg(long, env = "CE_API_BASE", default_value = ce_rs::DEFAULT_BASE_URL)]
    base: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let args = Args::parse();
    let ce = CeClient::new(args.base.clone());

    // Fail fast with a clear message if the local node is unreachable.
    match ce.health().await {
        Ok(true) => info!(base = %args.base, "connected to local CE node"),
        Ok(false) | Err(_) => {
            error!(base = %args.base, "local CE node not reachable — start it with `ce start`");
            anyhow::bail!("local CE node not reachable at {}", args.base);
        }
    }

    let room = args.rooms.first().cloned().unwrap_or_else(|| "main".into());

    let run = async {
        if let Some(coords) = args.tile.as_ref() {
            let (tx, ty) = (coords[0], coords[1]);
            game_draw::run::host_one_tile(ce.clone(), room.clone(), tx, ty, args.hz).await
        } else if args.place {
            match game_draw::run::place_world(&ce, &room, args.grant.as_deref()).await {
                Ok(p) => info!(placed = p.len(), "initial world placement done"),
                Err(e) => error!(error = %e, "world placement failed (continuing to host local tiles)"),
            }
            game_draw::run::host_owned_tiles(ce.clone(), room.clone(), args.hz).await
        } else if args.shard {
            game_draw::run::host_owned_tiles(ce.clone(), room.clone(), args.hz).await
        } else {
            game_draw::run::host_rooms(ce.clone(), args.rooms.clone(), args.hz).await
        }
    };

    tokio::select! {
        res = run => {
            if let Err(e) = res {
                error!(error = %e, "hosting stopped");
                return Err(e);
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("shutting down");
        }
    }
    Ok(())
}
