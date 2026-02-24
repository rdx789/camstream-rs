use axum::{
    routing::{get, post},
    extract::State,
    Json, Router,
    response::Html,
};
use tokio::net::TcpListener;
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc};
use log::info;

mod gst_webrtc;
use gst_webrtc::{GstWebRtc, IceCandidate};

#[derive(Clone)]
struct AppState {
    gst: Arc<GstWebRtc>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SdpMessage {
    sdp: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct IceRequest {
    candidate: String,
    sdp_m_line_index: u32,
    sdp_mid: String,
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../viewer.html"))
}

async fn offer(
    State(state): State<AppState>,
    Json(sdp): Json<SdpMessage>
) -> Json<SdpMessage> {
    let answer = state.gst.handle_offer(&sdp.sdp).unwrap();
    Json(SdpMessage { sdp: answer })
}

async fn ice_candidate(
    State(state): State<AppState>,
    Json(ice): Json<IceRequest>
) -> Json<serde_json::Value> {
    state.gst.add_ice_candidate(IceCandidate {
        candidate: ice.candidate,
        sdp_mline_index: ice.sdp_m_line_index,
        sdp_mid: ice.sdp_mid,
    });

    Json(serde_json::json!({ "status": "ok" }))
}

async fn ice_candidates(
    State(state): State<AppState>,
) -> Json<Vec<IceCandidate>> {
    Json(state.gst.take_ice_candidates())
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "running" }))
}

#[tokio::main]
async fn main() {
    env_logger::init();
    gstreamer::init().unwrap();

    // Create ONE persistent WebRTC pipeline
    let gst = Arc::new(GstWebRtc::new().unwrap());
    gst.start().unwrap();

    let state = AppState { gst };

    let app = Router::new()
        .route("/", get(index))
        .route("/offer", post(offer))
        .route("/ice-candidate", post(ice_candidate))
        .route("/ice-candidates", get(ice_candidates))
        .route("/health", get(health))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    let listener = TcpListener::bind(addr).await.unwrap();

    let shutdown = async {
        tokio::signal::ctrl_c().await.unwrap();
        info!("Received Ctrl‑C, shutting down…");
    };

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
        .unwrap();
}