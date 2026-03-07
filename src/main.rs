use std::sync::Arc;

use anyhow::Result;
use axum::{response::Html, routing::get, Router};

mod camera;
mod signaling;

#[tokio::main]
async fn main() -> Result<()> {
    // ── GLib main loop (required by webrtcbin) ───────────────────────────────
    std::thread::spawn(|| {
        let main_loop = glib::MainLoop::new(None, false);
        main_loop.run();
    });

    // ── Build shared camera pipeline ─────────────────────────────────────────
    let cam = Arc::new(camera::CameraWebRTC::new()?);

    let cam_connect    = cam.clone();
    let cam_disconnect = cam.clone();
    let cam_message    = cam.clone();

    let pipeline_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pipeline_started_connect = pipeline_started.clone();

    let on_connect = Arc::new(move |client_id: String, sig_tx: signaling::SignalToClient| {
        println!("[main] Browser connected: {}", client_id);

        let send_signal = move |msg: String| {
            let _ = sig_tx.send(msg);
        };

        // ── ORDERING IS CRITICAL ─────────────────────────────────────────────
        // 1. Start pipeline FIRST so webrtcbin reaches Playing state
        // 2. Wait briefly for GStreamer to stabilise
        // 3. Then add_peer → create-offer runs against a live pipeline
        //
        // If add_peer runs before Playing, create-offer returns an empty
        // promise ("offer" field not found) because webrtcbin has no pads yet.
        let first_client = !pipeline_started_connect.swap(true, std::sync::atomic::Ordering::SeqCst);
        if first_client {
            if let Err(e) = cam_connect.start_pipeline() {
                println!("[main] Failed to start pipeline: {:?}", e);
                return;
            }
            // Give the pipeline time to reach Playing and for webrtcbin
            // to initialise its internal state before we ask it for an offer.
            std::thread::sleep(std::time::Duration::from_millis(500));
        }

        if let Err(e) = cam_connect.add_peer(client_id.clone(), send_signal) {
            println!("[main] Failed to add peer {}: {:?}", client_id, e);
        }
    });

    let on_disconnect = Arc::new(move |client_id: String| {
        println!("[main] Browser disconnected: {}", client_id);
        cam_disconnect.remove_peer(&client_id);
    });

    let on_message = Arc::new(move |client_id: String, msg: String| {
        cam_message.handle_signal(&client_id, msg);
    });

    // ── HTTP server ──────────────────────────────────────────────────────────
    tokio::spawn(async move {
        let app = Router::new().route(
            "/",
            get(|| async { Html(include_str!("../index.html")) }),
        );
        let listener = tokio::net::TcpListener::bind("0.0.0.0:8080")
            .await
            .expect("Failed to bind port 8080");
        println!("[http] running on http://0.0.0.0:8080");
        axum::serve(listener, app).await.expect("HTTP server failed");
    });

    // ── Signaling server ─────────────────────────────────────────────────────
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new()
            .expect("Failed to create signaling runtime")
            .block_on(signaling::start_signaling_server(
                on_connect,
                on_disconnect,
                on_message,
            ));
    });

    tokio::signal::ctrl_c().await?;
    println!("Shutting down.");
    Ok(())
}