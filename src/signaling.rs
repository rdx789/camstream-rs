use futures::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use warp::ws::{Message, WebSocket};
use warp::Filter;

// ─────────────────────────────────────────────────────────────────────────────
// Types
// ─────────────────────────────────────────────────────────────────────────────

type Tx = mpsc::UnboundedSender<Message>;

/// Outbound hook: signaling server → camera.rs (one per browser client).
/// The camera sends an offer/ICE to a specific browser via this channel.
pub type SignalToClient = mpsc::UnboundedSender<String>;

/// Inbound hook: camera.rs ← signaling server.
/// Called when a browser message arrives, routed by client_id.
pub type OnBrowserMessage = Arc<dyn Fn(String /*client_id*/, String /*msg*/) + Send + Sync>;

/// Called when a browser connects so camera.rs can create its pipeline branch.
pub type OnBrowserConnect = Arc<dyn Fn(String /*client_id*/, SignalToClient) + Send + Sync>;

/// Called when a browser disconnects so camera.rs can tear down its branch.
pub type OnBrowserDisconnect = Arc<dyn Fn(String /*client_id*/) + Send + Sync>;

// ─────────────────────────────────────────────────────────────────────────────
// Internal state
// ─────────────────────────────────────────────────────────────────────────────

struct State {
    /// Connected browsers: client_id → ws sender
    browsers: HashMap<String, Tx>,
    /// Camera sender (there is only ever one camera)
    camera: Option<Tx>,
}

impl State {
    fn new() -> Self {
        Self { browsers: HashMap::new(), camera: None }
    }
}

type SharedState = Arc<Mutex<State>>;

// ─────────────────────────────────────────────────────────────────────────────
// Public entry point
// ─────────────────────────────────────────────────────────────────────────────

pub async fn start_signaling_server(
    on_connect:    OnBrowserConnect,
    on_disconnect: OnBrowserDisconnect,
    on_message:    OnBrowserMessage,
) {
    let state: SharedState = Arc::new(Mutex::new(State::new()));

    // Clone hooks into warp filter closures
    let on_connect_f    = warp::any().map(move || on_connect.clone());
    let on_disconnect_f = warp::any().map(move || on_disconnect.clone());
    let on_message_f    = warp::any().map(move || on_message.clone());
    let state_f         = warp::any().map(move || state.clone());

    // ws/camera — single camera peer
    let camera_route = warp::path!("ws" / "camera")
        .and(warp::ws())
        .and(state_f.clone())
        .map(|ws: warp::ws::Ws, state: SharedState| {
            ws.on_upgrade(move |socket| handle_camera(socket, state))
        });

    // ws/browser/{id} — one route per browser, id supplied by the client
    let browser_route = warp::path!("ws" / "browser" / String)
        .and(warp::ws())
        .and(state_f.clone())
        .and(on_connect_f)
        .and(on_disconnect_f)
        .and(on_message_f)
        .map(|client_id: String,
              ws: warp::ws::Ws,
              state: SharedState,
              on_conn:   OnBrowserConnect,
              on_disc:   OnBrowserDisconnect,
              on_msg:    OnBrowserMessage| {
            ws.on_upgrade(move |socket| {
                handle_browser(socket, client_id, state, on_conn, on_disc, on_msg)
            })
        });

    let routes = camera_route.or(browser_route);

    println!("[signaling] running at ws://0.0.0.0:3030");
    println!("[signaling]   camera  → ws://HOST:3030/ws/camera");
    println!("[signaling]   browser → ws://HOST:3030/ws/browser/{{id}}");

    warp::serve(routes).run(([0, 0, 0, 0], 3030)).await;
}

// ─────────────────────────────────────────────────────────────────────────────
// Camera handler — forwards all browser messages to camera sender
// ─────────────────────────────────────────────────────────────────────────────

async fn handle_camera(ws: WebSocket, state: SharedState) {
    println!("[signaling] camera connected");

    let (mut ws_tx, mut ws_rx) = ws.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    state.lock().unwrap().camera = Some(tx);

    // Forward mpsc → WebSocket
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() { break; }
        }
    });

    // Camera receives messages FROM browsers (already routed by handle_browser)
    while let Some(Ok(_msg)) = ws_rx.next().await {
        // Camera-side messages are sent directly from handle_browser;
        // we just need to keep this loop alive to detect disconnection.
    }

    state.lock().unwrap().camera = None;
    println!("[signaling] camera disconnected");
}

// ─────────────────────────────────────────────────────────────────────────────
// Browser handler
// ─────────────────────────────────────────────────────────────────────────────

async fn handle_browser(
    ws: WebSocket,
    client_id: String,
    state: SharedState,
    on_connect:    OnBrowserConnect,
    on_disconnect: OnBrowserDisconnect,
    on_message:    OnBrowserMessage,
) {
    println!("[signaling] browser '{}' connected", client_id);

    let (mut ws_tx, mut ws_rx) = ws.split();

    // mpsc channel: camera.rs → this browser's WebSocket
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    // Channel that camera.rs uses to push messages to THIS browser
    let (sig_tx, mut sig_rx) = mpsc::unbounded_channel::<String>();

    // Register browser in shared state
    state.lock().unwrap().browsers.insert(client_id.clone(), tx);

    // Notify camera.rs: new peer arrived, here is its outbound channel
    on_connect(client_id.clone(), sig_tx);

    // Task 1: mpsc rx → WebSocket (messages from camera.rs)
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() { break; }
        }
    });

    // Task 2: sig_rx (from camera.rs) → browser WebSocket
    {
        let state2    = state.clone();
        let id2       = client_id.clone();
        tokio::spawn(async move {
            while let Some(text) = sig_rx.recv().await {
                let locked = state2.lock().unwrap();
                if let Some(tx) = locked.browsers.get(&id2) {
                    let _ = tx.send(Message::text(text));
                }
            }
        });
    }

    // Receive messages from the browser and forward to camera.rs
    while let Some(result) = ws_rx.next().await {
        let msg = match result { Ok(m) => m, Err(e) => { println!("[signaling] recv error: {:?}", e); break; } };

        if let Ok(text) = msg.to_str() {
            println!("[signaling] browser '{}' → camera: {}…", client_id, &text[..text.len().min(60)]);
            on_message(client_id.clone(), text.to_string());
        }
    }

    // Cleanup
    state.lock().unwrap().browsers.remove(&client_id);
    on_disconnect(client_id.clone());
    println!("[signaling] browser '{}' disconnected", client_id);
}