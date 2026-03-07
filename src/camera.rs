use anyhow::{anyhow, Result};
use gstreamer as gst;
use gst::prelude::*;
use gstreamer_webrtc as gst_webrtc;
use gst_webrtc::WebRTCSessionDescription;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// ─────────────────────────────────────────────────────────────────────────────
// Per-client state
// ─────────────────────────────────────────────────────────────────────────────

struct PeerState {
    webrtcbin: gst::Element,
    tee_src_pad: gst::Pad,
    queue_sink_pad: gst::Pad,
}

// ─────────────────────────────────────────────────────────────────────────────
// Public API
// ─────────────────────────────────────────────────────────────────────────────

pub struct CameraWebRTC {
    pipeline: gst::Pipeline,
    tee: gst::Element,
    peers: Arc<Mutex<HashMap<String, PeerState>>>,
}

impl CameraWebRTC {
    pub fn new() -> Result<Self> {
        gst::init()?;

        let pipeline = gst::Pipeline::new();

        let src        = gst::ElementFactory::make("mfvideosrc").build()?;
        let capsfilter = gst::ElementFactory::make("capsfilter").build()?;
        let convert    = gst::ElementFactory::make("videoconvert").build()?;
        let enc        = gst::ElementFactory::make("vp8enc").build()?;
        let pay        = gst::ElementFactory::make("rtpvp8pay").build()?;
        let tee        = gst::ElementFactory::make("tee").build()?;

        let caps = gst::Caps::builder("video/x-raw")
            .field("width",     1280i32)
            .field("height",    720i32)
            .field("framerate", gst::Fraction::new(30, 1))
            .build();
        capsfilter.set_property("caps", &caps);

        enc.set_property("deadline",          1i64);
        enc.set_property("cpu-used",          4i32);
        enc.set_property("target-bitrate",    2_000_000i32);
        enc.set_property("keyframe-max-dist", 30i32);
        enc.set_property("lag-in-frames",     0i32);
        enc.set_property_from_str("error-resilient", "partitions");
        enc.set_property_from_str("token-partitions", "2");

        pay.set_property("pt",   96u32);
        pay.set_property("ssrc", 1u32);

        tee.set_property("allow-not-linked", true);

        pipeline.add_many([&src, &capsfilter, &convert, &enc, &pay, &tee])?;
        gst::Element::link_many([&src, &capsfilter, &convert, &enc, &pay, &tee])?;

        Ok(Self {
            pipeline,
            tee,
            peers: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn add_peer<FSend>(&self, client_id: String, send_signal: FSend) -> Result<()>
    where
        FSend: Fn(String) + Send + Sync + Clone + 'static,
    {
        println!("[camera] Adding peer: {}", client_id);

        let queue     = gst::ElementFactory::make("queue").build()?;
        let webrtcbin = gst::ElementFactory::make("webrtcbin").build()?;

        queue.set_property("name",             format!("queue-{}", client_id));
        queue.set_property("max-size-time",    200_000_000u64);
        queue.set_property("max-size-buffers", 20u32);
        queue.set_property_from_str("leaky",   "downstream");

        webrtcbin.set_property("name",         format!("webrtc-{}", client_id));
        webrtcbin.set_property_from_str("bundle-policy", "max-bundle");
        webrtcbin.set_property("stun-server",  "stun://stun.l.google.com:19302");
        webrtcbin.set_property("latency",       0u32);

        self.pipeline.add_many([&queue, &webrtcbin])?;
        queue.sync_state_with_parent()?;
        webrtcbin.sync_state_with_parent()?;

        // ── Link tee → queue ────────────────────────────────────────────────
        let tee_src = self.tee
            .request_pad_simple("src_%u")
            .ok_or_else(|| anyhow!("tee: no src_%u pad"))?;
        let queue_sink = queue.static_pad("sink")
            .ok_or_else(|| anyhow!("queue: no sink pad"))?;
        tee_src.link(&queue_sink)?;
        let rtp_caps = gst::Caps::builder("application/x-rtp")
            .field("media",         "video")
            .field("encoding-name", "VP8")
            .field("clock-rate",    90000i32)
            .field("payload",       96i32)
            .build();

        let queue_src = queue.static_pad("src")
            .ok_or_else(|| anyhow!("queue: no src pad"))?;

        // Request the webrtcbin sink pad and immediately set caps on it.
        // webrtcbin only generates an m=video section in the offer when the
        // sink pad has caps set before create-offer is called.
        // GhostPad::set_caps / pad.set_property("caps") won't work on a
        // GstWebRTCBinPad — instead we use a GstCapsFilter between queue
        // and webrtcbin so the caps are locked at the pipeline level.
        let capsfilter2 = gst::ElementFactory::make("capsfilter").build()?;
        capsfilter2.set_property("caps", &rtp_caps);
        capsfilter2.set_property("name", format!("capsfilter-{}", client_id));
        self.pipeline.add(&capsfilter2)?;
        capsfilter2.sync_state_with_parent()?;

        let webrtc_sink = webrtcbin
            .request_pad_simple("sink_%u")
            .ok_or_else(|| anyhow!("webrtcbin: no sink_%u pad"))?;

        let cf_src = capsfilter2.static_pad("src").ok_or_else(|| anyhow!("capsfilter: no src"))?;
        let cf_sink = capsfilter2.static_pad("sink").ok_or_else(|| anyhow!("capsfilter: no sink"))?;

        queue_src.link(&cf_sink)?;
        cf_src.link(&webrtc_sink)?;


        // ── Register peer ────────────────────────────────────────────────────
        {
            let mut peers = self.peers.lock().unwrap();
            peers.insert(client_id.clone(), PeerState {
                webrtcbin: webrtcbin.clone(),
                tee_src_pad:    tee_src,
                queue_sink_pad: queue_sink,
            });
        }

        self.wire_signaling(client_id.clone(), webrtcbin.clone(), send_signal.clone())?;
        Self::create_offer_for(client_id, webrtcbin, send_signal);

        Ok(())
    }

    pub fn remove_peer(&self, client_id: &str) {
        println!("[camera] Removing peer: {}", client_id);

        let state = {
            let mut peers = self.peers.lock().unwrap();
            peers.remove(client_id)
        };

        if let Some(s) = state {
            let _ = s.tee_src_pad.unlink(&s.queue_sink_pad);
            self.tee.release_request_pad(&s.tee_src_pad);

            if let Some(queue) = self.pipeline.by_name(&format!("queue-{}", client_id)) {
                let _ = queue.set_state(gst::State::Null);
                let _ = self.pipeline.remove(&queue);
            }
            if let Some(cf) = self.pipeline.by_name(&format!("capsfilter-{}", client_id)) {
                let _ = cf.set_state(gst::State::Null);
                let _ = self.pipeline.remove(&cf);
            }
            let _ = s.webrtcbin.set_state(gst::State::Null);
            let _ = self.pipeline.remove(&s.webrtcbin);

            println!("[camera] Peer {} removed", client_id);
        }
    }

    pub fn start_pipeline(&self) -> Result<()> {
        self.pipeline.set_state(gst::State::Playing)?;
        println!("[camera] Pipeline is Playing");
        Ok(())
    }

    pub fn handle_signal(&self, client_id: &str, msg: String) {
        let webrtcbin = {
            let peers = self.peers.lock().unwrap();
            match peers.get(client_id) {
                Some(s) => s.webrtcbin.clone(),
                None    => { println!("[camera] Unknown peer: {}", client_id); return; }
            }
        };

        let v: serde_json::Value = match serde_json::from_str(&msg) {
            Ok(v)  => v,
            Err(e) => { println!("[camera][{}] Invalid JSON: {:?}", client_id, e); return; }
        };

        if let Some(sdp_obj) = v.get("sdp") {
            let sdp_str = match sdp_obj.get("sdp").and_then(|s| s.as_str()) {
                Some(s) => s,
                None    => return,
            };
            println!("[camera][{}] Received SDP answer ({} bytes)", client_id, sdp_str.len());

            let parsed = match gstreamer_sdp::SDPMessage::parse_buffer(sdp_str.as_bytes()) {
                Ok(p)  => p,
                Err(e) => { println!("[camera][{}] SDP parse error: {:?}", client_id, e); return; }
            };

            let answer = WebRTCSessionDescription::new(gst_webrtc::WebRTCSDPType::Answer, parsed);
            webrtcbin.emit_by_name::<()>("set-remote-description", &[&answer, &None::<gst::Promise>]);
            return;
        }

        if let Some(cand) = v.get("candidate") {
            let candidate = match cand.get("candidate").and_then(|c| c.as_str()) {
                Some(c) if !c.is_empty() => c,
                _ => return,
            };
            let index = match cand.get("sdpMLineIndex").and_then(|i| i.as_u64()) {
                Some(i) => i as u32,
                None    => return,
            };
            webrtcbin.emit_by_name::<()>("add-ice-candidate", &[&index, &candidate]);
        }
    }

    // ── Internal ─────────────────────────────────────────────────────────────

    fn wire_signaling<FSend>(
        &self,
        client_id: String,
        webrtcbin: gst::Element,
        send_signal: FSend,
    ) -> Result<()>
    where
        FSend: Fn(String) + Send + Sync + Clone + 'static,
    {
        {
            let id = client_id.clone();
            webrtcbin.connect_notify(Some("ice-connection-state"), move |w, _| {
                let s = w.property::<gst_webrtc::WebRTCICEConnectionState>("ice-connection-state");
                println!("[camera][{}] ICE state: {:?}", id, s);
            });
        }
        {
            let id = client_id.clone();
            webrtcbin.connect_notify(Some("connection-state"), move |w, _| {
                let s = w.property::<gst_webrtc::WebRTCPeerConnectionState>("connection-state");
                println!("[camera][{}] PeerConnection state: {:?}", id, s);
            });
        }

        let send_ice = send_signal.clone();
        let id_ice   = client_id.clone();
        webrtcbin.connect("on-ice-candidate", false, move |values| {
            let mline     = values[1].get::<u32>().unwrap();
            let candidate = values[2].get::<String>().unwrap();
            if candidate.is_empty() {
                println!("[camera][{}] ICE gathering complete", id_ice);
                return None;
            }
            println!("[camera][{}] Local ICE (mline={}): {}", id_ice, mline, candidate);
            send_ice(json!({ "candidate": { "candidate": candidate, "sdpMLineIndex": mline } }).to_string());
            None
        });

        Ok(())
    }

    fn create_offer_for<FSend>(client_id: String, webrtcbin: gst::Element, send_signal: FSend)
    where
        FSend: Fn(String) + Send + Sync + Clone + 'static,
    {
        let webrtc_weak = webrtcbin.downgrade();
        let id          = client_id.clone();
        let send        = send_signal.clone();

        let promise = gst::Promise::with_change_func(move |reply| {
            let webrtc = match webrtc_weak.upgrade() { Some(w) => w, None => return };

            let structure = match reply { Ok(Some(r)) => r, _ => {
                println!("[camera][{}] create-offer: empty/error reply", id);
                return;
            }};

            let offer = match structure.get::<WebRTCSessionDescription>("offer") {
                Ok(o) => o,
                Err(e) => { println!("[camera][{}] Failed to get offer: {:?}", id, e); return; }
            };

            webrtc.emit_by_name::<()>("set-local-description", &[&offer, &None::<gst::Promise>]);

            let raw = offer.sdp().as_text().unwrap();
            let patched = raw
                .replace("a=setup:actpass",    "a=setup:passive")
                .replace("a=sendrecv",          "a=sendonly")
                .replace("a=rtcp-mux-only\r\n", "");

            println!("[camera][{}] Sending offer ({} bytes)", id, patched.len());
            send(json!({ "sdp": { "type": "offer", "sdp": patched } }).to_string());
        });

        webrtcbin.emit_by_name::<()>("create-offer", &[&None::<gst::Structure>, &promise]);
    }
}