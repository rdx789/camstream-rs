use anyhow::Result;
use gstreamer::prelude::*;
use gstreamer::{Pipeline, Element, PadProbeType, PadProbeReturn};
use serde::Serialize;
use std::sync::{Arc, Mutex};
use glib::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone)]
pub struct GstWebRtc {
    pipeline: Pipeline,
    webrtcbin: Element,
    ice_candidates: Arc<Mutex<Vec<IceCandidate>>>,
}

#[derive(Debug, Serialize, Clone)]
pub struct IceCandidate {
    pub candidate: String,
    pub sdp_mline_index: u32,
    pub sdp_mid: String,
}

impl GstWebRtc {
    pub fn new() -> Result<Self> {
        let ice_candidates = Arc::new(Mutex::new(Vec::new()));

        let pipeline_description =
            "webrtcbin name=webrtcbin \
             mfvideosrc ! videoconvert ! queue name=check_point ! \
             vp8enc deadline=1 ! rtpvp8pay ! \
             application/x-rtp,media=video,encoding-name=VP8,payload=96 \
             ! webrtcbin.";

        let pipeline = gstreamer::parse::launch(pipeline_description)?
            .downcast::<Pipeline>()
            .map_err(|e| anyhow::anyhow!("Not a pipeline: {:?}", e))?;

        let webrtcbin = pipeline.by_name("webrtcbin").unwrap();

        // ============================================================
        // CHECKPOINT 1: ICE STATE LOGGING
        // ============================================================

        webrtcbin.connect("on-negotiation-needed", false, |_values| {
            println!("[CHECK] Negotiation needed");
            None
        });

        // ============================================================
        // CHECKPOINT 2: VIDEO FLOW (queue src pad)
        // ============================================================
        let queue = pipeline.by_name("check_point").expect("queue not found");
        let src_pad = queue.static_pad("src").expect("src pad not found");

        static FRAME_COUNT: AtomicU64 = AtomicU64::new(0);
        src_pad.add_probe(PadProbeType::BUFFER, |_pad, _info| {
            let count = FRAME_COUNT.fetch_add(1, Ordering::Relaxed);
            if count % 30 == 0 {
                println!("[CHECK] Video frames flowing ({} frames)", count);
            }
            PadProbeReturn::Ok
        });

        // ============================================================
        // CHECKPOINT 3: ENCODER INPUT
        // ============================================================
        if let Some(enc) = pipeline.by_name("vp8enc") {
            if let Some(enc_sink) = enc.static_pad("sink") {
                enc_sink.add_probe(PadProbeType::BUFFER, |_pad, _info| {
                    println!("[CHECK] Encoder receiving frames");
                    PadProbeReturn::Ok
                });
            }
        }

        // ============================================================
        // CHECKPOINT 4: RTP PACKETS
        // ============================================================
        if let Some(pay) = pipeline.by_name("rtpvp8pay") {
            if let Some(pay_src) = pay.static_pad("src") {
                pay_src.add_probe(PadProbeType::BUFFER, |_pad, _info| {
                    println!("[CHECK] RTP packets being produced");
                    PadProbeReturn::Ok
                });
            }
        }

        // ============================================================
        // CHECKPOINT 5: WEBRTCBIN PAD ADDED
        // ============================================================
        webrtcbin.connect_pad_added(|_webrtc, pad| {
            println!("[CHECK] webrtcbin added pad: {}", pad.name());
        });

        // ============================================================
        // BUS ERROR/WARNING LOGGING
        // ============================================================
        let bus = pipeline.bus().unwrap();
        let _bus_watch = bus.add_watch_local(move |_, msg| {
            use gstreamer::MessageView;

            match msg.view() {
                MessageView::Error(err) => {
                    eprintln!(
                        "[GST ERROR] from {:?}: {} ({:?})",
                        err.src().map(|s| s.path_string()),
                        err.error(),
                        err.debug()
                    );
                }
                MessageView::Warning(w) => {
                    eprintln!(
                        "[GST WARNING] from {:?}: {} ({:?})",
                        w.src().map(|s| s.path_string()),
                        w.error(),
                        w.debug()
                    );
                }
                _ => {}
            }

            ControlFlow::Continue
        });

        // ============================================================
        // ICE CANDIDATE COLLECTION
        // ============================================================
        let ice_clone = ice_candidates.clone();
        webrtcbin.connect("on-ice-candidate", false, move |values| {
            let sdp_mline_index = values[1].get::<u32>().unwrap();
            let candidate = values[2].get::<String>().unwrap();

            println!("[CHECK] Local ICE candidate generated");

            let mut list = ice_clone.lock().unwrap();
            list.push(IceCandidate {
                candidate,
                sdp_mline_index,
                sdp_mid: "0".into(),
            });

            None
        });

        Ok(GstWebRtc {
            pipeline,
            webrtcbin,
            ice_candidates,
        })
    }

    pub fn start(&self) -> Result<()> {
        println!("[CHECK] Pipeline set to PLAYING");
        self.pipeline.set_state(gstreamer::State::Playing)?;
        Ok(())
    }

    pub fn stop(&self) -> Result<()> {
        println!("[CHECK] Pipeline set to NULL");
        self.pipeline.set_state(gstreamer::State::Null)?;
        Ok(())
    }

    pub fn handle_offer(&self, offer_sdp: &str) -> Result<String> {
        println!("[CHECK] Received SDP offer:\n{}", offer_sdp);

        let sdp = gstreamer_sdp::SDPMessage::parse_buffer(offer_sdp.as_bytes())?;
        let offer = gstreamer_webrtc::WebRTCSessionDescription::new(
            gstreamer_webrtc::WebRTCSDPType::Offer,
            sdp,
        );

        self.webrtcbin.emit_by_name::<()>(
            "set-remote-description",
            &[&offer, &None::<gstreamer::Promise>],
        );

        let webrtcbin_clone = self.webrtcbin.clone();
        let answer_sdp = Arc::new(Mutex::new(None::<String>));
        let answer_clone = answer_sdp.clone();

        let promise = gstreamer::Promise::with_change_func(move |reply| {
            if let Ok(Some(structure)) = reply {
                let answer = structure
                    .get::<gstreamer_webrtc::WebRTCSessionDescription>("answer")
                    .expect("Failed to extract answer");

                println!("[CHECK] Created SDP answer");

                webrtcbin_clone.emit_by_name::<()>(
                    "set-local-description",
                    &[&answer, &None::<gstreamer::Promise>],
                );

                let sdp_text = answer.sdp().as_text().unwrap();
                *answer_clone.lock().unwrap() = Some(sdp_text);
            }
        });

        self.webrtcbin.emit_by_name::<()>(
            "create-answer",
            &[&None::<gstreamer::Structure>, &promise],
        );

        while answer_sdp.lock().unwrap().is_none() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        let result = answer_sdp.lock().unwrap().clone().unwrap();
        println!("[CHECK] Returning SDP answer:\n{}", result);

        Ok(result)
    }

    pub fn add_ice_candidate(&self, ice: IceCandidate) {
        println!(
            "[CHECK] Adding remote ICE candidate: {} (mline {}, mid {})",
            ice.candidate, ice.sdp_mline_index, ice.sdp_mid
        );

        self.webrtcbin.emit_by_name::<()>(
            "add-ice-candidate",
            &[&ice.sdp_mline_index, &ice.candidate]
        );
    }
    
    pub fn take_ice_candidates(&self) -> Vec<IceCandidate> {
        let mut list = self.ice_candidates.lock().unwrap();
        let out = list.clone();
        list.clear();
        out
    }
}