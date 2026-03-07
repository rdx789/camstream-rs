use anyhow::Result;
use gstreamer as gst;
use gst::prelude::*;
use gstreamer_webrtc as gst_webrtc;
use gst_webrtc::WebRTCSessionDescription;
use gstreamer_sdp as gst_sdp;
use serde_json::json;
pub struct Camera {
    pipeline: gst::Pipeline,
    webrtc: gst::Element,
}
impl Camera {
    // -------------------------
    // 1️⃣ Create pipeline only
    // -------------------------
    pub fn new() -> Self {
        gst::init().unwrap();
        let pipeline = gst::Pipeline::new();

        let src = gst::ElementFactory::make("v4l2src").build().unwrap();
        let enc = gst::ElementFactory::make("x264enc").build().unwrap();
        let pay = gst::ElementFactory::make("rtph264pay").build().unwrap();
        let webrtc = gst::ElementFactory::make("webrtcbin").name("sendonly").build().unwrap();
        webrtc.set_property("latency", 0u32);
        webrtc.set_property("bundle-policy", "max-bundle");

        pipeline.add_many(&[&src, &enc, &pay, &webrtc]).unwrap();
        gst::Element::link_many(&[&src, &enc, &pay]).unwrap();

        let sinkpad = webrtc
            .request_pad_simple("sink_%u")
            .expect("Failed to get sink pad");

        let srcpad = pay.static_pad("src").unwrap();
        srcpad.link(&sinkpad).unwrap();

        // Keep pipeline paused until start()
        pipeline.set_state(gst::State::Paused).unwrap();

        Self {
            pipeline,
            webrtc,
        }
    }

    // -------------------------
    // 2️⃣ Start WebRTC + camera
    // -------------------------
    pub fn start(
        &self,
        send_signal: impl Fn(String) + Send + Sync + Clone + 'static,
        recv_signal: impl Fn(Box<dyn Fn(String) + Send>) + Send + 'static,
    )
    {
        println!("[camera] starting WebRTC");

        // Create SDP offer
        let send_signal_clone = send_signal.clone();
        let webrtc_weak = self.webrtc.downgrade();
        self.webrtc.connect("on-negotiation-needed", false, move |_| {
            let webrtc = match webrtc_weak.upgrade() {
                Some(w) => w,
                None => return None,
            };
            let send_signal = send_signal_clone.clone();
            let webrtc_weak = webrtc.downgrade();

            let promise = gst::Promise::with_change_func(
                move |reply| {
                    let webrtc = match webrtc_weak.upgrade() {
                        Some(w) => w,
                        None => return,
                    };
                    let offer = reply
                        .unwrap()
                        .expect("reply is empty")
                        .value("offer")
                        .unwrap()
                        .get::<WebRTCSessionDescription>()
                        .unwrap();

                    webrtc.emit_by_name::<()>(
                        "set-local-description",
                        &[&offer, &None::<gst::Promise>],
                    );

                    let sdp = offer.sdp().as_text().unwrap();
                    println!("[camera] Generated offer: {}", sdp);
                    let msg = json!({ "sdp": { "type": "offer", "sdp": sdp }});
                    send_signal(msg.to_string());
                },
            );

            webrtc.emit_by_name::<()>("create-offer", &[&None::<gst::Structure>, &promise]);
            None
        },
        );

        // Send ICE candidates to browser
        let send_signal_clone = send_signal.clone();

        self.webrtc.connect("on-ice-candidate", false, move |values| {
            let mlineindex = values[1].get::<u32>().unwrap();
            let candidate = values[2].get::<String>().unwrap();

            println!("[camera] Local ICE candidate: {}", candidate);

            let msg = json!({
                "candidate": {
                    "candidate": candidate,
                    "sdpMLineIndex": mlineindex
                }
            });

            send_signal_clone(msg.to_string());

            None
        });

        // Start pipeline
        println!("[camera] pipeline PLAYING");
        self.pipeline.set_state(gst::State::Playing).unwrap();
    }

    // -------------------------
    // 3️⃣ Browser messages
    // -------------------------
    pub fn handle_browser_signal(&self, msg: serde_json::Value) {

        if let Some(sdp) = msg.get("sdp") {

            let sdp_str = sdp["sdp"].as_str().unwrap();

            let sdp = gst_sdp::SDPMessage::parse_buffer(
                sdp_str.as_bytes()
            ).unwrap();

            let answer = WebRTCSessionDescription::new(
                gst_webrtc::WebRTCSDPType::Answer,
                sdp,
            );

            self.webrtc.emit_by_name::<()>(
                "set-remote-description",
                &[&answer, &None::<gst::Promise>],
            );
        }

        if let Some(ice) = msg.get("ice") {

            let candidate = ice["candidate"].as_str().unwrap();
            let mline = ice["sdpMLineIndex"].as_u64().unwrap() as u32;

            self.webrtc.emit_by_name::<()>(
                "add-ice-candidate",
                &[&mline, &candidate],
            );
        }
    }
}
