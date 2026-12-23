//! Runs two dtnd processes, the receiving one with `--check-received-bundles`, and this test
//! as its external router.

use base64::prelude::*;
use bp7::{Bundle, EndpointID};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Node {
    child: Child,
    web: u16,
    dir: tempfile::TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    fn start(name: &str, args: &[&str]) -> Node {
        let web = free_port();
        let dir = tempfile::tempdir().unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_dtnd"))
            .args(["-n", name, "-w", &web.to_string(), "--disable_nd"])
            .args(["-j", "1s", "-W", dir.path().to_str().unwrap()])
            .args(args)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.path().join("log")).unwrap())
            .spawn()
            .unwrap();
        let node = Node { child, web, dir };
        wait_until("dtnd answers", || {
            attohttpc::get(node.url("/status/nodeid")).send().is_ok()
        });
        node
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{}", self.web, path)
    }

    fn post(&self, path: &str, body: &[u8]) {
        let res = attohttpc::post(self.url(path)).bytes(body).send().unwrap();
        assert!(res.is_success(), "{path}: {}", res.status());
    }

    fn logged(&self, text: &str) -> bool {
        let log = std::fs::read(self.dir.path().join("log")).unwrap();
        String::from_utf8_lossy(&log).contains(text)
    }

    fn bundles(&self) -> Vec<String> {
        let res = attohttpc::get(self.url("/status/bundles")).send().unwrap();
        serde_json::from_str(&res.text().unwrap()).unwrap()
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn wait_until(what: &str, cond: impl Fn() -> bool) {
    let start = Instant::now();
    while !cond() {
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "not seen: {what}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn bundle(src: &str, dst: &str) -> Bundle {
    let mut bundle = bp7::bundle::new_std_payload_bundle(
        EndpointID::try_from(src).unwrap(),
        EndpointID::try_from(dst).unwrap(),
        b"check".to_vec(),
    );
    bundle.set_crc(bp7::crc::CRC_32);
    bundle.calculate_crc();
    bundle
}

/// Hands a bundle to dtnd as an ECLA module and returns whether dtnd accepted it.
async fn forward_from_module(node: &Node, bundle: &mut Bundle) -> bool {
    let url = format!("ws://127.0.0.1:{}/ws/ecla", node.web);
    let (mut ws, _) = connect_async(url).await.unwrap();
    let register = json!({
        "type": "Register", "name": "test", "enable_beacon": false, "forward_acks": true,
    });
    ws.send(Message::Text(register.to_string())).await.unwrap();
    let mut sent = false;
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("no answer from dtnd")
            .unwrap()
            .unwrap();
        let Ok(packet) = serde_json::from_str::<Value>(msg.to_text().unwrap()) else {
            continue;
        };
        if packet["type"] == "Registered" && !sent {
            sent = true;
            let forward = json!({
                "type": "ForwardData", "src": "peer", "dst": "", "bundle_id": "token",
                "data": BASE64_STANDARD.encode(bundle.to_cbor()),
            });
            ws.send(Message::Text(forward.to_string())).await.unwrap();
        } else if packet["type"] == "ForwardDataResult" {
            assert_eq!(packet["bundle_id"], "token");
            return packet["accepted"].as_bool().unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn received_bundles_need_the_routers_consent() {
    let tcp = free_port();
    let receiver = Node::start(
        "receiver",
        &[
            "--check-received-bundles",
            "--ecla",
            "-r",
            "external",
            "-C",
            &format!("tcp:port={tcp}"),
        ],
    );
    let sender = Node::start(
        "sender",
        &[
            "-r",
            "epidemic",
            "-C",
            &format!("tcp:port={}", free_port()),
            "-s",
            &format!("tcp://127.0.0.1:{tcp}/receiver"),
        ],
    );

    // no router connected: refused on every way in
    let mut forged = bundle("dtn://receiver/app", "dtn://receiver/inbox");
    receiver.post("/push", &forged.to_cbor());
    assert!(!forward_from_module(&receiver, &mut forged).await);
    assert!(receiver.bundles().is_empty());

    // over TCPCL with a reason that does not advise against a retry
    sender.post("/send?dst=dtn://receiver/inbox", b"small");
    wait_until("refusal without a router", || receiver.logged("(Unknown)"));
    assert!(!receiver.logged("(NotAcceptable)"));

    let url = format!("ws://127.0.0.1:{}/ws/erouting", receiver.web);
    let (mut router, _) = connect_async(url).await.unwrap();
    let accept = Arc::new(AtomicBool::new(false));
    let asked: Arc<Mutex<Vec<String>>> = Arc::default();
    let (router_accept, router_asked) = (accept.clone(), asked.clone());
    tokio::spawn(async move {
        while let Some(Ok(msg)) = router.next().await {
            let Ok(packet) = serde_json::from_str::<Value>(msg.to_text().unwrap()) else {
                continue;
            };
            if packet["type"] != "RequestBundleCheck" {
                continue;
            }
            let data = BASE64_STANDARD
                .decode(packet["data"].as_str().unwrap())
                .unwrap();
            let id = Bundle::try_from(data).unwrap().id();
            router_asked.lock().unwrap().push(id);
            let answer = json!({
                "type": "ResponseBundleCheck", "id": packet["id"],
                "accept": router_accept.load(Ordering::SeqCst),
            });
            router
                .send(Message::Text(answer.to_string()))
                .await
                .unwrap();
        }
    });
    let times_asked = |id: &String| asked.lock().unwrap().iter().filter(|i| *i == id).count();

    // a single segment (sent above) and several segments over TCPCL
    sender.post("/send?dst=dtn://receiver/inbox", &vec![7; 200_000]);
    wait_until("both bundles created", || sender.bundles().len() == 2);
    let sent = sender.bundles();

    // The sender only offers a bundle again if it was told that the transfer failed.
    wait_until("refused bundles are offered again", || {
        sent.iter().all(|id| times_asked(id) >= 2)
    });
    assert!(receiver.logged("(NotAcceptable)"));
    receiver.post("/push", &forged.to_cbor());
    assert!(!forward_from_module(&receiver, &mut forged).await);
    assert_eq!(times_asked(&forged.id()), 2);
    assert!(receiver.bundles().is_empty());
    assert_eq!(sender.bundles().len(), 2);

    // earlier refusals do not keep a bundle from being accepted
    accept.store(true, Ordering::SeqCst);
    assert!(forward_from_module(&receiver, &mut forged).await);
    wait_until("accepted bundles arrive", || {
        sent.iter().all(|id| receiver.bundles().contains(id))
    });
    assert!(receiver.bundles().contains(&forged.id()));

    // accepted transfers were acknowledged, so they are not repeated
    let count: Vec<usize> = sent.iter().map(times_asked).collect();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(count, sent.iter().map(times_asked).collect::<Vec<_>>());
}

/// Connects to a node as its external router.
async fn router(node: &Node) -> Socket {
    let url = format!("ws://127.0.0.1:{}/ws/erouting", node.web);
    connect_async(url).await.unwrap().0
}

/// The next packet of this type.
async fn packet(ws: &mut Socket, kind: &str) -> Value {
    let wait = async {
        loop {
            let msg = ws.next().await.unwrap().unwrap();
            match serde_json::from_str::<Value>(msg.to_text().unwrap()) {
                Ok(packet) if packet["type"] == kind => return packet,
                _ => {}
            }
        }
    };
    let packet = tokio::time::timeout(Duration::from_secs(10), wait).await;
    packet.unwrap_or_else(|_| panic!("no {kind}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn sending_router_learns_why_a_bundle_was_refused() {
    let tcp = free_port();
    let receiver_cla = format!("tcp:port={tcp}");
    let sender_cla = format!("tcp:port={}", free_port());
    let mut args = vec!["--check-received-bundles", "-r", "external", "-C"];
    args.push(&receiver_cla);
    let receiver = Node::start("receiver", &args);
    let sender = Node::start("sender", &["-r", "external", "-C", &sender_cla]);
    let (mut to, mut from) = (router(&receiver).await, router(&sender).await);

    sender.post("/send?dst=dtn://receiver/inbox", b"small");
    let answers = [
        (json!({"accept": false}), Some(4)),
        (json!({"accept": false, "retry": true}), Some(0)),
        (json!({"accept": true}), None),
    ];
    for (mut answer, refused) in answers {
        let offer = packet(&mut from, "RequestSenderForBundle").await;
        let hop = json!({
            "type": "ResponseSenderForBundle", "bp": offer["bp"], "delete_afterwards": true,
            "clas": [{
                "remote": {"Ip": "127.0.0.1"}, "port": tcp, "agent": "tcp",
                "next_hop": serde_json::to_value(EndpointID::try_from("dtn://receiver/").unwrap()).unwrap(),
            }],
        });
        from.send(Message::Text(hop.to_string())).await.unwrap();
        answer["type"] = "ResponseBundleCheck".into();
        answer["id"] = packet(&mut to, "RequestBundleCheck").await["id"].clone();
        to.send(Message::Text(answer.to_string())).await.unwrap();
        match refused {
            Some(reason) => {
                let failed = packet(&mut from, "SendingFailed").await;
                assert_eq!(failed["refused"], reason);
            }
            None => drop(packet(&mut from, "SendingSucceeded").await),
        }
    }

    // a peer that cannot be reached did not refuse anything
    drop(receiver);
    sender.post("/send?dst=dtn://receiver/inbox", b"lost");
    let offer = packet(&mut from, "RequestSenderForBundle").await;
    let hop = json!({
        "type": "ResponseSenderForBundle", "bp": offer["bp"], "delete_afterwards": true,
        "clas": [{
            "remote": {"Ip": "127.0.0.1"}, "port": free_port(), "agent": "tcp",
            "next_hop": serde_json::to_value(EndpointID::try_from("dtn://receiver/").unwrap()).unwrap(),
        }],
    });
    from.send(Message::Text(hop.to_string())).await.unwrap();
    let failed = packet(&mut from, "SendingFailed").await;
    assert_eq!(failed.get("refused"), None);
}
