use bp7::{Bundle, EndpointID};
use dtn7::core::application_agent::ApplicationAgent;
use dtn7::core::application_agent::SimpleApplicationAgent;
use dtn7::core::processing::{receive, register_endpoint};
use dtn7::{CONFIG, DTNCORE};
use std::convert::TryFrom;

fn eid(s: &str) -> EndpointID {
    EndpointID::try_from(s.to_string()).unwrap()
}

fn bundle(dst: &EndpointID, seq: u64) -> Bundle {
    let mut b =
        bp7::bundle::new_std_payload_bundle(eid("dtn://sender/"), dst.clone(), b"x".to_vec());
    b.primary.creation_timestamp =
        bp7::CreationTimestamp::with_time_and_seq(bp7::dtn_time_now(), seq);
    b.set_crc(bp7::crc::CRC_32);
    b.calculate_crc();
    b
}

fn fetch(eid: &EndpointID) -> Vec<String> {
    let mut core = DTNCORE.lock();
    let aa = core.get_endpoint_mut(eid).expect("not registered");
    std::iter::from_fn(|| aa.pop()).map(|b| b.id()).collect()
}

/// Forgets what waits in memory for the application, as a restart does.
fn unregister(eid: &EndpointID) {
    DTNCORE
        .lock()
        .unregister_application_agent(SimpleApplicationAgent::with(eid.clone()).into());
}

#[tokio::test]
async fn stored_bundles_reach_an_endpoint_registered_later() {
    CONFIG.lock().host_eid = eid("dtn://node1/");
    let inbox = eid("dtn://node1/inbox");
    let (early, kept) = (bundle(&inbox, 1), bundle(&inbox, 2));

    // arrived before the application registered
    receive(early.clone()).await.unwrap();
    receive(bundle(&eid("dtn://node1/other"), 3)).await.unwrap();
    register_endpoint(inbox.clone()).await;
    assert_eq!(fetch(&inbox), [early.id()]);

    // delivered, but not fetched before the restart
    receive(kept.clone()).await.unwrap();
    unregister(&inbox);
    register_endpoint(inbox.clone()).await;
    register_endpoint(inbox.clone()).await; // a second time changes nothing
    assert_eq!(fetch(&inbox), [kept.id()]);

    // fetched bundles do not come back
    unregister(&inbox);
    register_endpoint(inbox.clone()).await;
    assert!(fetch(&inbox).is_empty());
}
