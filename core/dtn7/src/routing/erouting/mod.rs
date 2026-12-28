use crate::{peers_get_for_node, BundleID, BundlePack, DtnPeer, PeerAddress, RoutingNotifcation};
use anyhow::Context;
use bp7::{Bundle, EndpointID};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

pub mod processing;
pub mod ws_client;

/*

    The External Routing allows implementing routing algorithms externally (e.g. outside the dtn7-rs codebase).
    It works by exposing a realtime JSON API via WebSocket. With the help of the erouting it is possible to easily
    implement new routing algorithms in different languages. All languages that can encode / decode JSON
    and communicate via WebSocket should in theory work.

*/

/// The variant of Packets that can be sent or received. The resulting JSON will have
/// a field called type that encodes the selected variant.
#[derive(Serialize, Deserialize, Clone)]
#[serde(tag = "type")]
pub enum Packet {
    /// Packet that contains information about a bundle that should be sent.
    RequestSenderForBundle(RequestSenderForBundle),
    /// Packet response to a RequestSenderForBundle packet. Contains the original
    /// bundle pack and a list of senders where the packet should be forwarded to.
    ResponseSenderForBundle(ResponseSenderForBundle),
    /// Packet that contains information about an occurred error.
    Error(Error),
    /// If no ResponseSenderForBundle was received in a certain timeframe a
    /// Timeout packet will be emitted.
    Timeout(Timeout),
    /// Packet that signals that the sending failed.
    SendingFailed(SendingFailed),
    /// Packet that signals that the sending succeeded.
    SendingSucceeded(SendingSucceeded),
    /// Packet that signals that a bundle is incoming.
    IncomingBundle(IncomingBundle),
    /// Packet that signals that a bundle is incoming without a previous node.
    IncomingBundleWithoutPreviousNode(IncomingBundleWithoutPreviousNode),
    /// Packet that signals that a new peer was encountered.
    EncounteredPeer(EncounteredPeer),
    /// Packet that signals that a new peer was dropped.
    DroppedPeer(DroppedPeer),
    /// Packet that contains the full initial peer state of dtnd at the point of connection.
    PeerState(PeerState),
    /// Packet that creates a new service in dtnd.
    ServiceState(ServiceState),
    /// Packet that contains the full initial service state of dtnd at the point of connection.
    ServiceAdd(AddService),
    /// Packet that asks whether a received bundle may be accepted.
    RequestBundleCheck(RequestBundleCheck),
    /// Packet response to a RequestBundleCheck packet.
    ResponseBundleCheck(ResponseBundleCheck),
}

impl TryFrom<RoutingNotifcation> for Packet {
    type Error = anyhow::Error;

    /// Fails for notifications about peers without node name or peers that are no
    /// longer known, e.g., because they were removed in the meantime.
    fn try_from(notification: RoutingNotifcation) -> anyhow::Result<Self> {
        let packet = match notification {
            RoutingNotifcation::SendingFailed(bid, cla_sender, refused) => {
                Packet::SendingFailed(SendingFailed {
                    bid,
                    cla_sender,
                    refused,
                })
            }
            RoutingNotifcation::SendingSucceeded(bid, cla_sender) => {
                Packet::SendingSucceeded(SendingSucceeded { bid, cla_sender })
            }
            RoutingNotifcation::IncomingBundle(bndl) => {
                Packet::IncomingBundle(IncomingBundle { bndl })
            }
            RoutingNotifcation::IncomingBundleWithoutPreviousNode(bid, node_name) => {
                Packet::IncomingBundleWithoutPreviousNode(IncomingBundleWithoutPreviousNode {
                    bid,
                    node_name,
                })
            }
            RoutingNotifcation::EncounteredPeer(eid) => Packet::EncounteredPeer(EncounteredPeer {
                name: eid.node().context("encountered peer without node name")?,
                peer: peers_get_for_node(&eid)
                    .with_context(|| format!("encountered peer {} is not known", eid))?,
                eid,
            }),
            RoutingNotifcation::DroppedPeer(eid) => Packet::DroppedPeer(DroppedPeer {
                name: eid.node().context("dropped peer without node name")?,
                eid,
            }),
        };
        Ok(packet)
    }
}

/// Sender is a selected sender for bundle delivery.
#[derive(Serialize, Deserialize, Clone)]
pub struct Sender {
    pub remote: PeerAddress,
    /// If the remote is a IP address and requires a port.
    pub port: Option<u16>,
    pub agent: String,
    pub next_hop: EndpointID,
    /// Extension blocks to set in the copy of the bundle sent to this hop.
    #[serde(default)]
    pub blocks: Vec<BlockUpdate>,
}

/// Content for an extension block of a forwarded bundle. It replaces the data of the
/// bundle's block of this type, or is added as a new block if there is none. The stored
/// bundle is not changed. Block types dtnd processes itself, e.g., the payload, are refused.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct BlockUpdate {
    pub block_type: bp7::CanonicalBlockType,
    pub data: Vec<u8>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct RequestSenderForBundle {
    pub clas: Vec<String>,
    pub bp: BundlePack,
}

/// Asks whether a received bundle may be accepted, before it is stored.
#[derive(Serialize, Deserialize, Clone)]
pub struct RequestBundleCheck {
    /// Identifies the request. The bundle ID does not, as copies of a bundle can arrive
    /// at the same time.
    pub id: u64,
    /// The CBOR encoded bundle
    #[serde(with = "crate::cla::ecla::base64")]
    pub data: Vec<u8>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ResponseBundleCheck {
    pub id: u64,
    pub accept: bool,
    /// If not accepted: the same bundle may be accepted later.
    #[serde(default)]
    pub retry: bool,
    /// If not accepted for good: nothing is wrong with the bundle, but this node's rules forbid it.
    #[serde(default)]
    pub policy: bool,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Error {
    pub reason: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ResponseSenderForBundle {
    pub bp: BundlePack,
    pub clas: Vec<Sender>,
    pub delete_afterwards: bool,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Timeout {
    pub bp: BundlePack,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct SendingFailed {
    pub bid: BundleID,
    pub cla_sender: String,
    /// The TCPCLv4 reason code (RFC 9174, 5.2.4) if the next hop refused the bundle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<u8>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct SendingSucceeded {
    pub bid: BundleID,
    pub cla_sender: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct IncomingBundle {
    pub bndl: Bundle,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct IncomingBundleWithoutPreviousNode {
    pub bid: BundleID,
    pub node_name: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct EncounteredPeer {
    pub name: String,
    pub eid: EndpointID,
    pub peer: DtnPeer,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct DroppedPeer {
    pub name: String,
    pub eid: EndpointID,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct PeerState {
    pub peers: BTreeMap<String, DtnPeer>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct AddService {
    pub tag: u8,
    pub service: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ServiceState {
    pub service_list: HashMap<u8, String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::TryFrom;

    #[test]
    fn sender_blocks_are_optional() {
        let json = r#"{"remote":{"Generic":"n2"},"port":0,"agent":"x","next_hop":[1,"//n2/"]"#;
        let old: Sender = serde_json::from_str(&format!("{json}}}")).unwrap();
        assert!(old.blocks.is_empty());
        let new: Sender = serde_json::from_str(&format!(
            r#"{json},"blocks":[{{"block_type":192,"data":[1,255]}}]}}"#
        ))
        .unwrap();
        assert_eq!(
            new.blocks,
            [BlockUpdate {
                block_type: 192,
                data: vec![1, 255]
            }]
        );
    }

    #[test]
    fn notifications_about_unknown_peers_are_not_converted() {
        let eid = EndpointID::try_from("dtn://erouting-unknown-peer/".to_string()).unwrap();
        assert!(Packet::try_from(RoutingNotifcation::EncounteredPeer(eid.clone())).is_err());
        assert!(Packet::try_from(RoutingNotifcation::DroppedPeer(eid)).is_ok());
        assert!(Packet::try_from(RoutingNotifcation::DroppedPeer(EndpointID::none())).is_err());
    }
}
