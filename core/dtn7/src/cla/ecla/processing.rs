use super::{Beacon, Connector, ForwardData, ForwardDataResultPacket, Packet};
use crate::cla::ecla::tcp::TCPConnector;
use crate::cla::ecla::ws::WebsocketConnector;
use crate::cla::ecla::{ConnectorEnum, Error, Registered};
use crate::cla::external::ExternalConvergenceLayer;
use crate::cla::{ConvergenceLayerAgent, TransferResult};
use crate::core::PeerType;
use crate::ipnd::services::ServiceBlock;
use crate::routing::RoutingAgent;
use crate::{cla_add, cla_remove, PeerAddress, RoutingCmd, CONFIG};
use crate::{cla_names, CLAS, DTNCORE};
use crate::{lazy_static, RoutingNotifcation};
use crate::{peers_add, DtnPeer};
use bp7::{Bundle, ByteBuffer};
use log::{debug, error, info, warn};
use std::collections::HashMap;
use std::convert::TryFrom;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::interval;

/// Specifies the maximum length for a name of ECLA modules.
const ECLA_NAME_MAX_LEN: usize = 64;

/// Default seconds to wait for a TransferResult from a module that registered with `transfer_results`.
const DEFAULT_TRANSFER_TIMEOUT_S: u64 = 300;

type ModuleMap = Arc<Mutex<HashMap<String, Module>>>;
type LayerMap = Arc<Mutex<HashMap<String, ConnectorEnum>>>;
/// (module address, bundle id, destination)
type PendingKey = (String, String, String);
/// Transfers waiting for a TransferResult: a sequence number (so a timeout only fails the
/// transfer it was started for) and the reply channel back to the CLA sender task.
type PendingMap = Arc<Mutex<HashMap<PendingKey, (u64, oneshot::Sender<TransferResult>)>>>;

lazy_static! {
    /// Tracks the registered connectors over which clients can connect to dtnd (e.g. WebSocket or TCP).
    static ref CONNECTORS_MAP: LayerMap = LayerMap::new(Mutex::new(HashMap::new()));
    /// Tracks the registered modules that are connected over a connector.
    static ref MODULE_MAP: ModuleMap = ModuleMap::new(Mutex::new(HashMap::new()));
    /// Tracks transfers handed to modules that report transfer results.
    static ref PENDING: PendingMap = PendingMap::new(Mutex::new(HashMap::new()));
}

static NEXT_PENDING: AtomicU64 = AtomicU64::new(0);

/// Represents in which state the Module connection is.
enum ModuleState {
    /// The Module has not signaled his name.
    WaitingForIdent,
    /// The Module has successfully registered and is ready for messages.
    Active,
}

/// Represents the Module. A module holds its connection state, its name (typically the name of the used transmission protocol),
/// the connector over which it's connected and if the optional service discovery via periodically sent beacons is enabled.
struct Module {
    state: ModuleState,
    /// Name of the Module should be the externally implemented CLA name (e.g. BLE, MTCP, LoRa, ...)
    name: String,
    /// Name of the connector which the model is connected through (e.g. WebSocket, TCP, ...)
    connector: String,
    /// Specifies if the Module requested the optional service discovery to be enabled.
    enable_beacon: bool,
    /// Specifies if the Module reports transfer results (see `Register::transfer_results`).
    transfer_results: bool,
    /// How long to wait for a transfer result before treating the transfer as failed.
    transfer_timeout: Duration,
    /// Specifies if the Module wants a ForwardDataResult for each ForwardData (see `Register::forward_acks`).
    forward_acks: bool,
}

/// Generates a beacon packet that contains advertisement information about this dtnd instance.
pub fn generate_beacon() -> Beacon {
    let mut service_block = ServiceBlock::new();
    let mut beacon = Beacon {
        eid: CONFIG.lock().host_eid.clone(),
        addr: "".to_string(),
        service_block: vec![],
    };

    // Get all available clas
    (*CLAS.lock())
        .iter()
        .for_each(|cla| service_block.add_cla(cla.name(), &Some(cla.port())));

    // Get all available services
    DTNCORE
        .lock()
        .service_list
        .iter()
        .for_each(|(tag, service)| {
            let payload = ServiceBlock::build_custom_service(*tag, service.as_str())
                .expect("Error while parsing Service to byte format");
            service_block.add_custom_service(*tag, &payload.1);
        });

    beacon.service_block = serde_cbor::to_vec(&service_block).unwrap();

    beacon
}

/// Periodically advertises its own node to the clients.
async fn announcer() {
    let mut task = interval(crate::CONFIG.lock().announcement_interval);
    loop {
        task.tick().await;

        MODULE_MAP.lock().unwrap().iter().for_each(|(addr, value)| {
            if !value.enable_beacon {
                return;
            }

            if let Some(connector) = CONNECTORS_MAP
                .lock()
                .unwrap()
                .get_mut(value.connector.as_str())
            {
                debug!("Sending Beacon to addr={} ({})", addr, value.connector);
                connector.send_packet(addr, &Packet::Beacon(generate_beacon()));
            }
        });
    }
}

/// Sends a ForwardDataResult to a Module. Takes only the connector lock, so it is safe to call
/// with no lock held.
fn send_forward_result((connector_name, addr, bundle_id): (String, String, String), accepted: bool) {
    if let Some(connector) = CONNECTORS_MAP.lock().unwrap().get_mut(connector_name.as_str()) {
        connector.send_packet(
            addr.as_str(),
            &Packet::ForwardDataResult(ForwardDataResultPacket { bundle_id, accepted }),
        );
    }
}

/// Handles packets from a connector
pub fn handle_packet(connector_name: String, addr: String, packet: Packet) {
    let mut module_map = MODULE_MAP.lock().unwrap();

    // Check if the module exists.
    let mod_opt = module_map.get_mut(&addr);
    if mod_opt.is_none() {
        return;
    }

    // Check if the corresponding layer exists without holding the lock for the whole function.
    {
        let connectors_map = CONNECTORS_MAP.lock().unwrap();
        if connectors_map.get(&connector_name).is_none() {
            return;
        }
    }

    let me = mod_opt.unwrap();
    match me.state {
        // If we are still in WaitingForIdent we only wait for RegisterPackets to register the Module name.
        ModuleState::WaitingForIdent => {
            if let Packet::Register(ident) = packet {
                info!(
                    "Received RegisterPacket from {} ({}): {}",
                    addr, connector_name, ident.name
                );

                let mut connectors_map = CONNECTORS_MAP.lock().unwrap();
                let connector = connectors_map.get_mut(&connector_name).unwrap();

                if ident.name.is_empty() || ident.name.len() > ECLA_NAME_MAX_LEN {
                    error!("Rejected ECLA because name was empty or too long");

                    connector.send_packet(
                        addr.as_str(),
                        &Packet::Error(Error {
                            reason: "invalid name".to_string(),
                        }),
                    );
                    connector.close(addr.as_str());
                } else if !cla_names().contains(&ident.name) {
                    me.name = ident.name;
                    me.state = ModuleState::Active;
                    me.transfer_results = ident.transfer_results;
                    me.forward_acks = ident.forward_acks;
                    me.transfer_timeout = Duration::from_secs(
                        ident.transfer_timeout.unwrap_or(DEFAULT_TRANSFER_TIMEOUT_S),
                    );

                    info!(
                        "Adding CLA '{}' (transfer results: {})",
                        me.name, me.transfer_results
                    );

                    let mut settings: HashMap<String, String> = HashMap::new();
                    settings.insert("name".to_string(), me.name.clone());

                    if let Some(port) = ident.port {
                        settings.insert("port".to_string(), port.to_string());
                    }

                    cla_add(ExternalConvergenceLayer::new(Option::Some(&settings)).into());

                    // Send registered packet
                    let eid = CONFIG.lock().host_eid.clone();
                    let nodeid = CONFIG.lock().nodeid.clone();
                    connector.send_packet(
                        addr.as_str(),
                        &Packet::Registered(Registered { eid, nodeid }),
                    );

                    // Send initial beacon
                    if me.enable_beacon {
                        connector.send_packet(addr.as_str(), &Packet::Beacon(generate_beacon()));
                    }
                } else {
                    error!("Rejected ECLA because '{}' CLA is already present", me.name);

                    connector.send_packet(
                        addr.as_str(),
                        &Packet::Error(Error {
                            reason: "already registered".to_string(),
                        }),
                    );
                    connector.close(addr.as_str());
                }
            }
        }
        // If we are Active we wait for Beacon and ForwardDataPacket
        ModuleState::Active => match packet {
            // We got a new Bundle Packet that needs to be parsed and processed.
            Packet::ForwardData(fwd) => {
                let ack = me.forward_acks.then(|| (connector_name.clone(), addr.clone(), fwd.bundle_id.clone()));
                match Bundle::try_from(fwd.data) {
                    Ok(bndl) => {
                        info!("Received bundle: {} from {}", bndl.id(), me.name);
                        tokio::spawn(async move {
                            let stored = crate::core::processing::receive_store(bndl).await;
                            if let Some(ack) = ack {
                                send_forward_result(ack, stored.is_ok());
                            }
                            match stored {
                                Ok(Some(bp)) => {
                                    if let Err(err) = crate::core::processing::dispatch(bp).await {
                                        warn!("Dispatching failed: {}", err);
                                    }
                                }
                                Ok(None) => {}
                                Err(err) => error!("Failed to process bundle: {}", err),
                            }
                        });
                    }
                    Err(_) => {
                        warn!("Could not parse bundle from {}", me.name);
                        if let Some(ack) = ack {
                            send_forward_result(ack, false);
                        }
                    }
                }
            }
            // We got a new Peer that is advertised through a Beacon Packet. The beacon packet
            // will typically be from the other side of the transmission Protocol that the connected
            // client implements.
            Packet::Beacon(pdp) => {

                let service_block: ServiceBlock =
                    serde_cbor::from_slice(pdp.service_block.as_slice()).unwrap();

                debug!("Received beacon: ecla={} eid={} addr={} service_block={}", me.name, pdp.eid, pdp.addr, service_block);

                peers_add(DtnPeer::new(
                    pdp.eid.clone(),
                    PeerAddress::Generic(pdp.addr),
                    PeerType::Dynamic,
                    None,
                    service_block.clas().clone(),
                    service_block.convert_services(),
                ));

                let cmd_channel = DTNCORE.lock().routing_agent.channel();
                if let Err(err) = cmd_channel.try_send(RoutingCmd::Notify(
                    RoutingNotifcation::EncounteredPeer(pdp.eid),
                )) {
                    error!("Failed to send encountered peer notification: {}", err);
                }
            }
            // The module reports the outcome of a transfer dtnd handed to it.
            Packet::TransferResult(res) => {
                let key = (addr.clone(), res.bundle_id.clone(), res.dst.clone());
                if let Some((_, reply)) = PENDING.lock().unwrap().remove(&key) {
                    info!(
                        "ECLA transfer result for {} to {} via {}: {}",
                        res.bundle_id,
                        res.dst,
                        me.name,
                        if res.success { "success" } else { "failure" }
                    );
                    let _ = reply.send(if res.success {
                        TransferResult::Successful
                    } else {
                        TransferResult::Failure
                    });
                } else {
                    warn!(
                        "ECLA transfer result for unknown or expired transfer {} to {} via {}",
                        res.bundle_id, res.dst, me.name
                    );
                }
            }
            _ => {}
        },
    }
}

/// When a module connects in a connector, this function should be called.
/// It will initialize the information about the new module.
pub fn handle_connect(connector_name: String, from: String) {
    MODULE_MAP.lock().unwrap().insert(
        from,
        Module {
            state: ModuleState::WaitingForIdent,
            name: "".to_string(),
            connector: connector_name,
            enable_beacon: true,
            transfer_results: false,
            transfer_timeout: Duration::from_secs(DEFAULT_TRANSFER_TIMEOUT_S),
            forward_acks: false,
        },
    );
}

/// When a module disconnects in a connector this function should be called. It will remove the
/// client from the internal module registry and remove the CLA if the module was already fully registered.
pub fn handle_disconnect(addr: String) {
    info!("ECLA {} disconnected", addr);

    if let Some(module) = MODULE_MAP.lock().unwrap().get(&addr) {
        if let ModuleState::Active = module.state {
            cla_remove(module.name.clone());
        }
    }

    MODULE_MAP.lock().unwrap().remove(&addr);

    // Transfers still waiting for a result from this module have failed.
    let mut pending = PENDING.lock().unwrap();
    let keys: Vec<PendingKey> = pending.keys().filter(|k| k.0 == addr).cloned().collect();
    if !keys.is_empty() {
        info!(
            "ECLA {} disconnected with {} transfer(s) pending: reporting failure",
            addr,
            keys.len()
        );
    }
    for key in keys {
        if let Some((_, reply)) = pending.remove(&key) {
            let _ = reply.send(TransferResult::Failure);
        }
    }
}

/// Will schedule a submission to a module by name and answer `reply` with the outcome.
///
/// For a module that registered with `transfer_results`, the answer is deferred until the
/// module sends a TransferResult, the module disconnects, or the transfer times out.
/// Otherwise the transfer counts as successful once it is handed to the module.
pub fn scheduled_submission(
    name: String,
    dest: String,
    ready: &ByteBuffer,
    reply: oneshot::Sender<TransferResult>,
) {
    debug!(
            "Scheduled submission External Convergence Layer for Destination with Module '{}' and Target '{}'",
            name, dest
        );

    let mut connectors_map = CONNECTORS_MAP.lock().unwrap();
    let module_map = MODULE_MAP.lock().unwrap();
    for (addr, value) in module_map.iter() {
        if value.name != name {
            continue;
        }
        let Ok(bndl) = Bundle::try_from(ready.as_slice()) else {
            continue;
        };
        let Some(connector) = connectors_map.get_mut(value.connector.as_str()) else {
            continue;
        };
        let bundle_id = bndl.id();
        let packet: Packet = Packet::ForwardData(ForwardData {
            dst: dest.to_string(),
            src: "".to_string(), // Leave blank for now and let the Module set it to a protocol-specific address on its side
            bundle_id: bundle_id.clone(),
            data: ready.to_vec(),
        });

        if !value.transfer_results {
            let result = if connector.send_packet(addr, &packet) {
                TransferResult::Successful
            } else {
                TransferResult::Failure
            };
            let _ = reply.send(result);
            return;
        }

        // Register the pending transfer before sending, so a fast result cannot be missed.
        let seq = NEXT_PENDING.fetch_add(1, Ordering::Relaxed);
        let key: PendingKey = (addr.clone(), bundle_id.clone(), dest.clone());
        if let Some((_, older)) = PENDING
            .lock()
            .unwrap()
            .insert(key.clone(), (seq, reply))
        {
            // Same bundle to the same destination still pending: the older attempt is superseded.
            let _ = older.send(TransferResult::Failure);
        }
        if !connector.send_packet(addr, &packet) {
            if let Some((_, reply)) = PENDING.lock().unwrap().remove(&key) {
                let _ = reply.send(TransferResult::Failure);
            }
            return;
        }
        info!(
            "ECLA transfer of {} to {} via {}: awaiting result (timeout {:?})",
            bundle_id, dest, name, value.transfer_timeout
        );

        let timeout = value.transfer_timeout;
        tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let mut pending = PENDING.lock().unwrap();
            if pending.get(&key).map(|(s, _)| *s) == Some(seq) {
                if let Some((_, reply)) = pending.remove(&key) {
                    info!(
                        "ECLA transfer of {} to {} timed out after {:?}: reporting failure",
                        key.1, key.2, timeout
                    );
                    let _ = reply.send(TransferResult::Failure);
                }
            }
        });
        return;
    }

    // No registered module with this name could take the transfer.
    let _ = reply.send(TransferResult::Failure);
}

/// Adds a connector to the registered connectors.
pub fn add_connector(connector: ConnectorEnum) {
    CONNECTORS_MAP
        .lock()
        .unwrap()
        .insert(connector.name().to_string(), connector);
}

/// Starts the websocket connector by default and the tcp connector when the tcp_port > 0.
pub async fn start_ecla(tcp_port: u16) {
    debug!("Setup External Convergence Layer");

    // Create the websocket connector
    add_connector(WebsocketConnector::new().into());

    // Create the tcp connector
    if tcp_port > 0 {
        let mut tcp_layer = TCPConnector::new(tcp_port);
        tcp_layer.setup().await;
        add_connector(tcp_layer.into());
    }

    tokio::spawn(announcer());
}
