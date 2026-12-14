//! Modbus TCP client nodes for EdgeLinkd.
//!
//! Implements the TCP subset of `node-red-contrib-modbus` v5:
//!
//! * `modbus-client` — shared configuration/connection node (plain Modbus TCP only),
//! * `modbus-getter` — on-demand FC1/2/3/4 reads,
//! * `modbus-write`  — FC5/6/15/16 writes,
//! * `modbus-response` — status display for read/write results.
//!
//! Serial/RTU/ASCII transports, the `modbus-io-config` mapping, the flex/dynamic node
//! family, the polling `modbus-read` node, the Modbus server and the queue-inspection nodes
//! are deliberately out of scope; configurations that need them fail deployment with
//! `EdgelinkError::NotSupported` instead of silently doing something else.

pub mod client;
pub mod common;
pub mod getter;
pub mod protocol;
pub mod response;
pub mod write;

inventory::submit! {
    edgelink_core::web::StaticNodeLocale {
        namespace: "modbus-contrib",
        relative_path: "node-red-contrib-modbus/modbus-contrib.json",
    }
}
