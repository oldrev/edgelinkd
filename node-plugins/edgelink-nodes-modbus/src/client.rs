//! The `modbus-client` configuration node: one shared, serialized Modbus TCP connection.
//!
//! Upstream `node-red-contrib-modbus` supports TCP, RTU-over-TCP, ASCII-over-TCP and serial
//! transports, plus a queue/logging state machine. EdgeLinkd implements the plain Modbus TCP
//! client that the same flows use; every other transport is rejected while the configuration
//! node is built, and `bufferCommands=false` (parallel, unqueued requests) is rejected as well.
//! Requests are always serialized on the shared connection, which is what the upstream default
//! (`bufferCommands=true`) does.

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

use edgelink_core::runtime::context::*;
use edgelink_core::runtime::engine::Engine;
use edgelink_core::runtime::model::json::RedGlobalNodeConfig;
use edgelink_core::runtime::model::*;
use edgelink_core::runtime::nodes::*;
use edgelink_core::{EdgelinkError, Result};
use edgelink_macro::*;

use crate::common::{json_u16, json_u64};
use crate::protocol::{self, Request, Response, ResponseData};

const DEFAULT_TCP_HOST: &str = "127.0.0.1";
const DEFAULT_TCP_PORT: u16 = 502;
const DEFAULT_CLIENT_TIMEOUT_MS: u64 = 1000;
const DEFAULT_RECONNECT_TIMEOUT_MS: u64 = 2000;
const DEFAULT_COMMAND_DELAY_MS: u64 = 1;

/// Raw JSON of a `modbus-client` configuration node.
#[derive(Debug, Clone, Deserialize)]
pub struct ClientConfig {
    #[serde(default = "default_clienttype", rename = "clienttype")]
    clienttype: String,

    #[serde(default = "default_tcp_host", rename = "tcpHost")]
    tcp_host: String,

    #[serde(default = "default_tcp_port", rename = "tcpPort")]
    tcp_port: Value,

    #[serde(default = "default_tcp_type", rename = "tcpType")]
    tcp_type: String,

    #[serde(default, rename = "unit_id")]
    unit_id: Option<Value>,

    #[serde(default, rename = "clientTimeout")]
    client_timeout: Option<Value>,

    #[serde(default, rename = "reconnectTimeout")]
    reconnect_timeout: Option<Value>,

    #[serde(default = "default_true", rename = "reconnectOnTimeout")]
    reconnect_on_timeout: bool,

    #[serde(default = "default_true", rename = "bufferCommands")]
    buffer_commands: bool,

    #[serde(default, rename = "commandDelay")]
    command_delay: Option<Value>,
}

fn default_clienttype() -> String {
    "tcp".to_owned()
}

fn default_tcp_host() -> String {
    DEFAULT_TCP_HOST.to_owned()
}

fn default_tcp_port() -> Value {
    Value::from(DEFAULT_TCP_PORT)
}

fn default_tcp_type() -> String {
    "DEFAULT".to_owned()
}

fn default_true() -> bool {
    true
}

/// The validated settings of a `modbus-client` node.
#[derive(Debug, Clone)]
pub struct ClientSettings {
    pub host: String,
    pub port: u16,
    pub default_unit_id: u8,
    pub client_timeout: Duration,
    pub reconnect_timeout: Duration,
    pub command_delay: Duration,
    pub reconnect_on_timeout: bool,
}

impl ClientSettings {
    fn from_config(config: &ClientConfig) -> Result<Self> {
        let clienttype = config.clienttype.trim().to_ascii_lowercase();
        if clienttype != "tcp" {
            return Err(EdgelinkError::NotSupported(format!(
                "modbus-client: only the Modbus TCP transport is supported (clienttype='{}'); \
                 serial, RTU-over-TCP and ASCII transports are out of scope",
                config.clienttype
            ))
            .into());
        }
        if !config.tcp_type.eq_ignore_ascii_case("DEFAULT") {
            return Err(EdgelinkError::NotSupported(format!(
                "modbus-client: tcpType='{}' is not supported; only plain Modbus TCP (tcpType='DEFAULT') is implemented",
                config.tcp_type
            ))
            .into());
        }
        if !config.buffer_commands {
            return Err(EdgelinkError::NotSupported(
                "modbus-client: bufferCommands=false (parallel, unqueued requests) is not supported; \
                 requests are always serialized on the shared connection"
                    .to_owned(),
            )
            .into());
        }

        let port = json_u64(&config.tcp_port, "tcpPort")?;
        if port == 0 || port > u16::MAX as u64 {
            return Err(EdgelinkError::InvalidOperation(format!("modbus-client: tcpPort out of range: {port}")).into());
        }

        let default_unit_id = match &config.unit_id {
            None => 0,
            Some(value) if value.as_str().is_some_and(|text| text.trim().is_empty()) => 0,
            Some(value) => {
                let unit_id = json_u16(value, "unit_id")?;
                if unit_id > 255 {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "modbus-client: wrong unit-id (0..255): {unit_id}"
                    ))
                    .into());
                }
                unit_id as u8
            }
        };

        Ok(Self {
            host: config.tcp_host.trim().to_owned(),
            port: port as u16,
            default_unit_id,
            client_timeout: read_millis(config.client_timeout.as_ref(), "clientTimeout", DEFAULT_CLIENT_TIMEOUT_MS)?,
            reconnect_timeout: read_millis(
                config.reconnect_timeout.as_ref(),
                "reconnectTimeout",
                DEFAULT_RECONNECT_TIMEOUT_MS,
            )?,
            command_delay: read_millis(config.command_delay.as_ref(), "commandDelay", DEFAULT_COMMAND_DELAY_MS)?,
            reconnect_on_timeout: config.reconnect_on_timeout,
        })
    }

    fn address(&self) -> String {
        if self.host.is_empty() {
            format!("{}:{}", DEFAULT_TCP_HOST, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn read_millis(value: Option<&Value>, name: &str, default: u64) -> Result<Duration> {
    match value {
        None => Ok(Duration::from_millis(default)),
        Some(value) if value.as_str().is_some_and(|text| text.trim().is_empty()) => Ok(Duration::from_millis(default)),
        Some(value) => {
            let millis = json_u64(value, name)?;
            if millis == 0 {
                return Ok(Duration::from_millis(default));
            }
            Ok(Duration::from_millis(millis))
        }
    }
}

#[derive(Debug, Default)]
struct Connection {
    stream: Option<TcpStream>,
    /// Bytes read from `stream` that do not form a complete frame yet. It belongs to the
    /// connection rather than to one request, so a timeout part-way through a response loses
    /// nothing: the next request finishes reading that frame and discards it as stale.
    read_buffer: Vec<u8>,
    last_failure: Option<(Instant, String)>,
}

impl Connection {
    fn disconnect(&mut self) {
        self.stream = None;
        self.read_buffer.clear();
    }
}

/// The `modbus-client` configuration node.
#[derive(Debug)]
#[global_node("modbus-client", red_name = "modbus", module = "node-red-contrib-modbus", version = "5.62.1")]
pub struct ModbusClientNode {
    base: BaseGlobalNodeState,
    settings: ClientSettings,
    connection: Mutex<Connection>,
    transaction_id: AtomicU16,
}

impl ModbusClientNode {
    fn build(
        engine: &Engine,
        config: &RedGlobalNodeConfig,
        _options: Option<&config::Config>,
    ) -> Result<Box<dyn GlobalNodeBehavior>> {
        let raw_config = ClientConfig::deserialize(&config.rest)?;
        let settings = ClientSettings::from_config(&raw_config)?;
        let state = BaseGlobalNodeState {
            id: config.id,
            name: config.name.clone(),
            type_str: "modbus-client",
            ordering: config.ordering,
            disabled: config.disabled,
            context: engine.get_context_manager().new_context(engine.context(), config.id.to_string()),
        };
        Ok(Box::new(Self {
            base: state,
            settings,
            connection: Mutex::new(Connection::default()),
            transaction_id: AtomicU16::new(1),
        }))
    }

    /// Downcast a configured global node to the Modbus client, if it is one.
    pub fn from_global(node: &Arc<dyn GlobalNodeBehavior>) -> Option<&Self> {
        node.as_any().downcast_ref::<ModbusClientNode>()
    }

    pub fn default_unit_id(&self) -> u8 {
        self.settings.default_unit_id
    }

    /// Execute one request on the shared connection. Requests are serialized.
    pub async fn execute(&self, unit_id: u8, request: &Request) -> Result<Response> {
        let pdu = request.to_pdu()?;
        let mut guard = self.connection.lock().await;

        let transaction_id = self.next_transaction_id();
        let frame = protocol::build_frame(transaction_id, unit_id, &pdu);

        self.ensure_connected(&mut guard).await?;
        let connection = &mut *guard;
        let stream = connection.stream.as_mut().expect("ensure_connected leaves a stream");
        let read_buffer = &mut connection.read_buffer;

        // `write_all` is not cancel safe: a timeout part-way through it leaves half a request on
        // the wire, and the connection cannot be reused after that.
        let mut request_sent = false;
        let result = {
            let exchange = async {
                stream.write_all(&frame).await?;
                stream.flush().await?;
                request_sent = true;
                loop {
                    let (response_transaction_id, response_unit_id, pdu) =
                        protocol::read_frame(stream, read_buffer).await?;
                    if response_transaction_id != transaction_id {
                        // A late answer to an earlier request that timed out: drop it and keep
                        // waiting for ours, as modbus-serial does.
                        log::debug!(
                            "modbus-client: discarding stale response (transaction id {response_transaction_id}, \
                             waiting for {transaction_id})"
                        );
                        continue;
                    }
                    return Ok::<_, anyhow::Error>((response_unit_id, pdu));
                }
            };
            tokio::time::timeout(self.settings.client_timeout, exchange).await
        };

        match result {
            Ok(Ok((response_unit_id, pdu))) => {
                // Unit ids 0 and 255 are the "whoever is at this address" ids of Modbus TCP;
                // devices commonly answer them with their own unit id.
                if response_unit_id != unit_id && unit_id != 0 && unit_id != 255 {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "Modbus response unit id {response_unit_id} does not match request {unit_id}"
                    ))
                    .into());
                }
                let data = request.parse_response(&pdu)?;
                tokio::time::sleep(self.settings.command_delay).await;
                Ok(Response { function: request.function(), data, pdu })
            }
            Ok(Err(error)) => {
                guard.disconnect();
                guard.last_failure = Some((Instant::now(), error.to_string()));
                Err(EdgelinkError::InvalidOperation(format!("Modbus client connection error: {error}")).into())
            }
            Err(_) => {
                if !request_sent {
                    guard.disconnect();
                } else if unit_id == 0 && !request.function().is_read() {
                    // Unit id 0 is the Modbus broadcast address, where no answer is a valid
                    // outcome. Upstream waits for an answer like for any other write and
                    // fabricates the echo only when none arrives; the silence says nothing
                    // about the connection, so it is kept whatever `reconnectOnTimeout` says.
                    tokio::time::sleep(self.settings.command_delay).await;
                    return Ok(Response {
                        function: request.function(),
                        data: fabricated_write_data(request),
                        pdu: Vec::new(),
                    });
                } else if self.settings.reconnect_on_timeout {
                    guard.disconnect();
                }
                Err(EdgelinkError::Timeout.into())
            }
        }
    }

    async fn ensure_connected(&self, connection: &mut Connection) -> Result<()> {
        if connection.stream.is_none() {
            if let Some((failed_at, message)) = &connection.last_failure
                && failed_at.elapsed() < self.settings.reconnect_timeout
            {
                return Err(EdgelinkError::InvalidOperation(format!(
                    "Modbus client is not connected (retrying after {} ms): {message}",
                    self.settings.reconnect_timeout.as_millis()
                ))
                .into());
            }
            let address = self.settings.address();
            log::debug!("modbus-client: connecting to {address}");
            match tokio::time::timeout(self.settings.client_timeout, TcpStream::connect(&address)).await {
                Ok(Ok(stream)) => {
                    connection.stream = Some(stream);
                    connection.read_buffer.clear();
                    connection.last_failure = None;
                }
                Ok(Err(error)) => {
                    let message = format!("connect to {address} failed: {error}");
                    connection.last_failure = Some((Instant::now(), message.clone()));
                    return Err(EdgelinkError::InvalidOperation(format!("Modbus client {message}")).into());
                }
                Err(_) => {
                    let message = format!("connect to {address} timed out");
                    connection.last_failure = Some((Instant::now(), message.clone()));
                    return Err(EdgelinkError::Timeout.into());
                }
            }
        }
        Ok(())
    }

    fn next_transaction_id(&self) -> u16 {
        self.transaction_id.fetch_add(1, Ordering::Relaxed)
    }
}

impl GlobalNodeBehavior for ModbusClientNode {
    fn get_base(&self) -> &BaseGlobalNodeState {
        &self.base
    }
}

fn fabricated_write_data(request: &Request) -> ResponseData {
    match request {
        Request::WriteSingleCoil { address, value } => {
            ResponseData::Registers(vec![*address, if *value { 0xFF00 } else { 0 }])
        }
        Request::WriteSingleRegister { address, value } => ResponseData::Registers(vec![*address, *value]),
        Request::WriteMultipleCoils { address, .. } | Request::WriteMultipleRegisters { address, .. } => {
            ResponseData::Registers(vec![*address, request.quantity()])
        }
        Request::Read { .. } => ResponseData::Registers(Vec::new()),
    }
}
