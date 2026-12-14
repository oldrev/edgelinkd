//! `modbus-write`: FC5/6/15/16 writes, one request per input message.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use smallvec::smallvec;
use tokio_util::sync::CancellationToken;

use edgelink_core::runtime::context::*;
use edgelink_core::runtime::flow::Flow;
use edgelink_core::runtime::model::json::RedFlowNodeConfig;
use edgelink_core::runtime::model::*;
use edgelink_core::runtime::nodes::*;
use edgelink_core::{EdgelinkError, Result};
use edgelink_macro::*;

use crate::client::ModbusClientNode;
use crate::common::*;
use crate::protocol::{FunctionCode, Request, Response};

#[derive(Debug, Clone, Deserialize)]
struct WriteConfig {
    #[serde(
        default,
        deserialize_with = "edgelink_core::runtime::model::json::deser::deser_red_optional_id",
        rename = "server"
    )]
    server: Option<ElementId>,

    #[serde(default, rename = "unitid")]
    unitid: Option<Value>,

    #[serde(rename = "dataType", default)]
    data_type: String,

    #[serde(default)]
    adr: Value,

    #[serde(default)]
    quantity: Value,

    #[serde(default, rename = "keepMsgProperties")]
    keep_msg_properties: bool,

    #[serde(default, rename = "emptyMsgOnFail")]
    empty_msg_on_fail: bool,

    #[serde(default, rename = "delayOnStart")]
    delay_on_start: bool,

    #[serde(default, rename = "startDelayTime")]
    start_delay_time: Value,

    #[serde(default, rename = "showStatusActivities")]
    show_status_activities: bool,

    #[serde(default, rename = "showErrors")]
    show_errors: bool,

    #[serde(default, rename = "showWarnings")]
    show_warnings: bool,
}

fn function_code(data_type: &str) -> Option<FunctionCode> {
    match data_type {
        "Coil" => Some(FunctionCode::WriteSingleCoil),
        "HoldingRegister" => Some(FunctionCode::WriteSingleRegister),
        "MCoils" => Some(FunctionCode::WriteMultipleCoils),
        "MHoldingRegisters" => Some(FunctionCode::WriteMultipleRegisters),
        _ => None,
    }
}

#[derive(Debug)]
enum WriteValues {
    SingleCoil(bool),
    SingleRegister(u16),
    Coils(Vec<bool>),
    Registers(Vec<u16>),
}

impl WriteValues {
    fn into_request(self, address: u16, quantity: u16) -> Result<Request> {
        Ok(match self {
            WriteValues::SingleCoil(value) => Request::WriteSingleCoil { address, value },
            WriteValues::SingleRegister(value) => Request::WriteSingleRegister { address, value },
            WriteValues::Coils(values) => {
                if values.len() as u16 != quantity {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "Quantity should be less or equal to coil payload array length: {} Addr: {} Q: {}",
                        values.len(),
                        address,
                        quantity
                    ))
                    .into());
                }
                Request::WriteMultipleCoils { address, values }
            }
            WriteValues::Registers(values) => {
                if values.len() as u16 != quantity {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "Quantity should be less or equal to register payload array length: {} Addr: {} Q: {}",
                        values.len(),
                        address,
                        quantity
                    ))
                    .into());
                }
                Request::WriteMultipleRegisters { address, values }
            }
        })
    }
}

#[derive(Debug)]
#[flow_node("modbus-write", red_name = "modbus", module = "node-red-contrib-modbus", version = "5.62.1")]
struct ModbusWriteNode {
    base: BaseFlowNodeState,
    config: WriteConfig,
    client_id: ElementId,
    function: FunctionCode,
    address: u16,
    quantity: u16,
    unit_id: Option<u8>,
    start_delay: Option<Duration>,
}

impl ModbusWriteNode {
    fn build(
        _flow: &Flow,
        base_node: BaseFlowNodeState,
        config: &RedFlowNodeConfig,
        _options: Option<&config::Config>,
    ) -> Result<Box<dyn FlowNodeBehavior>> {
        let write_config = WriteConfig::deserialize(&config.rest)?;
        let client_id = write_config.server.ok_or_else(|| {
            EdgelinkError::InvalidOperation("modbus-write: no modbus-client configuration is selected".to_owned())
        })?;
        let function = function_code(&write_config.data_type).ok_or_else(|| {
            EdgelinkError::InvalidOperation(format!(
                "modbus-write: unknown dataType '{}' (expected Coil, HoldingRegister, MCoils or MHoldingRegisters)",
                write_config.data_type
            ))
        })?;
        let address = parse_address(&write_config.adr)?;
        // FC5/FC6 write exactly one value and upstream never validates `quantity` for them
        // (the field is echoed, not used), so an empty quantity must not block deployment.
        let quantity = match function {
            FunctionCode::WriteSingleCoil | FunctionCode::WriteSingleRegister => {
                parse_quantity(function, &write_config.quantity).unwrap_or(1)
            }
            _ => parse_quantity(function, &write_config.quantity)?,
        };
        let unit_id = match write_config.unitid.as_ref() {
            None => None,
            Some(value) if value.as_str().is_some_and(|text| text.trim().is_empty()) => None,
            Some(value) => {
                let unit_id = json_u16(value, "unitid")?;
                if unit_id > 255 {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "modbus-write: wrong unit-id (0..255): {unit_id}"
                    ))
                    .into());
                }
                Some(unit_id as u8)
            }
        };
        let start_delay = start_delay(write_config.delay_on_start, &write_config.start_delay_time)?;

        Ok(Box::new(Self {
            base: base_node,
            config: write_config,
            client_id,
            function,
            address,
            quantity,
            unit_id,
            start_delay,
        }))
    }

    async fn report_activity(&self, status: StatusObject, cancel: &CancellationToken) {
        if self.config.show_status_activities {
            self.report_status(status, cancel.clone()).await;
        }
    }

    async fn handle_message(
        &self,
        msg: MsgHandle,
        ready_at: Option<std::time::Instant>,
        cancel: CancellationToken,
    ) -> Result<()> {
        if ready_at.is_some_and(|at| Instant::now() < at) {
            return Ok(());
        }

        let input = {
            let guard = msg.read().await;
            if guard.get("payload").is_none() {
                return Ok(());
            }
            guard.clone()
        };

        let client_global =
            self.engine().and_then(|engine| engine.find_global_node_by_id(&self.client_id)).ok_or_else(|| {
                EdgelinkError::InvalidOperation(format!(
                    "modbus-write: modbus-client configuration {} was not found",
                    self.client_id
                ))
            })?;
        let client = ModbusClientNode::from_global(&client_global).ok_or_else(|| {
            EdgelinkError::InvalidOperation(format!(
                "modbus-write: node {} is not a modbus-client configuration",
                self.client_id
            ))
        })?;

        let unit_id = self.unit_id.unwrap_or_else(|| client.default_unit_id());
        let message_id = new_message_id();
        let topic = topic_of(&input, self.id());
        let value = payload_value(&input);
        let request_payload = object(vec![
            ("value", value.clone()),
            ("unitid", Variant::from(unit_id as i64)),
            ("fc", Variant::from(self.function.as_u8() as i64)),
            ("address", Variant::from(self.config.adr.clone())),
            ("quantity", Variant::from(self.config.quantity.clone())),
            ("messageId", Variant::from(message_id.as_str())),
        ]);

        let request = match build_values(self.function, &value) {
            Ok(values) => values.into_request(self.address, self.quantity),
            Err(error) => Err(error),
        };

        self.report_activity(activity_status("writing"), &cancel).await;
        let result = match request {
            Ok(request) => client.execute(unit_id, &request).await,
            Err(error) => Err(error),
        };

        match result {
            Ok(response) => {
                self.report_activity(activity_status("write done"), &cancel).await;
                self.emit_response(&input, topic, &message_id, request_payload, &response, cancel).await
            }
            Err(error) => self.handle_error(&input, error, cancel).await,
        }
    }

    async fn emit_response(
        &self,
        input: &Msg,
        topic: Variant,
        message_id: &str,
        request_payload: Variant,
        response: &Response,
        cancel: CancellationToken,
    ) -> Result<()> {
        let messages =
            build_write_messages(input, self.config.keep_msg_properties, topic, message_id, request_payload, response);
        self.fan_out_many(
            smallvec![
                Envelope { port: 0, msg: MsgHandle::new(messages.primary) },
                Envelope { port: 1, msg: MsgHandle::new(messages.raw) },
            ],
            cancel,
        )
        .await
    }

    async fn handle_error(&self, input: &Msg, error: anyhow::Error, cancel: CancellationToken) -> Result<()> {
        let status = error_status(&error);
        let text = status_text(&status);
        self.report_activity(status, &cancel).await;

        if self.config.empty_msg_on_fail {
            let failure = build_empty_failure_message(input, self.config.keep_msg_properties, &error, &text);
            let msg = MsgHandle::new(failure);
            self.fan_out_many(
                smallvec![Envelope { port: 0, msg: msg.clone() }, Envelope { port: 1, msg }],
                cancel.clone(),
            )
            .await?;
        }

        if self.config.show_errors {
            return Err(error);
        }
        if self.config.show_warnings {
            log::warn!("modbus-write: {error}");
        }
        Ok(())
    }
}

fn build_values(function: FunctionCode, value: &Variant) -> Result<WriteValues> {
    match function {
        FunctionCode::WriteSingleCoil => Ok(WriteValues::SingleCoil(truthy(&http_value(value)))),
        FunctionCode::WriteSingleRegister => {
            Ok(WriteValues::SingleRegister(to_register(&http_value(value)).map_err(|_| {
                EdgelinkError::InvalidOperation(format!(
                    "Modbus write value is not a number: {}",
                    display_variant(value)
                ))
            })?))
        }
        FunctionCode::WriteMultipleCoils => {
            let value = http_value(value);
            let Variant::Array(items) = value else {
                return Err(EdgelinkError::InvalidOperation(
                    "Modbus FC15 write expects an array of coil values in msg.payload".to_owned(),
                )
                .into());
            };
            Ok(WriteValues::Coils(items.iter().map(|item| truthy(&http_value(item))).collect()))
        }
        FunctionCode::WriteMultipleRegisters => {
            let value = http_value(value);
            let Variant::Array(items) = value else {
                return Err(EdgelinkError::InvalidOperation(
                    "Modbus FC16 write expects an array of register values in msg.payload".to_owned(),
                )
                .into());
            };
            Ok(WriteValues::Registers(
                items
                    .iter()
                    .map(|item| {
                        to_register(&http_value(item)).map_err(|_| {
                            EdgelinkError::InvalidOperation(format!(
                                "Modbus write value is not a number: {}",
                                display_variant(item)
                            ))
                            .into()
                        })
                    })
                    .collect::<Result<Vec<u16>>>()?,
            ))
        }
        _ => Err(EdgelinkError::InvalidOperation(format!("Function Code Unknown: {function}")).into()),
    }
}

/// `setMsgPayloadFromHTTPRequests`: string "true"/"false" and comma-separated JSON arrays
/// arrive from HTTP-with-typed-input flows; coerce them before the value is interpreted.
fn http_value(value: &Variant) -> Variant {
    let Variant::String(text) = value else { return value.clone() };
    if text == "true" {
        return Variant::Bool(true);
    }
    if text == "false" {
        return Variant::Bool(false);
    }
    if text.contains(',')
        && let Ok(parsed @ Value::Array(_)) = serde_json::from_str::<Value>(text)
    {
        return Variant::from(parsed);
    }
    value.clone()
}

/// The truthiness test used by the upstream FC5/FC15 path.
fn truthy(value: &Variant) -> bool {
    match value {
        Variant::Null => false,
        Variant::Bool(value) => *value,
        Variant::Number(number) => number.as_f64().is_some_and(|value| value != 0.0),
        Variant::String(text) => text != "0" && text != "false" && text != "null" && text != "undefined",
        _ => true,
    }
}

/// JavaScript `parseInt` semantics for a register value, limited to the Modbus range.
fn to_register(value: &Variant) -> std::result::Result<u16, ()> {
    match value {
        Variant::Number(number) => {
            let value = number.as_f64().ok_or(())?;
            if !value.is_finite() || value.fract() != 0.0 || !(0.0..=65535.0).contains(&value) {
                return Err(());
            }
            Ok(value as u16)
        }
        Variant::Bool(value) => Ok(u16::from(*value)),
        Variant::String(text) => js_parse_int(text).ok_or(()),
        _ => Err(()),
    }
}

fn js_parse_int(text: &str) -> Option<u16> {
    let trimmed = text.trim_start();
    let mut chars = trimmed.chars().peekable();
    let mut digits = String::new();
    if let Some(sign) = chars.peek()
        && (*sign == '+' || *sign == '-')
    {
        digits.push(*sign);
        chars.next();
    }
    while let Some(ch) = chars.peek() {
        if ch.is_ascii_digit() {
            digits.push(*ch);
            chars.next();
        } else {
            break;
        }
    }
    if digits.is_empty() || digits == "+" || digits == "-" {
        return None;
    }
    digits.parse::<i64>().ok().and_then(|value| u16::try_from(value).ok())
}

fn display_variant(value: &Variant) -> String {
    match value {
        Variant::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

#[async_trait]
impl FlowNodeBehavior for ModbusWriteNode {
    fn get_base(&self) -> &BaseFlowNodeState {
        &self.base
    }

    async fn run(self: Arc<Self>, stop_token: CancellationToken) {
        let ready_at = self.start_delay.map(|delay| Instant::now() + delay);
        if self.config.show_status_activities {
            self.report_status(waiting_status(), stop_token.child_token()).await;
        } else {
            self.report_status(active_status(false), stop_token.child_token()).await;
        }

        while !stop_token.is_cancelled() {
            let cancel = stop_token.child_token();
            with_uow(self.as_ref(), cancel.child_token(), |node, msg| async move {
                node.handle_message(msg, ready_at, cancel).await
            })
            .await;
        }
        self.report_activity(closed_status(), &stop_token).await;
    }
}
