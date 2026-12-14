//! `modbus-getter`: on-demand FC1/2/3/4 reads, one request per input message.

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
struct GetterConfig {
    #[serde(
        default,
        deserialize_with = "edgelink_core::runtime::model::json::deser::deser_red_optional_id",
        rename = "server"
    )]
    server: Option<ElementId>,

    /// Per-node unit id override; empty means "use the client's default".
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

    #[serde(default, rename = "enableDeformedMessages")]
    enable_deformed_messages: bool,

    #[serde(default, rename = "useIOFile")]
    use_io_file: bool,
}

fn function_code(data_type: &str) -> Option<FunctionCode> {
    match data_type {
        "Coil" => Some(FunctionCode::ReadCoils),
        "Input" => Some(FunctionCode::ReadDiscreteInputs),
        "HoldingRegister" => Some(FunctionCode::ReadHoldingRegisters),
        "InputRegister" => Some(FunctionCode::ReadInputRegisters),
        _ => None,
    }
}

#[derive(Debug)]
#[flow_node("modbus-getter", red_name = "modbus", module = "node-red-contrib-modbus", version = "5.62.1")]
struct ModbusGetterNode {
    base: BaseFlowNodeState,
    config: GetterConfig,
    client_id: ElementId,
    function: FunctionCode,
    address: u16,
    quantity: u16,
    unit_id: Option<u8>,
    start_delay: Option<Duration>,
}

impl ModbusGetterNode {
    fn build(
        _flow: &Flow,
        base_node: BaseFlowNodeState,
        config: &RedFlowNodeConfig,
        _options: Option<&config::Config>,
    ) -> Result<Box<dyn FlowNodeBehavior>> {
        let getter_config = GetterConfig::deserialize(&config.rest)?;

        let client_id = getter_config.server.ok_or_else(|| {
            EdgelinkError::InvalidOperation("modbus-getter: no modbus-client configuration is selected".to_owned())
        })?;

        let function = function_code(&getter_config.data_type).ok_or_else(|| {
            EdgelinkError::InvalidOperation(format!(
                "modbus-getter: unknown dataType '{}' (expected Coil, Input, HoldingRegister or InputRegister)",
                getter_config.data_type
            ))
        })?;

        if getter_config.enable_deformed_messages {
            return Err(EdgelinkError::NotSupported(
                "modbus-getter: enableDeformedMessages is a modbus-serial extension that EdgeLinkd does not implement"
                    .to_owned(),
            )
            .into());
        }
        if getter_config.use_io_file {
            return Err(EdgelinkError::NotSupported(
                "modbus-getter: useIOFile requires the modbus-io-config node, which EdgeLinkd does not provide"
                    .to_owned(),
            )
            .into());
        }

        let address = parse_address(&getter_config.adr)?;
        let quantity = parse_quantity(function, &getter_config.quantity)?;
        let unit_id = match getter_config.unitid.as_ref() {
            None => None,
            Some(value) if value.as_str().is_some_and(|text| text.trim().is_empty()) => None,
            Some(value) => {
                let unit_id = json_u16(value, "unitid")?;
                if unit_id > 255 {
                    return Err(EdgelinkError::InvalidOperation(format!(
                        "modbus-getter: wrong unit-id (0..255): {unit_id}"
                    ))
                    .into());
                }
                Some(unit_id as u8)
            }
        };

        let start_delay = start_delay(getter_config.delay_on_start, &getter_config.start_delay_time)?;

        Ok(Box::new(Self {
            base: base_node,
            config: getter_config,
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

    async fn handle_message(&self, msg: MsgHandle, ready_at: Option<Instant>, cancel: CancellationToken) -> Result<()> {
        if ready_at.is_some_and(|at| Instant::now() < at) {
            // Upstream ignores input while its start delay has not elapsed.
            return Ok(());
        }

        let input = {
            let guard = msg.read().await;
            if guard.get("payload").is_none() {
                // `invalidPayloadIn`: a message without a payload is dropped.
                return Ok(());
            }
            guard.clone()
        };

        let client_global =
            self.engine().and_then(|engine| engine.find_global_node_by_id(&self.client_id)).ok_or_else(|| {
                EdgelinkError::InvalidOperation(format!(
                    "modbus-getter: modbus-client configuration {} was not found",
                    self.client_id
                ))
            })?;
        let client = ModbusClientNode::from_global(&client_global).ok_or_else(|| {
            EdgelinkError::InvalidOperation(format!(
                "modbus-getter: node {} is not a modbus-client configuration",
                self.client_id
            ))
        })?;

        let unit_id = self.unit_id.unwrap_or_else(|| client.default_unit_id());
        let message_id = new_message_id();
        let topic = topic_of(&input, self.id());
        let request_payload = object(vec![
            ("value", getter_value(&input)),
            ("unitid", Variant::from(unit_id as i64)),
            ("fc", Variant::from(self.function.as_u8() as i64)),
            ("address", Variant::from(self.config.adr.clone())),
            ("quantity", Variant::from(self.config.quantity.clone())),
            ("messageId", Variant::from(message_id.as_str())),
        ]);
        let request = Request::Read { function: self.function, address: self.address, quantity: self.quantity };

        self.report_activity(activity_status("reading"), &cancel).await;
        match client.execute(unit_id, &request).await {
            Ok(response) => {
                self.report_activity(activity_status("reading done"), &cancel).await;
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
            build_read_messages(input, self.config.keep_msg_properties, topic, message_id, request_payload, response);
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
            log::warn!("modbus-getter: {error}");
        }
        Ok(())
    }
}

#[async_trait]
impl FlowNodeBehavior for ModbusGetterNode {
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
        // Upstream sets 'closed' on close whatever `showStatusActivities` says.
        self.report_status(closed_status(), stop_token.child_token()).await;
    }
}
