//! `modbus-response`: display a read/write result as node status (no outputs).

use std::sync::Arc;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use edgelink_core::Result;
use edgelink_core::runtime::context::*;
use edgelink_core::runtime::flow::Flow;
use edgelink_core::runtime::model::json::RedFlowNodeConfig;
use edgelink_core::runtime::model::*;
use edgelink_core::runtime::nodes::*;
use edgelink_macro::*;

use crate::common::{active_status, closed_status};

const DEFAULT_REGISTER_SHOW_MAX: u64 = 20;

#[derive(Debug, Clone, Deserialize)]
struct ResponseConfig {
    #[serde(default, rename = "registerShowMax")]
    register_show_max: Option<Value>,
}

#[derive(Debug)]
#[flow_node("modbus-response", red_name = "modbus", module = "node-red-contrib-modbus", version = "5.62.1")]
struct ModbusResponseNode {
    base: BaseFlowNodeState,
    register_show_max: usize,
}

impl ModbusResponseNode {
    fn build(
        _flow: &Flow,
        base_node: BaseFlowNodeState,
        config: &RedFlowNodeConfig,
        _options: Option<&config::Config>,
    ) -> Result<Box<dyn FlowNodeBehavior>> {
        let response_config = ResponseConfig::deserialize(&config.rest)?;
        let register_show_max = match &response_config.register_show_max {
            None => DEFAULT_REGISTER_SHOW_MAX,
            Some(value) => crate::common::json_u64(value, "registerShowMax")?,
        };
        Ok(Box::new(Self { base: base_node, register_show_max: register_show_max as usize }))
    }

    async fn handle_message(&self, msg: MsgHandle, cancel: CancellationToken) -> Result<()> {
        let guard = msg.read().await;
        let Some(payload) = guard.get("payload") else {
            return Ok(());
        };

        let status = match payload {
            Variant::Object(object) if object.get("data").is_some() => {
                let length = match object.get("data") {
                    Some(Variant::Array(items)) => items.len(),
                    Some(Variant::Bytes(bytes)) => bytes.len(),
                    Some(Variant::String(text)) => text.len(),
                    _ => 0,
                };
                if length > self.register_show_max {
                    StatusObject {
                        fill: Some(StatusFill::Green),
                        shape: Some(StatusShape::Dot),
                        text: Some(format!("active got length: {length}")),
                    }
                } else {
                    self.display_status(payload)
                }
            }
            _ => self.display_status(payload),
        };
        self.report_status(status, cancel).await;
        Ok(())
    }

    fn display_status(&self, payload: &Variant) -> StatusObject {
        let text = serde_json::to_string(payload).unwrap_or_else(|_| "active".to_owned());
        StatusObject { fill: Some(StatusFill::Green), shape: Some(StatusShape::Dot), text: Some(text) }
    }
}

#[async_trait]
impl FlowNodeBehavior for ModbusResponseNode {
    fn get_base(&self) -> &BaseFlowNodeState {
        &self.base
    }

    async fn run(self: Arc<Self>, stop_token: CancellationToken) {
        self.report_status(active_status(false), stop_token.child_token()).await;
        while !stop_token.is_cancelled() {
            let cancel = stop_token.child_token();
            with_uow(
                self.as_ref(),
                cancel.child_token(),
                |node, msg| async move { node.handle_message(msg, cancel).await },
            )
            .await;
        }
        self.report_status(closed_status(), stop_token.child_token()).await;
    }
}
