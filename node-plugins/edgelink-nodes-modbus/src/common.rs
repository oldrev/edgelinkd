//! Message and status helpers shared by the Modbus palette nodes.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use edgelink_core::runtime::model::*;
use edgelink_core::runtime::nodes::*;
use edgelink_core::{EdgelinkError, Result};

use crate::protocol::{self, FunctionCode, Response, ResponseData};

static MESSAGE_ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// The upstream `parseInt(config.startDelayTime) || 10` default.
pub const DEFAULT_START_DELAY_TIME: u64 = 10;

pub fn parse_address(value: &Value) -> Result<u16> {
    match json_u16(value, "address") {
        Ok(address) => Ok(address),
        Err(_) => {
            Err(EdgelinkError::InvalidOperation(format!("Modbus address out of range: {}", display_json(value))).into())
        }
    }
}

pub fn parse_quantity(function: FunctionCode, value: &Value) -> Result<u16> {
    let quantity = match json_u16(value, "quantity") {
        Ok(quantity) => quantity,
        Err(_) => {
            return Err(EdgelinkError::InvalidOperation(format!(
                "Modbus quantity out of range for FC{}: {}",
                function.as_u8(),
                display_json(value)
            ))
            .into());
        }
    };
    if protocol::validate_quantity(function, quantity).is_err() {
        return Err(EdgelinkError::InvalidOperation(format!(
            "Modbus quantity out of range for FC{}: {}",
            function.as_u8(),
            display_json(value)
        ))
        .into());
    }
    Ok(quantity)
}

/// The `delayOnStart`/`startDelayTime` input gate; `None` when the delay is disabled.
pub fn start_delay(enabled: bool, value: &Value) -> Result<Option<Duration>> {
    if !enabled {
        return Ok(None);
    }
    let seconds = match value {
        Value::Null => DEFAULT_START_DELAY_TIME,
        value => {
            let seconds = json_u64(value, "startDelayTime")?;
            if seconds == 0 { DEFAULT_START_DELAY_TIME } else { seconds }
        }
    };
    Ok(Some(Duration::from_millis(seconds * 1000)))
}

/// A BSON-ObjectId-shaped message id (`node-red-contrib-modbus` uses a 24-hex ObjectId to
/// correlate a response with the request it answers). The id is opaque to the nodes; this
/// keeps the same shape without pulling in a BSON dependency.
pub fn new_message_id() -> String {
    let nanos =
        SystemTime::now().duration_since(UNIX_EPOCH).map(|duration| duration.as_nanos() as u64).unwrap_or_default();
    let counter = MESSAGE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{:016x}{:08x}", nanos ^ counter.rotate_left(17), counter)
}

/// Parse a non-negative integer that the editor may store as a JSON number or a string.
pub fn json_u64(value: &Value, name: &str) -> Result<u64> {
    let parsed = match value {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    };
    parsed.ok_or_else(|| {
        EdgelinkError::InvalidOperation(format!("{name} is not a number: {}", display_json(value))).into()
    })
}

pub fn json_u16(value: &Value, name: &str) -> Result<u16> {
    let parsed = json_u64(value, name)?;
    if parsed > u16::MAX as u64 {
        return Err(EdgelinkError::InvalidOperation(format!("{name} out of range: {parsed}")).into());
    }
    Ok(parsed as u16)
}

/// Render a JSON scalar the way Node-RED prints it in errors (`""` for an empty string).
pub fn display_json(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => "null".to_owned(),
        other => other.to_string(),
    }
}

/// `msg.payload.value || msg.payload` — the getter echoes the value it was handed and falls
/// back to the whole payload when that value is falsy, exactly like upstream.
pub fn getter_value(msg: &Msg) -> Variant {
    if let Some(Variant::Object(object)) = msg.get("payload")
        && let Some(value) = object.get("value")
        && truthy_json(value)
    {
        return value.clone();
    }
    msg.get("payload").cloned().unwrap_or(Variant::Null)
}

fn truthy_json(value: &Variant) -> bool {
    match value {
        Variant::Null => false,
        Variant::Bool(value) => *value,
        Variant::Number(number) => number.as_f64().is_some_and(|value| value != 0.0 && !value.is_nan()),
        Variant::String(text) => !text.is_empty(),
        _ => true,
    }
}

/// `msg.payload.value` when the payload is an object carrying one, otherwise the payload
/// (`hasOwnProperty` semantics, which is what the write node uses).
pub fn payload_value(msg: &Msg) -> Variant {
    if let Some(Variant::Object(object)) = msg.get("payload")
        && let Some(value) = object.get("value")
    {
        return value.clone();
    }
    msg.get("payload").cloned().unwrap_or(Variant::Null)
}

pub fn topic_of(msg: &Msg, node_id: ElementId) -> Variant {
    msg.get("topic").cloned().unwrap_or_else(|| Variant::from(node_id.to_string()))
}

pub fn object(entries: Vec<(&str, Variant)>) -> Variant {
    let mut map = VariantObjectMap::new();
    for (key, value) in entries {
        map.insert(key.to_owned(), value);
    }
    Variant::Object(map)
}

pub fn data_variant(data: &ResponseData) -> Variant {
    match data {
        ResponseData::Bits(bits) => Variant::Array(bits.iter().map(|bit| Variant::Bool(*bit)).collect()),
        ResponseData::Registers(registers) => {
            Variant::Array(registers.iter().map(|register| Variant::from(*register as i64)).collect())
        }
    }
}

/// The object `node-red-contrib-modbus` exposes as `msg.responseBuffer`.
pub fn response_variant(response: &Response) -> Variant {
    object(vec![
        ("data", data_variant(&response.data)),
        ("buffer", Variant::Bytes(response.pdu.clone())),
        ("fc", Variant::from(response.function.as_u8() as i64)),
    ])
}

/// The output message pair both palette nodes emit: output 1 is the Node-RED-style message,
/// output 2 is the raw response (`payload` = response object, `values` = the data).
pub struct ResponseMessages {
    pub primary: Msg,
    pub raw: Msg,
}

pub fn build_base_message(input: &Msg, keep_msg_properties: bool) -> Msg {
    if keep_msg_properties { input.clone() } else { Msg::default() }
}

pub fn build_read_messages(
    input: &Msg,
    keep_msg_properties: bool,
    topic: Variant,
    message_id: &str,
    request_payload: Variant,
    response: &Response,
) -> ResponseMessages {
    let data = data_variant(&response.data);
    let raw_response = response_variant(response);

    let mut primary = build_base_message(input, keep_msg_properties);
    primary.set("topic".to_owned(), topic.clone());
    primary.set("messageId".to_owned(), Variant::from(message_id));
    primary.set("payload".to_owned(), data.clone());
    primary.set("modbusRequest".to_owned(), request_payload);
    primary.set("responseBuffer".to_owned(), raw_response.clone());

    let mut raw = build_base_message(input, keep_msg_properties);
    raw.set("topic".to_owned(), topic);
    raw.set("messageId".to_owned(), Variant::from(message_id));
    raw.set("payload".to_owned(), raw_response);
    raw.set("values".to_owned(), data);

    ResponseMessages { primary, raw }
}

pub fn build_write_messages(
    input: &Msg,
    keep_msg_properties: bool,
    topic: Variant,
    message_id: &str,
    request_payload: Variant,
    response: &Response,
) -> ResponseMessages {
    let raw_response = response_variant(response);
    let original_input = object(vec![
        ("topic", topic.clone()),
        ("messageId", Variant::from(message_id)),
        ("payload", request_payload.clone()),
    ]);

    let mut primary = build_base_message(input, keep_msg_properties);
    primary.set("topic".to_owned(), topic.clone());
    primary.set("messageId".to_owned(), Variant::from(message_id));
    primary.set("payload".to_owned(), request_payload.clone());
    primary.set("responseBuffer".to_owned(), raw_response.clone());
    primary.set("input".to_owned(), original_input);

    let mut raw = build_base_message(input, keep_msg_properties);
    raw.set("topic".to_owned(), topic);
    raw.set("messageId".to_owned(), Variant::from(message_id));
    raw.set("payload".to_owned(), raw_response);
    raw.set("values".to_owned(), request_payload);

    ResponseMessages { primary, raw }
}

/// The message `emptyMsgOnFail` sends to both outputs when a request fails.
pub fn build_empty_failure_message(
    input: &Msg,
    keep_msg_properties: bool,
    error: &anyhow::Error,
    node_status: &str,
) -> Msg {
    let mut msg = build_base_message(input, keep_msg_properties);
    msg.set("payload".to_owned(), Variant::from(""));
    msg.set(
        "error".to_owned(),
        object(vec![("message", Variant::from(error.to_string())), ("nodeStatus", Variant::from(node_status))]),
    );
    msg
}

pub fn waiting_status() -> StatusObject {
    StatusObject { fill: Some(StatusFill::Blue), shape: Some(StatusShape::Ring), text: Some("waiting ...".to_owned()) }
}

pub fn active_status(show_status_activities: bool) -> StatusObject {
    StatusObject {
        fill: Some(StatusFill::Green),
        shape: Some(if show_status_activities { StatusShape::Ring } else { StatusShape::Dot }),
        text: Some("active".to_owned()),
    }
}

pub fn activity_status(text: &str) -> StatusObject {
    StatusObject { fill: Some(StatusFill::Green), shape: Some(StatusShape::Dot), text: Some(text.to_owned()) }
}

/// Status for a failed request, mirroring `mbBasics.setModbusError`.
pub fn error_status(error: &anyhow::Error) -> StatusObject {
    let is_timeout = error.downcast_ref::<EdgelinkError>().is_some_and(|error| matches!(error, EdgelinkError::Timeout));
    if is_timeout {
        StatusObject { fill: Some(StatusFill::Red), shape: Some(StatusShape::Ring), text: Some("timeout".to_owned()) }
    } else {
        StatusObject {
            fill: Some(StatusFill::Red),
            shape: Some(StatusShape::Ring),
            text: Some(format!("error {error}")),
        }
    }
}

pub fn status_text(status: &StatusObject) -> String {
    status.text.clone().unwrap_or_default()
}

pub fn closed_status() -> StatusObject {
    StatusObject { fill: Some(StatusFill::Red), shape: Some(StatusShape::Dot), text: Some("closed".to_owned()) }
}
