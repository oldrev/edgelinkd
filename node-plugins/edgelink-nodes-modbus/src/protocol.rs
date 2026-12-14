//! Modbus TCP framing and PDU codec.
//!
//! The wire format is the Modbus Application Protocol (MBAP) header followed by a PDU:
//!
//! ```text
//! transaction id (2) | protocol id (2, always 0) | length (2) | unit id (1) | PDU (1..253)
//! ```
//!
//! Only the function codes the palette nodes can emit are implemented: FC1/2/3/4 reads and
//! FC5/6/15/16 writes. Everything else is rejected while the request is built, so a wrong
//! function code never reaches the wire.

use std::fmt;

use edgelink_core::{EdgelinkError, Result};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Largest PDU a Modbus TCP frame may carry (MBAP length 254 = unit id + 253 PDU bytes).
pub const MAX_PDU_LEN: usize = 253;

/// Maximum number of bit values a single FC1/FC2 read may request (Modbus spec).
pub const MAX_READ_BITS: u16 = 2000;
/// Maximum number of registers a single FC3/FC4 read may request (Modbus spec).
pub const MAX_READ_REGISTERS: u16 = 125;
/// Maximum number of coils a single FC15 write may carry (Modbus spec).
pub const MAX_WRITE_BITS: u16 = 1968;
/// Maximum number of registers a single FC16 write may carry (Modbus spec).
pub const MAX_WRITE_REGISTERS: u16 = 123;

/// The function codes supported by the client nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionCode {
    ReadCoils = 1,
    ReadDiscreteInputs = 2,
    ReadHoldingRegisters = 3,
    ReadInputRegisters = 4,
    WriteSingleCoil = 5,
    WriteSingleRegister = 6,
    WriteMultipleCoils = 15,
    WriteMultipleRegisters = 16,
}

impl FunctionCode {
    pub fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn is_read(self) -> bool {
        matches!(
            self,
            FunctionCode::ReadCoils
                | FunctionCode::ReadDiscreteInputs
                | FunctionCode::ReadHoldingRegisters
                | FunctionCode::ReadInputRegisters
        )
    }

    /// Largest number of values the Modbus spec allows in one request for this function.
    pub fn max_quantity(self) -> u16 {
        match self {
            FunctionCode::ReadCoils | FunctionCode::ReadDiscreteInputs => MAX_READ_BITS,
            FunctionCode::ReadHoldingRegisters | FunctionCode::ReadInputRegisters => MAX_READ_REGISTERS,
            FunctionCode::WriteMultipleCoils => MAX_WRITE_BITS,
            FunctionCode::WriteMultipleRegisters => MAX_WRITE_REGISTERS,
            FunctionCode::WriteSingleCoil | FunctionCode::WriteSingleRegister => 1,
        }
    }
}

impl fmt::Display for FunctionCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FC{}", self.as_u8())
    }
}

/// Values returned by a read or a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponseData {
    Bits(Vec<bool>),
    Registers(Vec<u16>),
}

/// A decoded Modbus response.
#[derive(Debug, Clone)]
pub struct Response {
    pub function: FunctionCode,
    pub data: ResponseData,
    /// The response PDU including its function code. Node-RED exposes this as `buffer`.
    pub pdu: Vec<u8>,
}

/// One request for the shared client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Read { function: FunctionCode, address: u16, quantity: u16 },
    WriteSingleCoil { address: u16, value: bool },
    WriteSingleRegister { address: u16, value: u16 },
    WriteMultipleCoils { address: u16, values: Vec<bool> },
    WriteMultipleRegisters { address: u16, values: Vec<u16> },
}

impl Request {
    pub fn function(&self) -> FunctionCode {
        match self {
            Request::Read { function, .. } => *function,
            Request::WriteSingleCoil { .. } => FunctionCode::WriteSingleCoil,
            Request::WriteSingleRegister { .. } => FunctionCode::WriteSingleRegister,
            Request::WriteMultipleCoils { .. } => FunctionCode::WriteMultipleCoils,
            Request::WriteMultipleRegisters { .. } => FunctionCode::WriteMultipleRegisters,
        }
    }

    pub fn address(&self) -> u16 {
        match self {
            Request::Read { address, .. }
            | Request::WriteSingleCoil { address, .. }
            | Request::WriteSingleRegister { address, .. }
            | Request::WriteMultipleCoils { address, .. }
            | Request::WriteMultipleRegisters { address, .. } => *address,
        }
    }

    /// Number of values the response carries (1 for single writes). A multiple write with more
    /// values than a `u16` can count saturates to `u16::MAX`, which `validate_quantity` rejects.
    pub fn quantity(&self) -> u16 {
        match self {
            Request::Read { quantity, .. } => *quantity,
            Request::WriteSingleCoil { .. } | Request::WriteSingleRegister { .. } => 1,
            Request::WriteMultipleCoils { values, .. } => u16::try_from(values.len()).unwrap_or(u16::MAX),
            Request::WriteMultipleRegisters { values, .. } => u16::try_from(values.len()).unwrap_or(u16::MAX),
        }
    }

    /// Encode the PDU, validating the Modbus address/quantity limits first.
    pub fn to_pdu(&self) -> Result<Vec<u8>> {
        // Multiple writes are checked against their own limit here, so the `as` casts below
        // cannot truncate: at most 1968 coils (246 bytes) or 123 registers (246 bytes).
        validate_quantity(self.function(), self.quantity())?;
        let mut pdu = Vec::with_capacity(16);
        pdu.push(self.function().as_u8());
        pdu.extend_from_slice(&self.address().to_be_bytes());
        match self {
            Request::Read { quantity, .. } => pdu.extend_from_slice(&quantity.to_be_bytes()),
            Request::WriteSingleCoil { value, .. } => {
                pdu.extend_from_slice(&if *value { 0xFF00u16 } else { 0x0000u16 }.to_be_bytes())
            }
            Request::WriteSingleRegister { value, .. } => pdu.extend_from_slice(&value.to_be_bytes()),
            Request::WriteMultipleCoils { values, .. } => {
                pdu.extend_from_slice(&(values.len() as u16).to_be_bytes());
                let byte_count = values.len().div_ceil(8);
                pdu.push(byte_count as u8);
                let mut bytes = vec![0u8; byte_count];
                for (index, value) in values.iter().enumerate() {
                    if *value {
                        bytes[index / 8] |= 1 << (index % 8);
                    }
                }
                pdu.extend_from_slice(&bytes);
            }
            Request::WriteMultipleRegisters { values, .. } => {
                pdu.extend_from_slice(&(values.len() as u16).to_be_bytes());
                pdu.push((values.len() * 2) as u8);
                for value in values {
                    pdu.extend_from_slice(&value.to_be_bytes());
                }
            }
        }
        Ok(pdu)
    }

    /// Decode the response PDU for this request (a Modbus exception is turned into an error).
    pub fn parse_response(&self, pdu: &[u8]) -> Result<ResponseData> {
        let function = self.function();
        if pdu.len() < 2 {
            return Err(protocol_error("Modbus response PDU is too short"));
        }
        if pdu[0] == function.as_u8() | 0x80 {
            return Err(exception_error(function, pdu[1]));
        }
        if pdu[0] != function.as_u8() {
            return Err(protocol_error(format!(
                "Modbus response function code {} does not match request {}",
                pdu[0], function
            )));
        }
        match self {
            Request::Read { quantity, .. } => parse_read_data(function, *quantity, pdu),
            Request::WriteSingleCoil { .. } | Request::WriteSingleRegister { .. } => {
                if pdu.len() != 5 {
                    return Err(protocol_error(format!(
                        "Modbus {} response has {} bytes, expected 5",
                        function,
                        pdu.len()
                    )));
                }
                let echoed_address = u16::from_be_bytes([pdu[1], pdu[2]]);
                if echoed_address != self.address() {
                    return Err(protocol_error(format!(
                        "Modbus {} response echoes address {echoed_address}, expected {}",
                        function,
                        self.address()
                    )));
                }
                Ok(ResponseData::Registers(vec![echoed_address, u16::from_be_bytes([pdu[3], pdu[4]])]))
            }
            Request::WriteMultipleCoils { .. } | Request::WriteMultipleRegisters { .. } => {
                if pdu.len() != 5 {
                    return Err(protocol_error(format!(
                        "Modbus {} response has {} bytes, expected 5",
                        function,
                        pdu.len()
                    )));
                }
                let echoed_address = u16::from_be_bytes([pdu[1], pdu[2]]);
                let echoed_quantity = u16::from_be_bytes([pdu[3], pdu[4]]);
                if echoed_address != self.address() || echoed_quantity != self.quantity() {
                    return Err(protocol_error(format!(
                        "Modbus {} response echoes address {echoed_address}/quantity {echoed_quantity}, \
                         expected {}/{}",
                        function,
                        self.address(),
                        self.quantity()
                    )));
                }
                Ok(ResponseData::Registers(vec![echoed_address, echoed_quantity]))
            }
        }
    }
}

fn parse_read_data(function: FunctionCode, quantity: u16, pdu: &[u8]) -> Result<ResponseData> {
    let byte_count = pdu[1] as usize;
    if pdu.len() != byte_count + 2 {
        return Err(protocol_error(format!(
            "Modbus {function} response declares {byte_count} data bytes but carries {}",
            pdu.len() - 2
        )));
    }
    match function {
        FunctionCode::ReadCoils | FunctionCode::ReadDiscreteInputs => {
            let expected = (quantity as usize).div_ceil(8);
            if byte_count != expected {
                return Err(protocol_error(format!(
                    "Modbus {function} response carries {byte_count} data bytes, expected {expected} for {quantity} values"
                )));
            }
            let mut bits = Vec::with_capacity(quantity as usize);
            for index in 0..quantity as usize {
                let byte = pdu[2 + index / 8];
                bits.push(byte & (1 << (index % 8)) != 0);
            }
            Ok(ResponseData::Bits(bits))
        }
        FunctionCode::ReadHoldingRegisters | FunctionCode::ReadInputRegisters => {
            let expected = quantity as usize * 2;
            if byte_count != expected {
                return Err(protocol_error(format!(
                    "Modbus {function} response carries {byte_count} data bytes, expected {expected} for {quantity} registers"
                )));
            }
            let mut registers = Vec::with_capacity(quantity as usize);
            for chunk in pdu[2..].as_chunks::<2>().0 {
                registers.push(u16::from_be_bytes([chunk[0], chunk[1]]));
            }
            Ok(ResponseData::Registers(registers))
        }
        _ => Err(protocol_error(format!("{function} is not a read function"))),
    }
}

/// Validate a read/write quantity against the Modbus spec limit for its function code.
pub fn validate_quantity(function: FunctionCode, quantity: u16) -> Result<()> {
    if function.max_quantity() == 1 {
        return Ok(());
    }
    if quantity == 0 || quantity > function.max_quantity() {
        return Err(protocol_error(format!("Modbus quantity out of range for {function}: {quantity}")));
    }
    Ok(())
}

/// Build the complete MBAP frame for a PDU.
pub fn build_frame(transaction_id: u16, unit_id: u8, pdu: &[u8]) -> Vec<u8> {
    // length counts the unit id plus the PDU
    let length = (pdu.len() + 1) as u16;
    let mut frame = Vec::with_capacity(pdu.len() + 7);
    frame.extend_from_slice(&transaction_id.to_be_bytes());
    frame.extend_from_slice(&0u16.to_be_bytes());
    frame.extend_from_slice(&length.to_be_bytes());
    frame.push(unit_id);
    frame.extend_from_slice(pdu);
    frame
}

/// Take one complete MBAP frame off the front of `buffer`, returning
/// `(transaction_id, unit_id, pdu)`, or `None` when the buffer does not hold a whole frame yet.
pub fn take_frame(buffer: &mut Vec<u8>) -> Result<Option<(u16, u8, Vec<u8>)>> {
    if buffer.len() < 7 {
        return Ok(None);
    }
    let transaction_id = u16::from_be_bytes([buffer[0], buffer[1]]);
    let protocol_id = u16::from_be_bytes([buffer[2], buffer[3]]);
    let length = u16::from_be_bytes([buffer[4], buffer[5]]) as usize;
    let unit_id = buffer[6];
    if protocol_id != 0 {
        return Err(protocol_error(format!("Modbus TCP protocol id {protocol_id} is not 0")));
    }
    if !(2..=MAX_PDU_LEN + 1).contains(&length) {
        return Err(protocol_error(format!("Modbus TCP frame length {length} is out of range")));
    }
    if buffer.len() < 6 + length {
        return Ok(None);
    }
    let pdu = buffer[7..6 + length].to_vec();
    buffer.drain(..6 + length);
    Ok(Some((transaction_id, unit_id, pdu)))
}

/// Read one complete MBAP frame and return `(transaction_id, unit_id, pdu)`.
///
/// Bytes are accumulated in `buffer`, which belongs to the connection and outlives this call.
/// Each read is cancel safe, so a timeout that drops this future part-way through a frame loses
/// nothing: the partial frame stays in `buffer` and is completed by the next call.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R, buffer: &mut Vec<u8>) -> Result<(u16, u8, Vec<u8>)> {
    loop {
        if let Some(frame) = take_frame(buffer)? {
            return Ok(frame);
        }
        if reader.read_buf(buffer).await? == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
    }
}

fn protocol_error(message: impl Into<String>) -> anyhow::Error {
    EdgelinkError::InvalidOperation(message.into()).into()
}

fn exception_error(function: FunctionCode, code: u8) -> anyhow::Error {
    let name = match code {
        1 => "illegal function",
        2 => "illegal data address",
        3 => "illegal data value",
        4 => "server device failure",
        5 => "acknowledge",
        6 => "server device busy",
        8 => "memory parity error",
        10 => "gateway path unavailable",
        11 => "gateway target device failed to respond",
        _ => "unknown exception",
    };
    EdgelinkError::InvalidOperation(format!("Modbus {function} exception {code} ({name})")).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_request_pdu() {
        let request = Request::Read { function: FunctionCode::ReadHoldingRegisters, address: 0x1234, quantity: 2 };
        assert_eq!(request.to_pdu().unwrap(), vec![3, 0x12, 0x34, 0x00, 0x02]);
    }

    #[test]
    fn test_write_single_coil_pdu() {
        assert_eq!(
            Request::WriteSingleCoil { address: 7, value: true }.to_pdu().unwrap(),
            vec![5, 0x00, 0x07, 0xFF, 0x00]
        );
        assert_eq!(
            Request::WriteSingleCoil { address: 7, value: false }.to_pdu().unwrap(),
            vec![5, 0x00, 0x07, 0x00, 0x00]
        );
    }

    #[test]
    fn test_write_multiple_coils_pdu() {
        let request = Request::WriteMultipleCoils { address: 0x13, values: vec![true, false, true, true, false] };
        assert_eq!(request.to_pdu().unwrap(), vec![15, 0x00, 0x13, 0x00, 0x05, 0x01, 0x0D]);
    }

    #[test]
    fn test_write_multiple_registers_pdu() {
        let request = Request::WriteMultipleRegisters { address: 0x0100, values: vec![0x0A0B, 0x0C0D] };
        assert_eq!(request.to_pdu().unwrap(), vec![16, 0x01, 0x00, 0x00, 0x02, 0x04, 0x0A, 0x0B, 0x0C, 0x0D]);
    }

    #[test]
    fn test_quantity_limits() {
        assert!(
            Request::Read { function: FunctionCode::ReadHoldingRegisters, address: 0, quantity: 126 }.to_pdu().is_err()
        );
        assert!(Request::Read { function: FunctionCode::ReadCoils, address: 0, quantity: 2000 }.to_pdu().is_ok());
        assert!(Request::Read { function: FunctionCode::ReadCoils, address: 0, quantity: 0 }.to_pdu().is_err());
        let too_many = vec![true; 1969];
        assert!(Request::WriteMultipleCoils { address: 0, values: too_many }.to_pdu().is_err());
    }

    #[test]
    fn test_build_frame() {
        assert_eq!(
            build_frame(0x0102, 7, &[3, 0, 0, 0, 1]),
            vec![0x01, 0x02, 0x00, 0x00, 0x00, 0x06, 0x07, 3, 0, 0, 0, 1]
        );
    }

    #[test]
    fn test_parse_register_read() {
        let request = Request::Read { function: FunctionCode::ReadHoldingRegisters, address: 0, quantity: 2 };
        let data = request.parse_response(&[3, 4, 0x00, 0x2A, 0xFF, 0xFF]).unwrap();
        assert_eq!(data, ResponseData::Registers(vec![42, 65535]));
    }

    #[test]
    fn test_parse_coil_read() {
        let request = Request::Read { function: FunctionCode::ReadCoils, address: 0, quantity: 3 };
        let data = request.parse_response(&[1, 1, 0b0000_0101]).unwrap();
        assert_eq!(data, ResponseData::Bits(vec![true, false, true]));
    }

    #[test]
    fn test_parse_exception() {
        let request = Request::Read { function: FunctionCode::ReadInputRegisters, address: 0, quantity: 1 };
        let error = request.parse_response(&[0x84, 2]).unwrap_err();
        assert!(error.to_string().contains("exception 2"), "{error}");
        assert!(error.to_string().contains("illegal data address"), "{error}");
    }

    #[test]
    fn test_parse_write_echo() {
        let request = Request::WriteSingleRegister { address: 4, value: 1234 };
        assert_eq!(request.parse_response(&[6, 0, 4, 0x04, 0xD2]).unwrap(), ResponseData::Registers(vec![4, 1234]));
        let request = Request::WriteMultipleCoils { address: 4, values: vec![true, true, false] };
        assert_eq!(request.parse_response(&[15, 0, 4, 0, 3]).unwrap(), ResponseData::Registers(vec![4, 3]));
    }

    #[test]
    fn test_parse_short_response() {
        let request = Request::Read { function: FunctionCode::ReadHoldingRegisters, address: 0, quantity: 2 };
        assert!(request.parse_response(&[3, 2, 0]).is_err());
        assert!(request.parse_response(&[3, 2, 0, 1]).is_err());
    }

    #[tokio::test]
    async fn test_read_frame() {
        let frame = build_frame(9, 1, &[3, 2, 0, 1]);
        let mut reader = &frame[..];
        let mut buffer = Vec::new();
        let (transaction_id, unit_id, pdu) = read_frame(&mut reader, &mut buffer).await.unwrap();
        assert_eq!((transaction_id, unit_id, pdu), (9, 1, vec![3, 2, 0, 1]));
        assert!(buffer.is_empty());
    }

    #[tokio::test]
    async fn test_reject_non_zero_protocol_id() {
        let mut frame = build_frame(9, 1, &[3, 2, 0, 1]);
        frame[2] = 1;
        let mut reader = &frame[..];
        assert!(read_frame(&mut reader, &mut Vec::new()).await.is_err());
    }

    #[test]
    fn test_take_frame_keeps_partial_and_following_frames() {
        let mut buffer = build_frame(1, 1, &[6, 0, 4, 0, 1]);
        buffer.extend_from_slice(&build_frame(2, 1, &[3, 2, 0, 7])[..5]);
        assert_eq!(take_frame(&mut buffer).unwrap(), Some((1, 1, vec![6, 0, 4, 0, 1])));
        // the second frame is incomplete: nothing is consumed until the rest arrives
        assert_eq!(take_frame(&mut buffer).unwrap(), None);
        assert_eq!(buffer.len(), 5);
        buffer.extend_from_slice(&build_frame(2, 1, &[3, 2, 0, 7])[5..]);
        assert_eq!(take_frame(&mut buffer).unwrap(), Some((2, 1, vec![3, 2, 0, 7])));
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_oversized_multiple_write_is_rejected() {
        // 65_537 values would wrap to a quantity of 1 with an `as u16` cast
        let request = Request::WriteMultipleRegisters { address: 0, values: vec![0; 65_537] };
        assert!(request.to_pdu().is_err());
        let request = Request::WriteMultipleCoils { address: 0, values: vec![true; 65_537] };
        assert!(request.to_pdu().is_err());
    }
}
