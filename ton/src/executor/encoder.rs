use num_bigint::BigUint;
use std::time;
use tonlib::cell::{Cell, CellBuilder, TonCellError};

use transmitter_common::data::{OperationData, SignedOperation, TransmitterSignature};

use crate::executor::data::{Message, MessageInfoCommon};

pub struct TonCellEncoder;

impl TonCellEncoder {
    pub(super) fn encode_external_message(
        b_0: &mut CellBuilder,
        message: Cell,
    ) -> Result<Cell, TonCellError> {
        const SUBWALLET_ID: u32 = 239;
        const PAY_GAS_SEPARATELY: u8 = 1;
        const TIMESTAMP_SIZE: usize = 64;
        const TIMEOUT_SIZE: usize = 22;
        const DEFAULT_TIMEOUT: u64 = 128;

        b_0.store_u32(32, SUBWALLET_ID)?;
        b_0.store_u8(8, PAY_GAS_SEPARATELY)?;
        let created_at = time::SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .expect("Failed to get time")
            .as_secs()
            - 20;
        let query_id = created_at as u32 % (1 << 23);
        b_0.store_u32(23, query_id)?;
        b_0.store_u64(TIMESTAMP_SIZE, created_at)?;
        b_0.store_u64(TIMEOUT_SIZE, DEFAULT_TIMEOUT)?;
        b_0.store_child(message)?;
        b_0.build()
    }

    pub(super) fn encode_message_relaxed(message: Message) -> Result<Cell, TonCellError> {
        let mut builder = CellBuilder::new();

        Self::store_common_message_info(message.info, &mut builder)?;
        if message.init.is_some() {
            panic!("Storing message.init: not implemented")
        }

        builder.store_bit(false)?;

        let need_ref = true;
        if need_ref {
            builder.store_bit(true)?;
            builder.store_child(message.body)?;
        } else {
            panic!("Storing relaxed message body in the same cell: not implemented")
        }

        builder.build()
    }

    pub(super) fn store_common_message_info(
        message_info: MessageInfoCommon,
        builder: &mut CellBuilder,
    ) -> Result<(), TonCellError> {
        match message_info {
            MessageInfoCommon::Internal(info) => {
                builder.store_bit(false)?;
                builder.store_bit(info.ihr_disabled)?;
                builder.store_bit(info.bounce)?;
                builder.store_bit(info.bounced)?;
                builder.store_address(&info.src)?;
                builder.store_address(&info.dest)?;
                Self::encode_currency_collection(info.value, builder)?;
                Self::encode_var_uint(info.ihr_fee as u64, 4, builder)?;
                Self::encode_var_uint(info.forward_fee as u64, 4, builder)?;
                builder.store_u64(64, info.created_lt)?;
                builder.store_u32(32, info.created_at)?;
            }
            MessageInfoCommon::ExternalIn(info) => {
                builder.store_bit(true)?;
                builder.store_bit(false)?;
                builder.store_address(&info.src)?;
                builder.store_address(&info.dest)?;
                builder.store_coins(&BigUint::from(info.import_fee))?;
            }
        }

        Ok(())
    }

    pub(super) fn encode_execute_operation(
        signed_operation: SignedOperation,
    ) -> Result<Cell, TonCellError> {
        let mut builder = CellBuilder::new();
        builder.store_u32(32, 226802774)?;
        Self::encode_operation_data(signed_operation.operation_data, &mut builder)?;
        let mut sig_builder = CellBuilder::new();
        Self::encode_signatures(&signed_operation.signatures, &mut sig_builder)?;
        builder.store_child(sig_builder.build()?)?;
        builder.build()
    }

    fn encode_operation_data(
        operation_data: OperationData,
        b_0: &mut CellBuilder,
    ) -> Result<Cell, TonCellError> {
        b_0.store_slice(&operation_data.protocol_id.0)?;
        b_0.store_slice(&operation_data.meta)?;
        b_0.store_slice(&[0; 16])?;
        b_0.store_slice(&operation_data.src_chain_id.to_be_bytes())?;
        let mut b_1 = CellBuilder::new();
        b_1.store_uint(
            256,
            &BigUint::from_bytes_be(&operation_data.src_block_number.to_be_bytes()),
        )?;
        let op_tx_id_first = &operation_data.src_op_tx_id[0..32];
        let op_tx_id_second = &operation_data.src_op_tx_id[32..64];
        b_1.store_slice(op_tx_id_first)?;
        b_1.store_slice(op_tx_id_second)?;
        let mut b_2 = CellBuilder::new();
        b_2.store_uint(256, &BigUint::from_bytes_be(&operation_data.nonce.to_be_bytes()))?;
        b_2.store_uint(256, &BigUint::from_bytes_be(&operation_data.dest_chain_id.to_be_bytes()))?;
        let protocol_addr_cell =
            CellBuilder::new().store_slice(&operation_data.protocol_addr)?.build()?;
        let params_cell = Self::encode_bytes(&operation_data.params)?;
        let function_selector_cell =
            CellBuilder::new().store_slice(&operation_data.function_selector)?.build()?;
        let reserved_cell = Self::encode_bytes(&operation_data.reserved)?;
        b_2.store_child(protocol_addr_cell)?;
        b_2.store_child(function_selector_cell)?;
        b_2.store_child(params_cell)?;
        b_2.store_child(reserved_cell)?;
        b_1.store_child(b_2.build()?)?;
        b_0.store_child(b_1.build()?)?;
        b_0.build()
    }

    fn encode_signatures(
        signatures: &[TransmitterSignature],
        b_0: &mut CellBuilder,
    ) -> Result<(), TonCellError> {
        let signature = &signatures[0];

        b_0.store_slice(&signature.r)?;
        b_0.store_slice(&signature.s)?;
        b_0.store_u8(8, signature.v)?;

        let signatures = &signatures[1..];
        if signatures.is_empty() {
            return Ok(());
        }
        let mut b_1 = CellBuilder::new();
        Self::encode_signatures(signatures, &mut b_1)?;
        b_0.store_child(b_1.build()?)?;
        Ok(())
    }

    pub(super) fn encode_bytes(bytes: &[u8]) -> Result<Cell, TonCellError> {
        let mut builder = CellBuilder::new();
        if bytes.len() <= 32 {
            builder.store_slice(bytes)?;
            return builder.build();
        }
        builder.store_slice(&bytes[0..32])?;
        builder.store_child(Self::encode_bytes(&bytes[32..])?)?;
        builder.build()
    }

    fn encode_currency_collection(
        value: u64,
        builder: &mut CellBuilder,
    ) -> Result<(), TonCellError> {
        builder.store_coins(&BigUint::from(value))?;
        builder.store_bit(false)?;
        Ok(())
    }

    fn encode_var_uint(
        value: u64,
        bits: usize,
        builder: &mut CellBuilder,
    ) -> Result<(), TonCellError> {
        if value == 0 {
            builder.store_u32(bits, 0)?;
            return Ok(());
        }
        let size_bytes = (format!("{:b}", value).len() as f64 / 8.0).ceil() as u32;
        let size_bits = size_bytes * 8;
        builder.store_u32(bits, size_bytes)?;
        builder.store_u64(size_bits as usize, value)?;
        Ok(())
    }

    fn _encode_uint(
        value: u64,
        mut bits: usize,
        builder: &mut CellBuilder,
    ) -> Result<(), TonCellError> {
        assert_eq!(bits % 8, 0, "Expected bits to be multiple of 8");

        while bits > 0 {
            if bits >= 8 {
                let byte = ((value >> (bits - 8)) & 0xff) as u8;
                builder.store_u8(8, byte)?;
                bits -= 8;
            } else {
                let byte = ((value << (8 - bits)) & 0xff) as u8;
                builder.store_u8(bits, byte)?;
                bits = 0;
            }
        }

        Ok(())
    }
}
