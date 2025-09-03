use std::time::UNIX_EPOCH;
use tonlib::{
    address::TonAddress,
    cell::{Cell, StateInit},
};

use crate::executor::config::TonExecutorConfig;

pub(super) struct Message {
    pub(super) info: MessageInfoCommon,
    pub(super) init: Option<StateInit>,
    pub(super) body: Cell,
}

pub(super) enum MessageInfoCommon {
    Internal(MessageInfoInternal),
    ExternalIn(MessageInfoExternalIn),
}

pub(super) struct MessageInfoExternalIn {
    pub(super) src: TonAddress,
    pub(super) dest: TonAddress,
    pub(super) import_fee: u64,
}

pub(super) struct MessageInfoInternal {
    pub(super) ihr_disabled: bool,
    pub(super) bounce: bool,
    pub(super) bounced: bool,
    pub(super) src: TonAddress,
    pub(super) dest: TonAddress,
    pub(super) value: u64,
    pub(super) ihr_fee: u32,
    pub(super) forward_fee: u32,
    pub(super) created_lt: u64,
    pub(super) created_at: u32,
}

impl From<&TonExecutorConfig> for MessageInfoInternal {
    fn from(value: &TonExecutorConfig) -> Self {
        MessageInfoInternal {
            ihr_disabled: true,
            bounce: false,
            bounced: false,
            src: TonAddress::NULL,
            dest: value.endpoint_address.clone(),
            value: value.default_tx_price_nton,
            ihr_fee: 0,
            forward_fee: 0,
            created_lt: 128,
            created_at: std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("Expected to get time")
                .as_secs() as u32
                - 20,
        }
    }
}
