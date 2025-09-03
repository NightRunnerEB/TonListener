use config::{Config, File};
use log::{error, info};
use serde::Deserialize;
use tonlib::address::TonAddress;

use transmitter_common::{config::deserialize_u128, error::ExtensionError};

use crate::deserialize_ton_address;

#[derive(Deserialize, Clone)]
pub(crate) struct TonListenerConfig {
    #[serde(deserialize_with = "deserialize_ton_address")]
    pub(crate) endpoint_address: TonAddress,
    #[serde(alias = "blocknumberton")]
    pub(crate) block_number: u64,
    pub(crate) ton_custom_config: String,
    pub(crate) masterchain_blocks_chunk: usize,
    pub(crate) heartbeat_timeout_sec: u64,
    #[serde(
        deserialize_with = "deserialize_u128",
        default = "TonListenerConfig::default_chain_id"
    )]
    pub(crate) chain_id: u128,
    #[serde(deserialize_with = "deserialize_u128")]
    pub(crate) ton_client_retries: u128,
    pub(crate) ton_client_retries_timeout_msec: u64,
}

impl TonListenerConfig {
    pub(crate) fn default_chain_id() -> u128 {
        100004503599627370496
    }

    pub(crate) fn try_from_path(config: &str) -> Result<TonListenerConfig, ExtensionError> {
        info!("Read config from path: {}", config);
        let config = Config::builder()
            .add_source(File::with_name(config))
            .add_source(config::Environment::with_prefix("ENTANGLE").separator("_"))
            .build()
            .map_err(|err| {
                error!("Failed to build envs due to the error: {}", err);
                ExtensionError::Config
            })?;

        config.try_deserialize().map_err(|err| {
            error!("Failed to deserialize config: {}", err);
            ExtensionError::Config
        })
    }

    pub(crate) fn trace_config(&self) {
        info!(
            "TON config. block_number: {}, endpoint: {}, heartbeat_sec: {}, masterchain req chunk: {}, client_retries: {}, client_retries_timeout_msec: {}",
            self.block_number,
            self.endpoint_address.to_base64_url(),
            self.heartbeat_timeout_sec,
            self.masterchain_blocks_chunk,
            self.ton_client_retries,
            self.ton_client_retries_timeout_msec
        );
    }
}
