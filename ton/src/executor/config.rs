use config::{Config, File};
use log::{error, info};
use serde::{de::Error, Deserialize, Deserializer};
use tonlib::{address::TonAddress, mnemonic, mnemonic::KeyPair};

use transmitter_common::error::ExtensionError;

use crate::deserialize_ton_address;

#[derive(Deserialize, Clone)]
pub(crate) struct TonExecutorConfig {
    #[serde(deserialize_with = "deserialize_ton_address", alias = "tonendpoint")]
    pub(crate) endpoint_address: TonAddress,
    #[serde(deserialize_with = "deserialize_ton_address")]
    pub(crate) highload_wallet_address: TonAddress,
    #[serde(deserialize_with = "deserialize_ton_key", alias = "tonmnemonic")]
    pub(crate) key_pair: KeyPair,
    pub(crate) ton_custom_config: String,
    pub(crate) default_tx_price_nton: u64,
}

impl TonExecutorConfig {
    pub(crate) fn try_from_path(config: &str) -> Result<TonExecutorConfig, ExtensionError> {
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
}

fn deserialize_ton_key<'de, D>(deserializer: D) -> Result<KeyPair, D::Error>
where D: Deserializer<'de> {
    let mnemonic_str = String::deserialize(deserializer)
        .map_err(|err| Error::custom(format!("Failed to deserialize mnemonic_str: {}", err)))?;
    mnemonic::Mnemonic::from_str(&mnemonic_str, &None)
        .map_err(|err| Error::custom(format!("Failed initialize mnemonic from str: {}", err)))?
        .to_key_pair()
        .map_err(|err| Error::custom(format!("Failed get key_pair from mnemonic: {}", err)))
}
