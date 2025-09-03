mod error;
mod executor;
mod listener;

use serde::{de::Error, Deserialize, Deserializer};
use std::{
    io::Read,
    sync::{Arc, OnceLock},
};
use tokio::sync::{
    mpsc::{unbounded_channel, UnboundedSender},
    Mutex,
};
use tonlib::{
    address::TonAddress,
    client::{TonClient, TonClientBuilder, TonConnectionParams},
};
use transmitter_common::{data::TransmitterMsgImpl, error::ExtensionError};

use transmitter_common::extensions::{OperationExecutor, OperationStatus, ListenerExtension};

use crate::{
    error::TonExtensionError,
    executor::{config::TonExecutorConfig, TonExecutor},
    listener::{config::TonListenerConfig, TonListener},
};

static ENV_LOGGER_INIT: OnceLock<()> = OnceLock::new();
static TON_LISTENER: OnceLock<TonListener> = OnceLock::new();
static TON_EXECUTOR: OnceLock<TonExecutor> = OnceLock::new();

#[allow(improper_ctypes_definitions)]
#[no_mangle]
pub extern "C" fn get_executor(
    listener_config_path: &str,
    op_stat_sender: UnboundedSender<OperationStatus>,
) -> &'static dyn OperationExecutor {
    ENV_LOGGER_INIT.get_or_init(env_logger::init);
    TON_EXECUTOR.get_or_init(|| {
        let config = TonExecutorConfig::try_from_path(listener_config_path).unwrap_or_else(|_| {
            panic!("Failed to load ton_config from config path_str: {}", listener_config_path)
        });
        let (sender, receiver) = unbounded_channel();
        TonExecutor {
            config,
            op_stat_sender,
            op_sender: sender,
            op_receiver: Mutex::new(Some(receiver)),
        }
    })
}

#[allow(improper_ctypes_definitions)]
#[no_mangle]
pub extern "C" fn get_listener(
    listener_config_path: &str,
    allowed_protocols: Vec<String>,
    sender: Option<UnboundedSender<TransmitterMsgImpl>>,
) -> &'static dyn ListenerExtension {
    ENV_LOGGER_INIT.get_or_init(env_logger::init);
    TON_LISTENER.get_or_init(|| {
        let ton_config =
            TonListenerConfig::try_from_path(listener_config_path).unwrap_or_else(|_| {
                panic!("Failed to load ton_config from config path_str: {}", listener_config_path)
            });
        TonListener::new(ton_config, allowed_protocols, sender.unwrap())
    })
}

fn deserialize_ton_address<'de, D>(deserializer: D) -> Result<TonAddress, D::Error>
where D: Deserializer<'de> {
    let address_str = String::deserialize(deserializer)
        .map_err(|err| Error::custom(format!("Failed to deserialize address_str: {}", err)))?;
    TonAddress::from_base64_url(&address_str).map_err(|err| {
        Error::custom(format!("Malformed ton_address:{}, error: {}", address_str, err))
    })
}

#[async_trait::async_trait]
trait TonClientUser {
    async fn get_ton_client(
        &self,
        config_path: &str,
    ) -> Result<Arc<TonClient>, ExtensionError> {
        let mut custom_config_file =
            std::fs::File::open(config_path).map_err(ExtensionError::from)?;
        let mut custom_config = String::new();
        custom_config_file.read_to_string(&mut custom_config).map_err(ExtensionError::from)?;
        Ok(Arc::new(
            TonClientBuilder::new()
                .with_connection_params(&TonConnectionParams {
                    config: custom_config,
                    blockchain_name: None,
                    use_callbacks_for_network: false,
                    ignore_cache: false,
                    keystore_dir: None,
                    notification_queue_length: 1000,
                    concurrency_limit: 100000000000,
                })
                .with_pool_size(10)
                .build()
                .await
                .map_err(TonExtensionError::from)
                .map_err(ExtensionError::from)?,
        ))
    }
}
