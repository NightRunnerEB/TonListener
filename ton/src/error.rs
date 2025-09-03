use thiserror::Error;
use tonlib::{cell::TonCellError, client::TonClientError, message::TonMessageError};

use transmitter_common::error::ExtensionError;

#[derive(Debug, Error)]
pub enum TonExtensionError {
    #[error("Ton client error: {}", _0)]
    TonClient(#[from] TonClientError),
    #[error("Ton cell error: {0}")]
    TonCell(#[from] TonCellError),
    #[error("Ton message error: {0}")]
    TonMessage(#[from] TonMessageError),
    #[error("Malformed data, key: {0}, data: {1}")]
    MalformedData(String, String),
}

impl From<TonExtensionError> for ExtensionError {
    fn from(value: TonExtensionError) -> Self {
        ExtensionError::Custom(value.to_string())
    }
}
