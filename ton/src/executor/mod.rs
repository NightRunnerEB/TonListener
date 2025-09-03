pub(crate) mod config;
pub(crate) mod data;
mod encoder;
#[cfg(test)]
mod tests;

use data::MessageInfoInternal;
use encoder::TonCellEncoder;
use futures_util::StreamExt;
use log::info;
use nacl::sign::signature;
use std::sync::Arc;
use tokio::{
    runtime::Runtime,
    sync::{
        mpsc::{UnboundedReceiver, UnboundedSender},
        Mutex,
    },
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonlib::{
    address::TonAddress,
    cell::{BagOfCells, Cell, CellBuilder},
    client::{TonClient, TonClientInterface},
    contract::{TonContract, TonContractFactory, TonContractInterface},
    message::TonMessageError,
    mnemonic::KeyPair,
};

use transmitter_common::{
    data::SignedOperation,
    error::ExtensionError,
    extensions::{OperationExecutor, OperationStatus},
    log_with_ctx,
};

use crate::{
    error::TonExtensionError,
    executor::{
        config::TonExecutorConfig,
        data::{Message, MessageInfoCommon, MessageInfoExternalIn},
    },
    TonClientUser,
};

pub(crate) struct TonExecutor {
    pub(crate) config: TonExecutorConfig,
    pub(crate) op_stat_sender: UnboundedSender<OperationStatus>,
    pub(crate) op_sender: UnboundedSender<SignedOperation>,
    pub(crate) op_receiver: Mutex<Option<UnboundedReceiver<SignedOperation>>>,
}

impl OperationExecutor for TonExecutor {
    fn execute_operations(&self) -> Result<(), ExtensionError> {
        self.execute_operations()
    }

    fn get_signed_op_sender(&self) -> Result<UnboundedSender<SignedOperation>, ExtensionError> {
        Ok(self.op_sender.clone())
    }
}

impl MessageInfoInternal {}

impl TonClientUser for TonExecutor {}

impl TonExecutor {
    fn execute_operations(&self) -> Result<(), ExtensionError> {
        TonClient::set_log_verbosity_level(1);
        let tokio_runtime = Runtime::new().expect("Expected to create tokio runtime");
        tokio_runtime.block_on(self.execute_operations_impl())
    }

    fn trace_config(config: &TonExecutorConfig) {
        use base64::Engine as _;
        let executor =
            base64::engine::general_purpose::URL_SAFE.encode(&config.key_pair.public_key);
        info!(
            "endpoint_address: {}, highload_wallet_address: {}, executor: {:?}, ton_custom_config: {}, default_tx_price_nton: {}",
            config.endpoint_address, config.highload_wallet_address, executor, config.ton_custom_config, config.default_tx_price_nton
        );
    }

    async fn execute_operations_impl(&self) -> Result<(), ExtensionError> {
        Self::trace_config(&self.config);
        let client = self.get_ton_client(&self.config.ton_custom_config).await?;
        let contract_factory =
            TonContractFactory::builder(&client).build().await.map_err(|err| {
                let err = format!("Failed to build contract factory: {}", err);
                ExtensionError::Custom(err)
            })?;
        let contract = contract_factory.get_contract(&self.config.highload_wallet_address);
        let receiver = self.op_receiver.lock().await.take().expect("Expected to get receiver");
        UnboundedReceiverStream::new(receiver)
            .for_each_concurrent(None, |op| async { self.process_operation(&contract, op).await })
            .await;
        Ok(())
    }

    async fn process_operation(&self, contract: &TonContract, signed_operation: SignedOperation) {
        let op_hash = signed_operation.operation_data.op_hash_with_message();
        match self.process_operation_impl(contract, signed_operation).await {
            Ok(()) => self
                .op_stat_sender
                .send(OperationStatus::executed(op_hash))
                .expect("Expected to send operation status"),
            Err(err) => {
                log_with_ctx!(
                    error,
                    Some(hex::encode(op_hash)),
                    "Failed to process operation: {}",
                    err
                );
                self.op_stat_sender
                    .send(OperationStatus::failed(op_hash, format!("{}", err)))
                    .expect("Expected to send operation status");
            }
        }
    }

    async fn process_operation_impl(
        &self,
        contract: &TonContract,
        signed_operation: SignedOperation,
    ) -> Result<(), TonExtensionError> {
        let log_ctx = Some(hex::encode(signed_operation.operation_data.op_hash_with_message()));

        let execute_operation_cell = TonCellEncoder::encode_execute_operation(signed_operation)
            .map_err(TonExtensionError::from)?;
        let message = Message {
            info: MessageInfoCommon::Internal(MessageInfoInternal::from(&self.config)),
            init: None,
            body: execute_operation_cell,
        };
        let enpoint_message =
            TonCellEncoder::encode_message_relaxed(message).map_err(TonExtensionError::from)?;

        let mut msg_builder = CellBuilder::new();
        let msg = TonCellEncoder::encode_external_message(&mut msg_builder, enpoint_message)
            .map_err(TonExtensionError::from)?;

        let signed_body =
            Self::sign_message(msg, &self.config.key_pair).map_err(TonExtensionError::from)?;

        let hlw_message = Message {
            info: MessageInfoCommon::ExternalIn(MessageInfoExternalIn {
                src: TonAddress::NULL,
                dest: self.config.highload_wallet_address.clone(),
                import_fee: 0,
            }),
            init: None,
            body: signed_body.clone(),
        };

        let hlw_message_cell =
            TonCellEncoder::encode_message_relaxed(hlw_message).map_err(TonExtensionError::from)?;
        log_with_ctx!(trace, log_ctx, "Message cell to send: {:?}", hlw_message_cell);
        let root_hash = hlw_message_cell.cell_hash();
        let bag_of_cells = BagOfCells::new(&[Arc::new(hlw_message_cell)]);
        let data_to_send = bag_of_cells.serialize(true).map_err(TonExtensionError::from)?;
        let data_to_send_trace = base64::engine::general_purpose::STANDARD.encode(&data_to_send);
        log_with_ctx!(trace, log_ctx, "data_to_send: {}", data_to_send_trace);
        let hash = contract
            .factory()
            .client()
            .send_raw_message_return_hash(&data_to_send)
            .await
            .map_err(TonExtensionError::from)?;
        use base64::Engine as _;
        log_with_ctx!(
            debug,
            log_ctx,
            "body hash: {}, tx hash: {}",
            hex::encode(root_hash.as_ref()),
            base64::engine::general_purpose::STANDARD.encode(&hash)
        );
        Ok(())
    }

    fn sign_message(external_body: Cell, key_pair: &KeyPair) -> Result<Cell, TonMessageError> {
        let message_hash = external_body.cell_hash();
        let sig = signature(message_hash.as_slice(), key_pair.secret_key.as_slice())
            .map_err(|e| TonMessageError::NaclCryptographicError(e.message))?;
        let mut body_builder = CellBuilder::new();
        body_builder.store_slice(sig.as_slice())?;
        body_builder.store_child(external_body)?;
        Ok(body_builder.build()?)
    }
}
