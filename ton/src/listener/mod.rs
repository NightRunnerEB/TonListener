pub mod config;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use derive_more::Display;
use futures_util::{
    future::{join_all, select_all},
    FutureExt,
};
use log::{debug, error, warn};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    runtime::Runtime,
    sync::{
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
        Mutex,
    },
};
use tonlib::{
    address::TonAddress,
    cell::{ArcCell, CellParser},
    client::{TonBlockFunctions, TonClient, TonClientInterface},
    message::RawMessageUtils,
    tl::{BlockId, BlockIdExt, BlocksMasterchainInfo, BlocksShards, RawTransaction},
};
use wheel_timer::WheelTimer;

use transmitter_common::{
    data::{OpHash, OperationData, ProposalExecuted, Propose, ProtocolId, TransmitterMsgImpl},
    error::ExtensionError,
    extensions::{ListenerExtension, ServiceMessage},
    log_with_ctx,
};

use crate::{error::TonExtensionError, listener::config::TonListenerConfig, TonClientUser};

const MASTERCHAIN_ID: i32 = -1;
const MAX_COUNT_TX: usize = 15;
const WHEEL_SIZE: usize = 120;
const WHEEL_BLOCK_TIMEOUT_SEC: usize = 119;
const SHARD_FULL: i64 = -9223372036854775808;
const SHARD_ANALYSIS_DEPTH: i32 = 10;

impl ListenerExtension for TonListener {
    fn listen_for_proposals(&self) -> Result<(), ExtensionError> {
        self.listen_for_proposals()
    }

    fn get_service_msg_sender(&self) -> Result<UnboundedSender<ServiceMessage>, ExtensionError> {
        Ok(self.queue_sender.clone())
    }
}

#[derive(Display, Debug, Default, PartialEq)]
#[display("protocol_id: {}, meta: {}, nonce: {}, dest_chain_id: {}, protocol_address: {}, function_selector: {}, params: {}, reserved: {}",
    hex::encode(protocol_id),
    hex::encode(meta),
    hex::encode(nonce),
    hex::encode(dest_chain_id),
    hex::encode(protocol_address),
    hex::encode(function_selector),
    hex::encode(params),
    hex::encode(reserved))
]
struct TonProposeEvent {
    protocol_id: [u8; 32],
    meta: [u8; 32],
    nonce: [u8; 32],
    dest_chain_id: [u8; 32],
    protocol_address: Vec<u8>,
    function_selector: Vec<u8>,
    params: Vec<u8>,
    reserved: Vec<u8>,
}

impl TonProposeEvent {
    #[allow(clippy::wrong_self_convention)]
    fn to_propose(
        self,
        need_check: bool,
        src_op_tx_id: Vec<u8>,
        shard_block: BlockId,
        chain_id: u128,
    ) -> Propose {
        let block_number: u64 =
            shard_block.shard as u64 & 0xffffffff00000000 | shard_block.seqno as u64;
        let operation_data = OperationData {
            protocol_id: ProtocolId(self.protocol_id),
            meta: self.meta,
            src_block_number: block_number,
            src_op_tx_id,
            nonce: u64::from_be_bytes(
                *self.nonce.last_chunk::<8>().expect("Expected nonce last chunk to be"),
            ),
            src_chain_id: chain_id,
            dest_chain_id: u128::from_be_bytes(
                *self
                    .dest_chain_id
                    .last_chunk::<16>()
                    .expect("Expected dest_chain_id last chunk to be"),
            ),
            protocol_addr: self.protocol_address,
            function_selector: self.function_selector,
            params: self.params,
            reserved: self.reserved,
        };

        Propose {
            chain_id: operation_data.src_chain_id,
            need_check,
            operation_data,
            latest_block_id: block_number.to_string(),
        }
    }
}

pub(crate) struct TonListener {
    config: TonListenerConfig,
    allowed_protocols: Vec<[u8; 32]>,
    propose_sender: UnboundedSender<TransmitterMsgImpl>,
    queue_sender: UnboundedSender<ServiceMessage>,
    queue_receiver: Mutex<Option<UnboundedReceiver<ServiceMessage>>>,
    cache: Arc<Mutex<TonListenerCache>>,
}

struct TonListenerCache {
    timer: WheelTimer<BlockId>,
    processed: HashSet<BlockId>,
}

impl TonClientUser for TonListener {}

impl TonListener {
    pub(crate) fn new(
        config: TonListenerConfig,
        allowed_protocols: Vec<String>,
        propose_sender: UnboundedSender<TransmitterMsgImpl>,
    ) -> TonListener {
        let allowed_protocols = allowed_protocols
            .iter()
            .map(|p| {
                let mut pslice = [0_u8; 32];
                let bytes_to_write = p.as_bytes();
                let length_to_copy = bytes_to_write.len().min(pslice.len());
                pslice[..length_to_copy].copy_from_slice(&bytes_to_write[..length_to_copy]);
                pslice
            })
            .collect();
        let (queue_sender, queue_receiver) = unbounded_channel();
        let cache = Arc::new(Mutex::new(TonListenerCache {
            timer: WheelTimer::new(WHEEL_SIZE),
            processed: HashSet::new(),
        }));

        TonListener {
            config,
            allowed_protocols,
            propose_sender,
            queue_sender,
            queue_receiver: Mutex::new(Some(queue_receiver)),
            cache,
        }
    }

    fn listen_for_proposals(&self) -> Result<(), ExtensionError> {
        let tokio_runtime = Runtime::new().expect("Expected tokio runtime to be created");

        let futures = vec![
            self.remove_cached_block_ids().boxed(),
            self.listen_for_proposals_impl().boxed(),
            self.listen_for_service_msg().boxed(),
        ];
        let _ = tokio_runtime.block_on(select_all(futures));

        Ok(())
    }

    async fn remove_cached_block_ids(&self) -> Result<(), ExtensionError> {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let mut guard = self.cache.lock().await;
            let to_remove = guard.timer.tick();
            for block_id in to_remove {
                guard.processed.remove(&block_id);
            }
        }
    }

    async fn listen_for_service_msg(&self) -> Result<(), ExtensionError> {
        let client = self.get_ton_client(&self.config.ton_custom_config).await?;
        let masterchain_info = Self::get_masterchain_info(&client).await;
        let mut queue_receiver = self
            .queue_receiver
            .lock()
            .await
            .take()
            .expect("listen_for_proposals_impl is not reenterable");

        while let Some(msg) = queue_receiver.recv().await {
            self.on_service_message(
                msg,
                &client,
                masterchain_info.clone(),
                self.propose_sender.clone(),
            )
            .await
        }

        Ok(())
    }

    async fn listen_for_proposals_impl(&self) -> Result<(), ExtensionError> {
        self.config.trace_config();
        TonClient::set_log_verbosity_level(1);
        let client = self.get_ton_client(&self.config.ton_custom_config).await?;
        let mut block_number = self.config.block_number as i32;
        let mut masterchain_info = Self::get_masterchain_info(&client).await;
        let init_seqno = masterchain_info.last.seqno;
        let mut instant = Instant::now();
        loop {
            let numbers_to_process: Vec<_> = (block_number..masterchain_info.last.seqno).collect();
            for chunk in numbers_to_process.chunks(self.config.masterchain_blocks_chunk) {
                let curr_block = *chunk.first().expect("Expected curr_block to be");
                self.heart_bit(&mut instant, curr_block);
                self.process_blocks_chunk(&client, &masterchain_info, init_seqno, chunk).await;
            }
            block_number = masterchain_info.last.seqno;
            masterchain_info = Self::get_masterchain_info(&client).await;
        }
    }

    async fn on_service_message(
        &self,
        msg: ServiceMessage,
        client: &Arc<TonClient>,
        masterchain_info: BlocksMasterchainInfo,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) {
        match msg {
            ServiceMessage::ReadBlocks { block_number, .. } => {
                let mut instant = Instant::now();
                let init_seqno = masterchain_info.last.seqno;
                let numbers_to_process: Vec<_> = (block_number.0..block_number.1).collect();
                for chunk in numbers_to_process.chunks(self.config.masterchain_blocks_chunk) {
                    let curr_block = *chunk.first().expect("Expected curr_block to be");
                    self.heart_bit(&mut instant, curr_block);
                    self.process_blocks_chunk(client, &masterchain_info, init_seqno, chunk).await;
                }
            }
            ServiceMessage::ReadTx { tx_hash, .. } => {
                if let Err(err) = self.process_tx_msg(client.clone(), tx_hash, false, sender).await
                {
                    error!("Transaction failed: {}", err);
                }
            }
        }
    }

    async fn get_masterchain_info(client: &Arc<TonClient>) -> BlocksMasterchainInfo {
        loop {
            match client.get_masterchain_info().await {
                Ok((_, set_info)) => return set_info,
                Err(err) => error!("Failed to receive sequential master_chain_info: {}", err),
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    async fn process_blocks_chunk(
        &self,
        client: &Arc<TonClient>,
        info: &BlocksMasterchainInfo,
        init_seqno: i32,
        chunk: &[i32],
    ) {
        let sender = &self.propose_sender;
        join_all(chunk.iter().copied().map(|masterchain_seqno| async move {
            self.process_masterchain_block(
                client.clone(),
                info.clone(),
                masterchain_seqno,
                masterchain_seqno < init_seqno,
                sender.clone(),
            )
            .await;
        }))
        .await;
    }

    async fn process_masterchain_block(
        &self,
        client: Arc<TonClient>,
        info: BlocksMasterchainInfo,
        masterchain_seqno: i32,
        need_check: bool,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) {
        // trace!("Process masterchain block: {}", masterchain_seqno);
        let mut attempts = 0;
        while let Err(err) = self
            .process_masterchain_block_impl(
                client.clone(),
                info.clone(),
                masterchain_seqno,
                need_check,
                sender.clone(),
            )
            .await
        {
            attempts += 1;
            if attempts < self.config.ton_client_retries {
                let sleep_millis = self.config.ton_client_retries_timeout_msec;
                tokio::time::sleep(Duration::from_millis(sleep_millis)).await;
                continue;
            }
            error!(
                "Failed to process masterchain block: {} - in attempts: {}, error: {}",
                masterchain_seqno, attempts, err
            );
            break;
        }
    }

    async fn process_masterchain_block_impl(
        &self,
        client: Arc<TonClient>,
        info: BlocksMasterchainInfo,
        masterchain_seqno: i32,
        need_check: bool,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) -> Result<(), TonExtensionError> {
        let master_chain_block_id = BlockId {
            workchain: info.last.workchain,
            shard: info.last.shard,
            seqno: masterchain_seqno,
        };
        // debug!("Lookup masterchain block: {:?}", master_chain_block_id);
        let masterchain_block = client
            .lookup_block(1, &master_chain_block_id, 0, 0)
            .await
            .map_err(TonExtensionError::from)?;
        // debug!("Getting shards for block: {:?}", master_chain_block_id);
        let root_chain_shards =
            client.get_block_shards(&masterchain_block).await.map_err(TonExtensionError::from)?;
        let endpoint_address = &self.config.endpoint_address;
        let init_shard_block = &Self::get_shard_of_address(endpoint_address, root_chain_shards)
            .expect("Expected shard to be determined for endpoint_address");

        for i in 0..SHARD_ANALYSIS_DEPTH {
            let block_id = BlockId {
                workchain: init_shard_block.workchain,
                shard: init_shard_block.shard,
                seqno: init_shard_block.seqno - i,
            };
            // debug!("Lookup shardchain block: {:?}", block_id);
            let block_id_ext = match client.lookup_block(1, &block_id, 0, 0).await {
                Ok(block_id) => block_id,
                Err(err) => {
                    warn!("Failed to get block_id by: {:?}, error: {}", init_shard_block, err);
                    break;
                }
            };

            if !self.is_block_to_be_processed(&block_id_ext).await {
                break;
            }

            self.process_shard_block(
                client.clone(),
                masterchain_seqno,
                need_check,
                block_id_ext,
                sender.clone(),
            )
            .await?;
        }
        Ok(())
    }

    async fn is_block_to_be_processed(&self, block_id_ext: &BlockIdExt) -> bool {
        let mut guard = self.cache.lock().await;
        let block_id = block_id_ext.to_block_id();
        if guard.processed.contains(&block_id) {
            return false;
        }
        guard.processed.insert(block_id.clone());
        guard.timer.schedule(WHEEL_BLOCK_TIMEOUT_SEC, block_id);
        true
    }

    async fn process_shard_block(
        &self,
        client: Arc<TonClient>,
        masterchain_seqno: i32,
        need_check: bool,
        shard: BlockIdExt,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) -> Result<(), TonExtensionError> {
        // debug!("Get txs for chain block: {:?}", shard);
        let txs = client.get_shard_transactions(&shard).await.map_err(TonExtensionError::from)?;
        let endpoint_address = &self.config.endpoint_address;
        let txs: Vec<_> = txs
            .iter()
            .filter(|t| t.address.account_address == endpoint_address.to_string())
            .collect();
        if txs.is_empty() {
            return Ok(());
        }
        // debug!("txs are: {:?}", txs);
        self.process_txs(masterchain_seqno, need_check, txs, &shard.to_block_id(), sender).await?;
        Ok(())
    }

    async fn process_tx_msg(
        &self,
        client: Arc<TonClient>,
        tx_hash: String,
        need_check: bool,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) -> Result<(), TonExtensionError> {
        debug!("Processing single transaction: {}", tx_hash);

        let tx_hash_bytes = match STANDARD.decode(&tx_hash) {
            Ok(tx_hash_bytes) => tx_hash_bytes,
            Err(err) => {
                error!("Transaction hash is incorrect: {}", err);
                return Ok(());
            }
        };

        let block_id = BlockId {
            workchain: 0,
            shard: 0,
            seqno: 0,
        };

        let mut last_transaction_id =
            client.get_account_state(&self.config.endpoint_address).await?.last_transaction_id;

        loop {
            let txs = client
                .get_raw_transactions_v2(
                    &self.config.endpoint_address,
                    &last_transaction_id,
                    MAX_COUNT_TX,
                    false,
                )
                .await?;

            if let Some(tx) =
                txs.transactions.iter().find(|tx| tx.transaction_id.hash == tx_hash_bytes)
            {
                let shard_block =
                    client.lookup_block(2, &block_id, tx.transaction_id.lt, 0).await?;

                let block = client.get_block_header(&shard_block).await?;
                let mut masterchain_seqno = block.min_ref_mc_seqno;

                let mut attempt = 0;

                while attempt < 10 {
                    let master_chain_block_id = BlockId {
                        workchain: MASTERCHAIN_ID,
                        shard: SHARD_FULL,
                        seqno: masterchain_seqno,
                    };

                    let masterchain_block = client
                        .lookup_block(1, &master_chain_block_id, 0, 0)
                        .await
                        .map_err(TonExtensionError::from)?;

                    let block_shards = client.get_block_shards(&masterchain_block).await?;
                    if block_shards.shards.iter().any(|shard| shard.seqno == shard_block.seqno) {
                        self.process_tx_impl(
                            tx,
                            need_check,
                            masterchain_seqno,
                            &shard_block.to_block_id(),
                            sender,
                        )
                        .await;
                        return Ok(());
                    }
                    attempt += 1;
                    masterchain_seqno += 1;
                }
                error!("Transaction {} not completed", tx_hash);
                return Ok(());
            }

            if txs.transactions.len() < MAX_COUNT_TX {
                break;
            }

            last_transaction_id = txs.previous_transaction_id;
        }

        error!("Transaction not found: {}", hex::encode(&tx_hash));
        Ok(())
    }

    async fn process_txs(
        &self,
        masterchain_seqno: i32,
        need_check: bool,
        txs: Vec<&RawTransaction>,
        shard_block: &BlockId,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) -> Result<(), TonExtensionError> {
        for tx in &txs {
            self.process_tx_impl(tx, need_check, masterchain_seqno, shard_block, sender.clone())
                .await;
        }
        Ok(())
    }

    async fn process_tx_impl(
        &self,
        tx: &RawTransaction,
        need_check: bool,
        masterchain_seqno: i32,
        shard_block: &BlockId,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) {
        for msg in &tx.out_msgs {
            if let Ok(cell) = msg.get_raw_data_cell() {
                if let Ok(propose) = try_load_propose_event(cell.parser()) {
                    if self.allowed_protocols.contains(&propose.protocol_id) {
                        Self::on_propose_event(
                            propose,
                            tx.transaction_id.hash.clone(),
                            masterchain_seqno as u64,
                            need_check,
                            self.config.chain_id,
                            shard_block.clone(),
                            sender.clone(),
                        );
                    }
                } else if let Ok(op_executed_event) = try_load_op_executed_event(cell.parser()) {
                    Self::on_op_executed_event(
                        op_executed_event,
                        need_check,
                        masterchain_seqno,
                        sender.clone(),
                    );
                }
            }
        }
    }

    fn on_propose_event(
        ton_propose_event: TonProposeEvent,
        src_op_tx_id: Vec<u8>,
        src_op_block_number: u64,
        need_check: bool,
        chain_id: u128,
        shard_block: BlockId,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) {
        let proposal =
            ton_propose_event.to_propose(need_check, src_op_tx_id.clone(), shard_block, chain_id);
        let op_hash = Some(hex::encode(proposal.operation_data.op_hash_with_message()));
        log_with_ctx!(
            debug,
            op_hash,
            "Proposal has been caught, masterchain block: {}, proposal: {}",
            src_op_block_number,
            proposal
        );

        sender.send(TransmitterMsgImpl::Propose(proposal)).expect("Expected propose to be sent");
    }

    fn on_op_executed_event(
        op_executed_event: TonOpExecutedEvent,
        need_check: bool,
        masterchain_seqno: i32,
        sender: UnboundedSender<TransmitterMsgImpl>,
    ) {
        log_with_ctx!(
            debug,
            Some(hex::encode(op_executed_event.op_hash)),
            "Operation executed event has been caught: {}",
            op_executed_event
        );
        sender
            .send(TransmitterMsgImpl::ProposalExecuted(ProposalExecuted {
                need_check,
                last_watched_block: masterchain_seqno.to_string(),
                op_hash: op_executed_event.op_hash,
                executor: vec![],
            }))
            .expect("Expected operation executed to be sent")
    }

    fn get_shard_of_address(
        address: &TonAddress,
        blocks_shards: BlocksShards,
    ) -> Option<BlockIdExt> {
        let address = *address
            .hash_part
            .first_chunk::<8>()
            .expect("Expected ton address to contain at least 8 bytes");
        let address_8_bytes = u64::from_be_bytes(address);
        let mut pos = None;
        for (index, shard) in blocks_shards.shards.iter().enumerate() {
            let mut shard = shard.shard as u64;
            let mut shift_count: i32 = 0;
            assert_ne!(shard, 0);
            loop {
                let do_break = shard & 1 == 1;
                shard >>= 1;
                shift_count += 1;
                if do_break {
                    break;
                }
            }
            if shard == address_8_bytes >> shift_count {
                pos = Some(index);
                break;
            }
        }
        pos.map(|pos| blocks_shards.shards[pos].clone())
    }

    fn heart_bit(&self, instant: &mut Instant, masterchain_seqno: i32) {
        let new_instant = Instant::now();
        if new_instant.duration_since(*instant)
            > Duration::from_secs(self.config.heartbeat_timeout_sec)
        {
            debug!("Heart beat. masterchain seqno is being processed: {}", masterchain_seqno);
            *instant = new_instant;
        }
    }
}

struct TonCellDecoder;

impl TonCellDecoder {
    fn load_bytes(cell: ArcCell) -> Result<Vec<u8>, TonExtensionError> {
        let mut bytes = vec![];
        Self::load_bytes_impl(cell, &mut bytes)?;
        Ok(bytes)
    }

    fn load_bytes_impl(cell: ArcCell, bytes: &mut Vec<u8>) -> Result<(), TonExtensionError> {
        let bit_len = cell.bit_len();
        if bit_len == 0 {
            return Ok(());
        }
        let mut cell_parser = cell.parser();
        let bytes_read = cell_parser.load_bytes(bit_len / 8).map_err(TonExtensionError::from)?;
        bytes.extend(bytes_read);
        if let Ok(cell) = cell_parser.next_reference() {
            Self::load_bytes_impl(cell, bytes)?;
        }
        Ok(())
    }
}

fn try_load_propose_event(
    mut cell_parser: CellParser,
) -> Result<TonProposeEvent, TonExtensionError> {
    let mut propose = TonProposeEvent::default();
    let opcode = cell_parser.load_u32(32).map_err(TonExtensionError::from)?;
    if opcode != 0x9ed365f1 {
        //warn!("Failed to read propose data cell: unexpected opcode {:x}", opcode);
        return Err(TonExtensionError::MalformedData(
            "opcode".to_string(),
            format!("{:x}", opcode),
        ));
    }
    propose.protocol_id = *cell_parser
        .load_bytes(32)
        .map_err(TonExtensionError::from)?
        .first_chunk::<32>()
        .expect("Expected first chunk of protocol_id to be");
    propose.meta = *cell_parser
        .load_bytes(32)
        .map_err(TonExtensionError::from)?
        .first_chunk::<32>()
        .expect("Expected first chunk of meta to be");
    propose.nonce = *cell_parser
        .load_bytes(32)
        .map_err(TonExtensionError::from)?
        .first_chunk::<32>()
        .expect("Expected first chunk of nonce to be");
    let dest_chain_id_cell = cell_parser.next_reference().map_err(TonExtensionError::from)?;
    let mut parser = dest_chain_id_cell.parser();
    propose.dest_chain_id = *parser
        .load_bytes(32)
        .map_err(TonExtensionError::from)?
        .first_chunk::<32>()
        .expect("Expected first chunk of dest_chain_id to be");
    let protocol_address_cell = parser.next_reference().map_err(TonExtensionError::from)?;
    let function_selector_cell = parser.next_reference().map_err(TonExtensionError::from)?;
    let params_cell = parser.next_reference().map_err(TonExtensionError::from)?;
    let reserved_cell = parser.next_reference().map_err(TonExtensionError::from)?;
    let mut parser = protocol_address_cell.parser();
    propose.protocol_address = parser.load_bytes(32).map_err(TonExtensionError::from)?;
    let mut parser = function_selector_cell.parser();
    propose.function_selector = load_function_selector(&mut parser)?;
    propose.params = TonCellDecoder::load_bytes(params_cell)?;
    propose.reserved = TonCellDecoder::load_bytes(reserved_cell)?;
    Ok(propose)
}

#[derive(Display, Debug, PartialEq)]
#[display("op_hash: {}, address: {}", hex::encode(op_hash), address)]
struct TonOpExecutedEvent {
    op_hash: OpHash,
    address: TonAddress,
}

impl Default for TonOpExecutedEvent {
    fn default() -> Self {
        TonOpExecutedEvent {
            op_hash: [0; 32],
            address: TonAddress::NULL,
        }
    }
}

fn try_load_op_executed_event(
    mut cell_parser: CellParser,
) -> Result<TonOpExecutedEvent, TonExtensionError> {
    let opcode = cell_parser.load_u32(32).map_err(TonExtensionError::from)?;
    if opcode != 0x5ea01194 {
        return Err(TonExtensionError::MalformedData(
            "opcode".to_string(),
            format!("{:x}", opcode),
        ));
    };
    let op_hash = *cell_parser
        .load_bytes(32)
        .map_err(TonExtensionError::from)?
        .first_chunk::<32>()
        .expect("Expected first chunk of op_hash to be");
    let _success = cell_parser.load_bit()?;
    let address = cell_parser.next_reference()?.parser().load_address()?;
    Ok(TonOpExecutedEvent { op_hash, address })
}

fn load_function_selector(cell_parser: &mut CellParser) -> Result<Vec<u8>, TonExtensionError> {
    let function_selector_type = cell_parser.load_u8(8).map_err(TonExtensionError::from)?;
    let function_selector_len = cell_parser.load_u8(8).map_err(TonExtensionError::from)?;
    let function_selector =
        cell_parser.load_bytes(function_selector_len as usize).map_err(TonExtensionError::from)?;
    let mut resulting_function_selector = vec![function_selector_type, function_selector_len];
    resulting_function_selector.extend(function_selector);
    Ok(resulting_function_selector)
}

#[cfg(test)]
mod test {
    use tonlib::{
        address::TonAddress,
        message::RawMessageUtils,
        tl::{AccountAddress, BlockIdExt, BlocksShards, MsgData::Raw, RawMessage},
    };

    use crate::listener::{
        try_load_op_executed_event, try_load_propose_event, TonListener, TonOpExecutedEvent,
        TonProposeEvent,
    };

    #[test]
    fn test_get_shard_of_address() {
        let shard_20 = BlockIdExt {
            workchain: 0,
            shard: 2305843009213693952, // 20 00_0 00
            seqno: 46029182,
            root_hash: "wVnuhLToOaFq9Bnt2/yAyS0ouhsYPQGhH26Mj0YV2ek=".to_string(),
            file_hash: "9nvk81KSk65xB6uGOmgjqE91ZeTjRjCZhQtUYlt7q84=".to_string(),
        };
        let shard_60 = BlockIdExt {
            workchain: 0,
            shard: 6917529027641081856, // 60 01_0 40
            seqno: 46035724,
            root_hash: "cMaZh1sVwn/gZjIz8pfR6of05jJiNB8zKNM/GFuPhoM=".to_string(),
            file_hash: "SZNaml+/jveWInBeJbXof4MW/wrO1Id2k5UyLLo5/VM=".to_string(),
        };
        let shard_90 = BlockIdExt {
            workchain: 0,
            shard: -8070450532247928832, // 90 100_ 80
            seqno: 46000850,
            root_hash: "Rh/c5i41mxHLgDMQe3vOSNNcqhHrV+dqNbtnZDotg20=".to_string(),
            file_hash: "O1GaKNCf5IvluhQzcztnCwPYS14YWGltj4ib1HgHmP4=".to_string(),
        };
        let shard_b0 = BlockIdExt {
            workchain: 0,
            shard: -5764607523034234880, // B0 101_ A0
            seqno: 45999631,
            root_hash: "prUtjZVIFawqzVxgPE0l6jU+7K5uiwBf8M3esmhS82g=".to_string(),
            file_hash: "BhG1Vbk+Kb5K9SsfIpIj6/4zElkPfd9cAgfV4V1r4Is=".to_string(),
        };
        let shard_e0 = BlockIdExt {
            workchain: 0,
            shard: -2305843009213693952, // E0 11_0 C0
            seqno: 46029434,
            root_hash: "Mll5kgT6aW4ErBv7tDXNzPkwzbJKuBENUTLu219u26w=".to_string(),
            file_hash: "w3TGRkh2ALTMGeC9HU0gUIeGflg3//6XbT9/87LDla0=".to_string(),
        };
        let block_shards = BlocksShards {
            shards: vec![
                shard_20.clone(),
                shard_60.clone(),
                shard_90.clone(),
                shard_b0.clone(),
                shard_e0.clone(),
            ],
        };
        let input: &str = "EQBGz5W-uSafCn6dQHy8xngUwyINlrhzdr8hjuGC_W3oaCU3";
        let address = TonAddress::from_base64_url(input).unwrap();
        let shard = TonListener::get_shard_of_address(&address, block_shards.clone()).unwrap();
        assert_eq!(shard_60, shard);

        let input: &str = "0QCm6MwqgzLTu5sYZH10LeucTU0_KuB40jKd5AsGOKckYxVc";
        let address = TonAddress::from_base64_url(input).unwrap();
        let shard = TonListener::get_shard_of_address(&address, block_shards.clone()).unwrap();
        assert_eq!(shard_b0, shard);

        let input: &str = "EQDAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKrF";
        let address = TonAddress::from_base64_url(input).unwrap();
        let shard = TonListener::get_shard_of_address(&address, block_shards.clone()).unwrap();
        assert_eq!(shard_e0, shard);
    }

    #[test]
    fn test_decode_operation_executed() {
        let raw_message = RawMessage {
            source: AccountAddress {
                account_address: "EQDCTls5j5CQA9W-6nO0lHAcXutm_4OImoOIX7akiH6OaPhq".to_string(),
            },
            destination: AccountAddress {
                account_address: "".to_string(),
            },
            value: 0,
            fwd_fee: 0,
            ihr_fee: 0,
            created_lt: 49917477000002,
            body_hash: vec![
                125, 88, 30, 172, 142, 117, 116, 95, 106, 69, 42, 44, 201, 52, 101, 185, 255, 10,
                40, 74, 53, 35, 214, 161, 101, 90, 93, 39, 161, 104, 123, 25,
            ],
            msg_data: Raw {
                body: hex::decode(
                    "b5ee9c7201010201004c0001495ea01194cc9f65e9cb046918e55762b62aaa54c2349aa4505a65925bb94be0c1f9e99b36c0010043801086aab13f80c3b585c4c85dee04b8443be29b7e02966bd69febbb20442b241870",
                )
                .unwrap(),
                init_state: vec![],
            },
        };
        let cell = (&raw_message).get_raw_data_cell().unwrap();
        let parser = cell.parser();
        let op_executed = try_load_op_executed_event(parser).unwrap();
        assert_eq!(op_executed, TonOpExecutedEvent {
            op_hash: *b"\xcc\x9f\x65\xe9\xcb\x04\x69\x18\xe5\x57\x62\xb6\x2a\xaa\x54\xc2\x34\x9a\xa4\x50\x5a\x65\x92\x5b\xb9\x4b\xe0\xc1\xf9\xe9\x9b\x36",
            address: TonAddress::from_base64_url("EQCENVWJ_AYdrC4mQu9wJcIh3xTb8BSzXrT_XdkCIVkgw7zD").unwrap(),
        });
    }

    #[test]
    fn test_decode_ton_propose() {
        let raw_message = RawMessage {
            source: AccountAddress {
                account_address: "EQDCTls5j5CQA9W-6nO0lHAcXutm_4OImoOIX7akiH6OaPhq".to_string(),
            },
            destination: AccountAddress {
                account_address: "".to_string(),
            },
            value: 0,
            fwd_fee: 0,
            ihr_fee: 0,
            created_lt: 49917477000002,
            body_hash: vec![
                125, 88, 30, 172, 142, 117, 116, 95, 106, 69, 42, 44, 201, 52, 101, 185, 255, 10,
                40, 74, 53, 35, 214, 161, 101, 90, 93, 39, 161, 104, 123, 25,
            ],
            msg_data: Raw {
                body: hex::decode("b5ee9c7241020b010001a60001c89ed365f170686f746f6e2d676f76000000000\
                000000000000000000000000000000000000000000000000000000000000000000000000000000000000\
                000000000000001000000000000000000000000000000000000000000000000000000000000000d01044\
                000000000000000000000000000000000000000000000000000000000000000010203040500400000000\
                0000000000000000018f0991da09f7c3595ba37aea4dbfe92c37ba237004400200000000000000000000\
                0000000000000000000000000000000000000ba966e5f014000000000000000000000000000000000000\
                000000000000000000000000000010600000240000000000000000000000000000000000000000000000\
                000000000000000000207080140000000000000000000000000000000000000000000000000000000000\
                000000309014000000000000000000000000000000000000000000000000000000000000000050a00400\
                000000000000000000000000000000000000000000000000000000000000004004000000000000000000\
                000000000000000000000000000000000000000000000069860861f").unwrap(),
                init_state: vec![],
            },
        };
        let cell = (&raw_message).get_raw_data_cell().unwrap();
        let parser = cell.parser();
        let propose = try_load_propose_event(parser).unwrap();
        let protocol_id =
            *hex::decode("70686f746f6e2d676f7600000000000000000000000000000000000000000000")
                .unwrap()
                .first_chunk()
                .unwrap();
        let meta = *hex::decode("0000000000000000000000000000000000000000000000000000000000000001")
            .unwrap()
            .first_chunk()
            .unwrap();
        let nonce =
            *hex::decode("000000000000000000000000000000000000000000000000000000000000000d")
                .unwrap()
                .first_chunk()
                .unwrap();
        let dest_chain_id =
            *hex::decode("0000000000000000000000000000000000000000000000000000000000000001")
                .unwrap()
                .first_chunk()
                .unwrap();
        let protocol_address =
            hex::decode("00000000000000000000000018f0991da09f7c3595ba37aea4dbfe92c37ba237")
                .unwrap();
        let function_selector =
            hex::decode("002000000000000000000000000000000000000000000000000000000000ba966e5f")
                .unwrap();
        let params = hex::decode(
            "0000000000000000000000000000000000000000000000000000000000000001\
            0000000000000000000000000000000000000000000000000000000000000002\
            0000000000000000000000000000000000000000000000000000000000000003\
            0000000000000000000000000000000000000000000000000000000000000004",
        )
        .unwrap();
        let reserved = vec![];
        assert_eq!(
            propose,
            TonProposeEvent {
                protocol_id,
                meta,
                nonce,
                dest_chain_id,
                protocol_address,
                function_selector,
                params,
                reserved
            }
        );
    }
}
