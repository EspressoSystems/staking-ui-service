//! Input data from L1.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::Arc,
    time::Duration,
};

use alloy::primitives::BlockHash;
use async_lock::{RwLock, RwLockUpgradableReadGuard, RwLockWriteGuard};
use derive_more::{Deref, DerefMut};
use espresso_types::{PubKey, v0_3::COMMISSION_BASIS_POINTS};
use futures::{
    future::join_all,
    stream::{Stream, StreamExt},
};
use hotshot_contract_adapter::{
    sol_types::{
        RewardClaim::RewardClaimEvents,
        StakeTableV3::{StakeTableV3Events, ValidatorRegistered},
        StakeTableV4::{ConsensusKeysUpdatedV4, SlhDsaKeyUpdated, ValidatorRegisteredV4},
    },
    stake_table::{SlhDsaKeyBytes, StakeTableSolError},
};
use hotshot_types::{light_client::StateVerKey, signature_key::BLSPubKey, slh_dsa::SlhDsaPubKey};
use serde::Serialize;
use tokio::time::sleep;
use tracing::instrument;

use crate::{
    error::{Error, Result, ensure},
    input::l1::metadata::{METADATA_REFRESH_BLOCKS, MetadataFetcher},
    metrics::{self, PrometheusMetrics},
    types::{
        common::{
            Address, Delegation, ESPTokenAmount, L1BlockId, L1BlockInfo, NodeExit, NodeMetadata,
            NodeSetEntry, PendingWithdrawal, Ratio, Timestamp, Withdrawal,
        },
        global::{FullNodeSetDiff, FullNodeSetSnapshot, FullNodeSetUpdate},
        wallet::{WalletDiff, WalletSnapshot, WalletUpdate},
    },
};

pub mod decaf;
pub mod metadata;
pub mod options;
pub mod provider;
mod rpc_catchup;
mod rpc_stream;
pub mod switching_transport;

pub use rpc_catchup::RpcCatchup;
pub use rpc_stream::RpcStream;
pub mod testing;

/// In-memory state populated by the L1 input source.
#[derive(Clone, Debug)]
pub struct State<S, M> {
    /// Information about each L1 block since the finalized one.
    ///
    /// This forms a chain of updates and snapshots dating back to the persisted/finalized snapshot.
    /// These blocks are kept in order, corresponding 1:1 with L1 blocks. As such, `blocks[i]`
    /// corresponds to the state after L1 block `finalized + i` (where the finalized block is
    /// always `blocks[0].block.number`).
    ///
    /// This list always contains at least one entry: `blocks[0]` is the finalized state. This is
    /// either loaded from persistent storage on startup, or initialized to a genesis state.
    blocks: Vec<BlockData>,

    /// Maps L1 block hash to block number for all blocks in `blocks`.
    blocks_by_hash: HashMap<BlockHash, u64>,

    /// Persistent storage handle.
    storage: S,

    /// Interface for downloading node metadata from third-party URIs.
    metadata_fetcher: M,

    /// Prometheus metrics.
    metrics: PrometheusMetrics,
}

impl<S: L1Persistence, M: MetadataFetcher> State<S, M> {
    /// Create a new L1 input data source.
    ///
    /// Previously saved state will be loaded from `storage` if possible. If there is no previous
    /// state in storage, the given genesis state will be used.
    pub async fn new(
        mut storage: S,
        metadata_fetcher: M,
        genesis: Snapshot,
        catchup: &impl L1Catchup,
        metrics: PrometheusMetrics,
    ) -> Result<Self> {
        let mut state = match storage.finalized_snapshot().await? {
            Some(snapshot) => {
                tracing::info!(?snapshot.block, "starting from saved snapshot");
                snapshot
            }
            None => {
                tracing::info!(?genesis.block, "starting from genesis");
                storage.save_genesis(genesis.clone()).await?;
                genesis
            }
        };

        // If our starting snapshot is far behind the L1, use a specialized catchup mechanism which
        // is faster and cheaper than processing all the intervening blocks one by one.
        let catchup_inputs = catchup
            .fast_forward(state.block.number())
            .await
            .map_err(|err| err.context("catching up to L1"))?;
        if !catchup_inputs.is_empty() {
            let mut updates = vec![];
            for (id, (timestamp, events)) in catchup_inputs {
                updates.push(state.apply(&metadata_fetcher, id, timestamp, &events).await);
            }

            // Persist updates.
            storage
                .apply_updates(updates)
                .await
                .map_err(|err| err.context("saving events from catchup"))?;
        }

        let finalized = BlockData {
            state,

            // The updates are the difference between this snapshot and the previous one; for the
            // initial snapshot, there is no such difference.
            node_set_update: None,
            wallets_update: None,
        };
        let blocks_by_hash = [(finalized.block().hash(), finalized.block().number())]
            .into_iter()
            .collect();
        let blocks = vec![finalized];
        let state = Self {
            blocks,
            blocks_by_hash,
            storage,
            metadata_fetcher,
            metrics,
        };
        state.update_metrics();
        Ok(state)
    }

    /// Get the latest known L1 block.
    pub fn latest_l1_block(&self) -> L1BlockId {
        self.blocks[self.blocks.len() - 1].block().id()
    }

    pub fn update_metrics(&self) {
        let latest = self.blocks.last().expect("blocks is never empty");
        let finalized = &self.blocks[0];

        self.metrics
            .latest_l1_block
            .set(latest.block().number() as f64);
        self.metrics
            .finalized_l1_block
            .set(finalized.block().number() as f64);
        self.metrics
            .unique_wallets
            .set(latest.state.wallets.len() as f64);
        self.metrics
            .node_count
            .set(latest.state.node_set.len() as f64);

        self.metrics
            .l1_last_update_timestamp_seconds
            .set(metrics::unix_now_secs());
        self.metrics
            .l1_block_timestamp_seconds
            .set(latest.block().timestamp() as f64);
    }

    pub fn metrics(&self) -> &PrometheusMetrics {
        &self.metrics
    }

    /// Get the hashes identifying a particular L1 block.
    pub fn l1_block(&self, number: u64) -> Result<L1BlockId> {
        Ok(self.block(number)?.block().id())
    }

    /// Get a snapshot of the full node set at the given L1 block.
    ///
    /// # Performance
    ///
    /// This method returns a full node set, plus information about the L1 block where that node set
    /// was snapshotted. This can be converted into an API-facing [`FullNodeSetSnapshot`] using
    /// [`NodeSet::into_snapshot`]. This conversion is not performed within this method because it
    /// may be relatively expensive, while this method as-is is very efficient. It is recommended to
    /// call this method, then drop the reference or lock on the [`State`] before performing the
    /// conversion.
    pub fn full_node_set(&self, hash: BlockHash) -> Result<(NodeSet, L1BlockInfo)> {
        let number = self.block_number(hash)?;
        let block = self.block(number)?;
        Ok((block.state.node_set.clone(), block.block().info()))
    }

    /// Get the update applied to the full node set due to the given L1 block.
    pub fn full_node_set_update(&self, hash: BlockHash) -> Result<FullNodeSetUpdate> {
        let number = self.block_number(hash)?;
        let block = self.block(number)?;
        let diff = block.node_set_update.clone().ok_or_else(Error::gone)?;
        let update = FullNodeSetUpdate {
            l1_block: block.block().info(),
            diff,
        };
        Ok(update)
    }

    /// Get a snapshot of the requested wallet state at the given L1 block.
    ///
    /// # Performance
    ///
    /// This method returns a full wallet snapshot, plus information about the L1 block where the
    /// snapshot was taken. This can be converted into an API-facing [`WalletSnapshot`] using
    /// [`Wallet::into_snapshot`]. This conversion is not performed within this method because it
    /// may be relatively expensive, while this method as-is is very efficient. It is recommended to
    /// call this method, then drop the reference or lock on the [`State`] before performing the
    /// conversion.
    pub fn wallet(&self, address: Address, hash: BlockHash) -> Result<(Wallet, L1BlockInfo)> {
        let number = self.block_number(hash)?;
        let block = self.block(number)?;
        let wallet = block
            .state
            .wallets
            .get(&address)
            .ok_or_else(|| Error::not_found().context(format!("unknown account {address}")))?
            .clone();
        Ok((wallet, block.block().info()))
    }

    /// Get the update applied to the requested wallet due to the given L1 block.
    pub fn wallet_update(&self, address: Address, hash: BlockHash) -> Result<WalletUpdate> {
        let number = self.block_number(hash)?;
        let block = self.block(number)?;

        // Check that this account even exists.
        ensure!(
            block.state.wallets.contains_key(&address),
            Error::not_found().context(format!("unknown account {address}"))
        );

        // Get the update. If there was none for this block, generate a trivial one.
        let diff = block
            .wallets_update
            .as_ref()
            .ok_or_else(Error::gone)?
            .get(&address)
            .cloned()
            .unwrap_or_default();
        Ok(WalletUpdate {
            l1_block: block.block().info(),
            diff,
        })
    }

    /// Get the block with the requested block number.
    fn block(&self, number: u64) -> Result<&BlockData> {
        let finalized = self.blocks[0].block().number();
        ensure!(
            number >= finalized,
            Error::gone().context(format!(
                "requested L1 block {number}; earliest available is {finalized}"
            ))
        );

        let offset = (number - finalized) as usize;
        ensure!(
            offset < self.blocks.len(),
            Error::not_found().context(format!(
                "requested L1 block {number}; latest available is {}",
                finalized + (self.blocks.len() as u64 - 1)
            ))
        );

        Ok(&self.blocks[offset])
    }

    /// Get the block number with the requested hash.
    ///
    /// This function will succeed if and only if the resulting block number is in our in-memory
    /// state (i.e. if [`Self::block`] would also succeed).
    fn block_number(&self, hash: BlockHash) -> Result<u64> {
        self.blocks_by_hash
            .get(&hash)
            .copied()
            .ok_or_else(|| Error::not_found().context(format!("unknown block hash {hash}")))
    }

    /// Subscribe to a stream of L1 events and populate `state` accordingly.
    ///
    /// Unless there is some catastrophic error, this future will never resolve. It is best spawned
    /// as a background task.
    #[instrument(skip(state, stream))]
    pub async fn subscribe(
        state: Arc<RwLock<Self>>,
        mut stream: impl ResettableStream,
    ) -> Result<()> {
        while let Some(block) = stream.next().await {
            // Retry on any errors until we have successfully handled this input.
            loop {
                let state = state.upgradable_read().await;
                if let Err(err) = Self::handle_new_head(state, &mut stream, &block).await {
                    tracing::error!(?block, "error processing block input: {err}");
                } else {
                    break;
                }

                // Back off before retrying.
                sleep(Duration::from_secs(1)).await;
            }
        }
        Err(Error::internal().context("L1 block stream ended unexpectedly"))
    }

    /// Handle a single block input from L1.
    ///
    /// Returns an error if some transient error occurred which prevented the block from being
    /// processed (e.g. error reaching database). If a reorg occurs, the `state` and `stream` are
    /// reset appropriately, but the result will be [`Ok`], indicating that the next (old) block
    /// should be consumed from the stream.
    #[instrument(skip(state, stream))]
    async fn handle_new_head(
        mut state: RwLockUpgradableReadGuard<'_, Self>,
        stream: &mut impl ResettableStream,
        head: &BlockInput,
    ) -> Result<()> {
        tracing::debug!("received L1 input");

        // Check that the new block extends the last block; if not there's been a reorg.
        let prev = state.blocks[state.blocks.len() - 1].block();
        if head.block.number != prev.number() + 1 || head.block.parent != prev.hash() {
            tracing::warn!(?head, ?prev, "new head does not extend previous head");
            let mut state = RwLockUpgradableReadGuard::upgrade(state).await;
            state.reorg(stream).await;
            return Ok(());
        }

        // Handle a new finalized block if there is one.
        let old_finalized = state.blocks[0].block().number();
        let new_finalized = head.finalized;
        ensure!(
            new_finalized.number <= head.block.number,
            Error::internal().context(format!(
                "stream yielded a finalized block from the future: \
                    finalized {new_finalized:?}, head {:?}",
                head.block
            ))
        );
        if new_finalized.number > old_finalized {
            let mut write_state = RwLockUpgradableReadGuard::upgrade(state).await;

            // Make sure the hash of this new finalized block matches what we have in our
            // unfinalized state, if not there has somehow been a reorg of this (presumably pretty
            // old) block, and we need to go back and re-process it.
            let offset = new_finalized.number - old_finalized;
            let expected_hash = write_state.blocks[offset as usize].block().hash();
            if new_finalized.hash != expected_hash {
                tracing::warn!(
                    ?new_finalized,
                    %expected_hash,
                    "block finalized with different hash than originally seen"
                );
                write_state.reorg(stream).await;
                return Ok(());
            }

            // Now it is safe to finalize this new finalized block.
            write_state.finalize(new_finalized.number).await?;

            // Drop the write lock while we proceed to process the new block like normal and compute
            // the new state snapshots, as this might be slow.
            state = RwLockWriteGuard::downgrade_to_upgradable(write_state);
        }

        // Convert the input event into new updates to our state.
        let new_block = state.blocks[state.blocks.len() - 1]
            .next(&state.metadata_fetcher, head)
            .await;

        // Update state. As soon as we take this write lock, we are updating the state object in
        // place. We must not fail after this point, or we may drop the lock while the state is in a
        // partially modified state. All the validation performed up to this point should be
        // sufficient to ensure that we will not fail after this.
        let mut state = RwLockUpgradableReadGuard::upgrade(state).await;
        state
            .blocks_by_hash
            .insert(new_block.block().hash(), new_block.block().number());
        state.blocks.push(new_block);

        state.update_metrics();

        Ok(())
    }

    /// Reset the state back to the last persisted finalized state.
    async fn reorg(&mut self, stream: &mut impl ResettableStream) {
        tracing::warn!("reorg detected, resetting to finalized state");
        stream.reset(self.blocks[0].block().number()).await;
        self.blocks.truncate(1);
        self.blocks_by_hash = [(
            self.blocks[0].block().hash(),
            self.blocks[0].block().number(),
        )]
        .into_iter()
        .collect();
    }

    /// Handle a new finalized block.
    ///
    /// The caller must ensure that `finalized` is in the range `0..self.blocks.len()`, and that the
    /// corresponding block is indeed finalized.
    async fn finalize(&mut self, finalized: u64) -> Result<()> {
        tracing::info!(finalized, "new finalized block");

        // Collect events up to the new finalized block, to write to persistent storage.
        let mut updates = vec![];
        for block in &self.blocks[1..] {
            if block.block().number() > finalized {
                break;
            }

            // We have an invaraint that the update fields of any unfinalized block are not
            // [`None`]. Since we are explicitly skipping the finalized block
            // (`&self.blocks[1..]` above) we can safely unwrap here.
            updates.push(Update {
                block: block.block(),
                node_set_diffs: block.node_set_update.clone().unwrap(),
                wallet_diffs: block.wallets_update.clone().unwrap(),
            });
        }

        self.storage.apply_updates(updates).await?;
        self.garbage_collect(finalized);
        Ok(())
    }

    /// Garbage collect in-memory blocks.
    ///
    /// Brings the new `finalized` block to the front of the `blocks` list, deleting all blocks
    /// before it.
    ///
    /// The caller must ensure that `finalized` is in the range `0..self.blocks.len()`.
    fn garbage_collect(&mut self, finalized: u64) {
        // Bring the new finalized block to the front of the list, shifting all now-old blocks to
        // the end.
        let offset = (finalized - self.blocks[0].block().number()) as usize;
        self.blocks.rotate_left(offset);
        // Remove the old blocks, and also their entries in `blocks_by_hash`.
        for _ in 0..offset {
            let block = self.blocks.pop().unwrap();
            self.blocks_by_hash.remove(&block.block().hash());
        }
    }
}

/// Snapshots and updates for each L1 block.
#[derive(Clone, Debug, PartialEq)]
struct BlockData {
    state: Snapshot,

    /// The change to the full node set between the previous L1 block and this one.
    ///
    /// This may be [`None`] when the previous L1 block has been garbage collected.
    node_set_update: Option<Vec<FullNodeSetDiff>>,

    /// The changes to each wallet between the previous L1 block and this one.
    ///
    /// Unlike [`Wallets`] snapshots, we don't benefit from using an immutable map here, as updates
    /// are always unique to a block, not partially shared with previous blocks. However, the good
    /// news is that only a few if any wallets will have non-trivial updates in any given block, so
    /// the size of this set should be small in practice. We use a [`BTreeMap`] to further compress
    /// the size of this set, as B-Trees should generally have a better memory footprint than hash
    /// maps.
    ///
    /// If a wallet was not updated in a given block, it will not have an entry here, but a trivial
    /// [`WalletUpdate`] can always be generated for any account by combining the [`L1BlockInfo`]
    /// with an empty [`WalletDiff`] list.
    ///
    /// This may be [`None`] when the previous L1 block has been garbage collected.
    wallets_update: Option<BTreeMap<Address, Vec<WalletDiff>>>,
}

impl BlockData {
    /// Get the [`BlockData`] that follows from this one after applying the next L1 block.
    async fn next(&self, metadata_fetcher: &impl MetadataFetcher, input: &BlockInput) -> Self {
        // Cloning entire state in order to apply updates and get the new state. This is cheap
        // thanks to the magic of immutable data structures.
        let mut state = self.state.clone();
        let update = state
            .apply(
                metadata_fetcher,
                input.block,
                input.timestamp,
                &input.events,
            )
            .await;
        Self {
            state,
            node_set_update: Some(update.node_set_diffs),
            wallets_update: Some(update.wallet_diffs),
        }
    }

    fn block(&self) -> L1BlockSnapshot {
        self.state.block
    }
}

/// Data we capture about each L1 block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct L1BlockSnapshot {
    /// The L1 block.
    pub id: L1BlockId,

    /// The L1 block timestamp.
    pub timestamp: Timestamp,

    /// The exit escrow period in the stake table contract as of this L1 block.
    pub exit_escrow_period: u64,
}

impl L1BlockSnapshot {
    pub fn id(&self) -> L1BlockId {
        self.id
    }

    pub fn number(&self) -> u64 {
        self.id.number
    }

    pub fn hash(&self) -> BlockHash {
        self.id.hash
    }

    pub fn parent(&self) -> BlockHash {
        self.id.parent
    }

    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    pub fn info(&self) -> L1BlockInfo {
        L1BlockInfo {
            number: self.id.number,
            hash: self.id.hash,
            timestamp: self.timestamp,
        }
    }
}

/// A snapshot of the L1-derived state after a certain L1 block.
#[derive(Clone, Debug, PartialEq)]
pub struct Snapshot {
    /// The L1 block.
    pub block: L1BlockSnapshot,

    /// The full node set as of this L1 block.
    pub node_set: NodeSet,

    /// The state of each wallet as of this L1 block.
    pub wallets: Wallets,
}

impl Snapshot {
    /// An empty snapshot starting at the given L1 block.
    pub fn empty(block: L1BlockSnapshot) -> Self {
        Self::new(block, Default::default(), Default::default())
    }

    /// A snapshot from an L1 block snapshot and snapshots of the node set and wallet state.
    pub fn new(block: L1BlockSnapshot, node_set: NodeSet, wallets: Wallets) -> Self {
        Self {
            block,
            node_set,
            wallets,
        }
    }

    /// Transform the state snapshot by applying a new L1 block.
    ///
    /// Returns the updates that were made while applying the block.
    async fn apply<'a>(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        id: L1BlockId,
        timestamp: Timestamp,
        events: impl IntoIterator<Item = &'a L1Event>,
    ) -> Update {
        // Keep track of changes we apply.
        let mut node_set_diffs = vec![];
        let mut wallet_diffs = BTreeMap::<Address, Vec<WalletDiff>>::default();

        // Update the L1 block information.
        self.block = L1BlockSnapshot {
            id,
            timestamp,
            // The exit escrow period doesn't change unless we get an event saying so.
            exit_escrow_period: self.block.exit_escrow_period,
        };

        for event in events {
            // Convert contract events into either node set or wallet updates, and apply updates
            // to state snapshots.
            let (nodes_diff, wallets_diff) =
                self.handle_event(metadata_fetcher, timestamp, event).await;
            for diff in nodes_diff {
                self.node_set.apply(&diff);
                node_set_diffs.push(diff);
            }
            for (address, diff) in wallets_diff {
                self.wallets.apply(address, &diff);
                wallet_diffs.entry(address).or_default().push(diff);
            }
        }

        // Every so often, refresh metadata sourced from third party URIs, as these can change
        // contents without emitting a contract event.
        if id.number.is_multiple_of(METADATA_REFRESH_BLOCKS) {
            tracing::info!("refreshing metadata");
            for node in self.refresh_metadata(metadata_fetcher).await {
                let diff = FullNodeSetDiff::NodeUpdate(Arc::new(node));
                self.node_set.apply(&diff);
                node_set_diffs.push(diff);
            }
        }

        Update {
            block: self.block,
            node_set_diffs,
            wallet_diffs,
        }
    }

    /// Handle a single L1 event from a given L1 block.
    ///
    /// Updates the block state accordingly and returns the diffs that should be applied to the rest
    /// of the state.
    #[tracing::instrument(skip(self, metadata_fetcher))]
    async fn handle_event(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        timestamp: Timestamp,
        event: &L1Event,
    ) -> (Vec<FullNodeSetDiff>, Vec<(Address, WalletDiff)>) {
        tracing::debug!("processing L1 event");
        match event {
            L1Event::StakeTable(ev) => match ev.as_ref() {
                // V2 events remain in the on-chain history, so both must be handled. The V3 event
                // additionally carries an x25519 key and p2p address, which this service ignores.
                ev @ (StakeTableV3Events::ValidatorRegisteredV2(_)
                | StakeTableV3Events::ValidatorRegisteredV3(_)) => {
                    // Authenticate signatures. The contract doesn't check all the signatures, so an
                    // invalid event may get through. We can safely ignore it as the consensus
                    // protocol will do the same.
                    let (mut node, metadata_uri): (NodeSetEntry, &str) = match ev {
                        StakeTableV3Events::ValidatorRegisteredV2(ev) => {
                            let (bls, schnorr) = match ev.authenticate() {
                                Ok(keys) => keys,
                                Err(err) => {
                                    tracing::warn!(
                                        "got invalid ValidatorRegisteredV2 event: {err:#}"
                                    );
                                    return Default::default();
                                }
                            };
                            (
                                node_set_entry(ev.account, ev.commission, bls.into(), schnorr),
                                &ev.metadataUri,
                            )
                        }
                        StakeTableV3Events::ValidatorRegisteredV3(ev) => {
                            let (bls, schnorr) = match ev.authenticate() {
                                Ok(keys) => keys,
                                Err(err) => {
                                    tracing::warn!(
                                        "got invalid ValidatorRegisteredV3 event: {err:#}"
                                    );
                                    return Default::default();
                                }
                            };
                            (
                                node_set_entry(ev.account, ev.commission, bls.into(), schnorr),
                                &ev.metadataUri,
                            )
                        }
                        _ => unreachable!(),
                    };

                    // Download third-party metadata.
                    node.metadata = metadata_fetcher
                        .fetch_infallible_authenticated(metadata_uri, &node.staking_key)
                        .await;

                    (vec![FullNodeSetDiff::NodeUpdate(Arc::new(node))], vec![])
                }
                StakeTableV3Events::ValidatorRegistered(ev) => {
                    tracing::warn!("received V1 ValidatorRegistered event");
                    let node = match NodeSetEntry::try_from(ev) {
                        Ok(node) => node,
                        Err(err) => {
                            tracing::warn!("got invalid ValidatorRegistered event: {err:#}");
                            return Default::default();
                        }
                    };
                    (vec![FullNodeSetDiff::NodeUpdate(Arc::new(node))], vec![])
                }
                StakeTableV3Events::ExitEscrowPeriodUpdated(ev) => {
                    // This should be quite rare, we can be a little loud about it.
                    tracing::warn!(
                        old = self.block.exit_escrow_period,
                        new = ev.newExitEscrowPeriod,
                        "updating exit escrow period",
                    );
                    self.block.exit_escrow_period = ev.newExitEscrowPeriod;

                    // Apart from changing our per-block state, this event does not have any effect
                    // on the node set or the wallets.
                    (vec![], vec![])
                }
                ev @ (StakeTableV3Events::ValidatorExit(_)
                | StakeTableV3Events::ValidatorExitV2(_)) => {
                    let (validator, exit_time) = match ev {
                        StakeTableV3Events::ValidatorExit(e) => {
                            (e.validator, timestamp + self.block.exit_escrow_period)
                        }
                        StakeTableV3Events::ValidatorExitV2(e) => {
                            (e.validator, e.unlocksAt.to::<u64>())
                        }
                        _ => unreachable!(),
                    };

                    if !self.node_set.contains_key(&validator) {
                        // This should not happen, but if we somehow see a validator exit event for
                        // a non-existent validator:
                        // * don't generate an invalid diff to pass along to the front end
                        // * complain loudly because it probably means our node set is out of sync
                        //   with the contract

                        tracing::error!(%validator, "got ValidatorExit event for non-existent validator");
                        return Default::default();
                    }

                    let node_diff = FullNodeSetDiff::NodeExit(NodeExit {
                        address: validator,
                        exit_time,
                    });

                    let wallet_diffs = self
                        .wallets
                        .iter()
                        .filter_map(|(wallet_address, wallet)| {
                            wallet.nodes.get(&validator).map(|delegation| {
                                let pending_exit = PendingWithdrawal {
                                    delegator: *wallet_address,
                                    node: validator,
                                    amount: delegation.amount,
                                    available_time: exit_time,
                                };
                                (*wallet_address, WalletDiff::NodeExited(pending_exit))
                            })
                        })
                        .collect::<Vec<_>>();

                    (vec![node_diff], wallet_diffs)
                }
                StakeTableV3Events::ConsensusKeysUpdated(ev) => {
                    let staking_key = match BLSPubKey::try_from(ev.blsVK) {
                        Ok(key) => key,
                        Err(err) => {
                            tracing::warn!("got invalid ConsensusKeysUpdated bls key: {err:#}");
                            return Default::default();
                        }
                    };
                    let state_key = match StateVerKey::try_from(ev.schnorrVK) {
                        Ok(key) => key,
                        Err(err) => {
                            tracing::warn!("got invalid ConsensusKeysUpdated schnorr key: {err:#}");
                            return Default::default();
                        }
                    };

                    let node = self.node_set.get(&ev.account).unwrap_or_else(|| {
                        panic!(
                            "got ConsensusKeysUpdated event for non existent validator: {}",
                            ev.account
                        )
                    });

                    let diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        staking_key: staking_key.into(),
                        state_key: state_key.into(),
                        ..node.clone()
                    }));
                    (vec![diff], vec![])
                }
                StakeTableV3Events::ConsensusKeysUpdatedV2(ev) => {
                    let (staking_key, state_key) = match ev.authenticate() {
                        Ok(keys) => keys,
                        Err(err) => {
                            tracing::warn!("got invalid ConsensusKeysUpdatedV2 event: {err:#}");
                            return Default::default();
                        }
                    };

                    let node = self.node_set.get(&ev.account).unwrap_or_else(|| {
                        panic!(
                            "got ConsensusKeysUpdatedV2 event for non existent validator: {}",
                            ev.account
                        )
                    });

                    let diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        staking_key: staking_key.into(),
                        state_key: state_key.into(),
                        ..node.clone()
                    }));
                    (vec![diff], vec![])
                }
                StakeTableV3Events::CommissionUpdated(ev) => {
                    let node = self.node_set.get(&ev.validator).unwrap_or_else(|| {
                        panic!(
                            "got CommissionUpdated event for non existent validator: {}",
                            ev.validator
                        )
                    });

                    let diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        commission: Ratio::new(
                            ev.newCommission.into(),
                            COMMISSION_BASIS_POINTS.into(),
                        ),
                        ..node.clone()
                    }));
                    (vec![diff], vec![])
                }
                StakeTableV3Events::MetadataUriUpdated(ev) => {
                    let node = self.node_set.get(&ev.validator).unwrap_or_else(|| {
                        panic!(
                            "got MetadataUriUpdated event for non existent validator: {}",
                            ev.validator
                        )
                    });
                    let diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        metadata: metadata_fetcher
                            .fetch_infallible_authenticated(&ev.metadataUri, &node.staking_key)
                            .await,
                        ..node.clone()
                    }));
                    (vec![diff], vec![])
                }
                StakeTableV3Events::Delegated(ev) => {
                    let node = self.node_set.get(&ev.validator).unwrap_or_else(|| {
                        panic!(
                            "got Delegated event for non existent validator: {}",
                            ev.validator
                        )
                    });

                    let node_diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        stake: node.stake + ev.amount,
                        ..node.clone()
                    }));

                    let delegation = Delegation {
                        delegator: ev.delegator,
                        node: ev.validator,
                        amount: ev.amount,
                    };
                    let wallet_diff = WalletDiff::DelegatedToNode(delegation);

                    (vec![node_diff], vec![(ev.delegator, wallet_diff)])
                }
                ev
                @ (StakeTableV3Events::Undelegated(_) | StakeTableV3Events::UndelegatedV2(_)) => {
                    let (validator, delegator, amount, available_time) = match ev {
                        StakeTableV3Events::Undelegated(e) => (
                            e.validator,
                            e.delegator,
                            e.amount,
                            timestamp + self.block.exit_escrow_period,
                        ),
                        StakeTableV3Events::UndelegatedV2(e) => {
                            (e.validator, e.delegator, e.amount, e.unlocksAt.to::<u64>())
                        }
                        _ => unreachable!(),
                    };

                    let node = self.node_set.get(&validator).unwrap_or_else(|| {
                        panic!("got Undelegated event for non existent validator: {validator}",)
                    });

                    let node_diff = FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                        stake: node.stake - amount,
                        ..node.clone()
                    }));

                    let pending_withdrawal = PendingWithdrawal {
                        delegator,
                        node: validator,
                        amount,
                        available_time,
                    };
                    let wallet_diff = WalletDiff::UndelegatedFromNode(pending_withdrawal);

                    (vec![node_diff], vec![(delegator, wallet_diff)])
                }
                // V1 withdrawal event from the old StakeTable contract.
                //
                // The new StakeTableV3 contract emits `WithdrawalClaimed` and
                // `ValidatorExitClaimed` events which include the validator address.
                //
                // This event should never be emitted on mainnet because
                // mainnet will have new stake table contract
                StakeTableV3Events::Withdrawal(ev) => {
                    panic!(
                        "Received V1 Withdrawal event account={}, amount={}. \
                        This event is from the old StakeTable contract.
                        The StakeTableV3 contract emits WithdrawalClaimed and ValidatorExitClaimed instead.",
                        ev.account, ev.amount
                    );
                }
                StakeTableV3Events::WithdrawalClaimed(ev) => {
                    let wallet = self.wallets.get(&ev.delegator).unwrap_or_else(|| {
                        panic!(
                            "got WithdrawalClaimed event for non existent wallet: {}",
                            ev.delegator
                        )
                    });

                    if !wallet.pending_undelegations.contains_key(&ev.validator) {
                        panic!(
                            "got WithdrawalClaimed but no pending undelegation for delegator {} validator {} amount {}",
                            ev.delegator, ev.validator, ev.amount
                        );
                    }

                    let withdrawal = Withdrawal {
                        delegator: ev.delegator,
                        node: ev.validator,
                        amount: ev.amount,
                    };
                    let wallet_diff = WalletDiff::UndelegationWithdrawal(withdrawal);
                    (vec![], vec![(ev.delegator, wallet_diff)])
                }
                StakeTableV3Events::ValidatorExitClaimed(ev) => {
                    let wallet = self.wallets.get(&ev.delegator).unwrap_or_else(|| {
                        panic!(
                            "got ValidatorExitClaimed event for non existent wallet: {}",
                            ev.delegator
                        )
                    });

                    if !wallet.pending_exits.contains_key(&ev.validator) {
                        panic!(
                            "got ValidatorExitClaimed but no pending exit for delegator {} validator {} amount {}",
                            ev.delegator, ev.validator, ev.amount
                        );
                    }

                    let withdrawal = Withdrawal {
                        delegator: ev.delegator,
                        node: ev.validator,
                        amount: ev.amount,
                    };
                    let wallet_diff = WalletDiff::NodeExitWithdrawal(withdrawal);
                    (vec![], vec![(ev.delegator, wallet_diff)])
                }
                // These events are not relevant to this service. We still list them out explicitly
                // (rather than matching on _) so that it is clear that we are not missing any
                // important events, and if new event types are added, the compiler will force us to
                // handle them explicitly.
                StakeTableV3Events::X25519KeyUpdated(_)
                | StakeTableV3Events::P2pAddrUpdated(_)
                | StakeTableV3Events::MaxCommissionIncreaseUpdated(_)
                | StakeTableV3Events::MinDelegateAmountUpdated(_)
                | StakeTableV3Events::MinCommissionUpdateIntervalUpdated(_)
                | StakeTableV3Events::OwnershipTransferred(_)
                | StakeTableV3Events::Paused(_)
                | StakeTableV3Events::Unpaused(_)
                | StakeTableV3Events::Initialized(_)
                | StakeTableV3Events::RoleAdminChanged(_)
                | StakeTableV3Events::RoleGranted(_)
                | StakeTableV3Events::RoleRevoked(_)
                | StakeTableV3Events::Upgraded(_) => {
                    tracing::debug!("skipping irrelevant event");
                    (vec![], vec![])
                }
            },
            L1Event::Reward(ev) => match ev.as_ref() {
                RewardClaimEvents::RewardsClaimed(claimed) => {
                    let wallet_diff = WalletDiff::ClaimedRewards(claimed.amount);
                    (vec![], vec![(claimed.user, wallet_diff)])
                }
                _ => (vec![], vec![]),
            },
            L1Event::StakeTableV4(ev) => {
                let diffs = self
                    .handle_stake_table_v4_event(metadata_fetcher, ev)
                    .await
                    .map(|node| FullNodeSetDiff::NodeUpdate(Arc::new(node)))
                    .into_iter()
                    .collect();
                (diffs, vec![])
            }
        }
    }

    /// Handle an event that only the StakeTable V4 contract emits.
    ///
    /// Returns the node's new entry, or [`None`] if the event changes no node. These events never
    /// change a wallet.
    async fn handle_stake_table_v4_event(
        &self,
        metadata_fetcher: &impl MetadataFetcher,
        event: &StakeTableV4OnlyEvent,
    ) -> Option<NodeSetEntry> {
        match event {
            StakeTableV4OnlyEvent::ValidatorRegistered(ev) => {
                // Both proofs are checked before either decides, so that an SLH-DSA verifier
                // failure stops the service whatever the Schnorr proof.
                let schnorr = ev.authenticate_schnorr();
                let slh_dsa = verified(
                    "ValidatorRegisteredV4",
                    ev.account,
                    ev.authenticate_slh_dsa(),
                );
                let state_key = verified("ValidatorRegisteredV4", ev.account, schnorr)?;
                let staking_key = slh_dsa_staking_key(slh_dsa?);

                let mut node = node_set_entry(ev.account, ev.commission, staking_key, state_key);
                node.metadata = metadata_fetcher
                    .fetch_infallible_authenticated(&ev.metadataUri, &node.staking_key)
                    .await;
                Some(node)
            }
            StakeTableV4OnlyEvent::SlhDsaKeyUpdated(ev) => {
                let key = verified("SlhDsaKeyUpdated", ev.validator, ev.authenticate())?;
                let node = self.v4_update_target("SlhDsaKeyUpdated", ev.validator)?;
                // A validator with a BLS key keeps it as its staking key.
                if !has_slh_dsa_staking_key(node) {
                    return None;
                }
                Some(NodeSetEntry {
                    staking_key: slh_dsa_staking_key(key).into(),
                    ..node.clone()
                })
            }
            StakeTableV4OnlyEvent::ConsensusKeysUpdated(ev) => {
                let (state_key, key) =
                    verified("ConsensusKeysUpdatedV4", ev.account, ev.authenticate())?;
                let node = self.v4_update_target("ConsensusKeysUpdatedV4", ev.account)?;
                let staking_key = if has_slh_dsa_staking_key(node) {
                    slh_dsa_staking_key(key).into()
                } else {
                    node.staking_key.clone()
                };
                Some(NodeSetEntry {
                    staking_key,
                    state_key: state_key.into(),
                    ..node.clone()
                })
            }
        }
    }

    /// The node a V4 key update names, or [`None`] if the node set does not hold it.
    ///
    /// Unlike for the V1 to V3 events, a missing node is not a sign of a bug: the node set leaves
    /// out a V4 registration with an invalid proof, and its validator can still update its keys.
    fn v4_update_target(&self, event: &str, account: Address) -> Option<&NodeSetEntry> {
        let node = self.node_set.get(&account);
        if node.is_none() {
            tracing::warn!(%account, "got {event} event for a validator not in the node set");
        }
        node
    }

    /// Refresh metadata sourced from third party URIs.
    ///
    /// Fetches the latest metadata for every node. Returns those nodes whose metadata has changed.
    async fn refresh_metadata(&self, metadata_fetcher: &impl MetadataFetcher) -> Vec<NodeSetEntry> {
        let fetches = self.node_set.values().filter_map(|node| {
            // If a node has not registered a metadata URI to begin with, it can't have updated
            // metadata.
            let metadata = node.metadata.as_ref()?;

            // Fetch the node's metadata again; see if it has changed.
            Some(async move {
                let new = match metadata_fetcher
                    .fetch_content_authenticated(&metadata.uri, &node.staking_key)
                    .await
                {
                    Ok(content) => content,
                    Err(err) => {
                        // We know this node has a valid metadata URI, so if we get an error (e.g.
                        // the third party metadata source is down) it's better to keep the metadata
                        // that we already have for this node, rather than wipe it out with
                        // [`None`], so we bail without emitting a new node entry.
                        tracing::warn!(
                            %node.address,
                            %metadata.uri,
                            "not updating node metadata at refresh due to fetch failure: {err:#}",
                        );
                        return None;
                    }
                };

                // Only emit a new node entry if the metadata is actually changing.
                if metadata.content.as_ref() != Some(&new) {
                    tracing::info!(?node, ?new, "updating node metadata due to refresh");
                    Some(NodeSetEntry {
                        metadata: Some(NodeMetadata {
                            uri: metadata.uri.clone(),
                            content: Some(new),
                        }),
                        ..node.clone()
                    })
                } else {
                    tracing::debug!(
                        %node.address,
                        %metadata.uri,
                        "not updating node metadata which has not changed",
                    );
                    None
                }
            })
        });
        join_all(fetches).await.into_iter().flatten().collect()
    }
}

/// An update to a [`Snapshot`] resulting from a [`BlockInput`].
#[derive(Clone, Debug)]
pub struct Update {
    /// The L1 block snapshot after applying the input.
    pub block: L1BlockSnapshot,
    /// Changes to the full node set as a result of this input.
    pub node_set_diffs: Vec<FullNodeSetDiff>,
    /// Changes to wallet state as a result of this input.
    pub wallet_diffs: BTreeMap<Address, Vec<WalletDiff>>,
}

/// The state of every wallet.
///
/// Note that while this set can, in concept, become very large, the use of immutable data
/// structures means that the memory for all entries is shared with the previous block's
/// snapshot, excepting only those wallets whose state has actually changed in this L1 block.
/// This will be a small number of wallets (often 0!) in practice.
#[derive(Clone, Debug, Default, PartialEq, Deref, DerefMut)]
pub struct Wallets(im::HashMap<Address, Wallet>);

impl Wallets {
    /// Mutate the state by applying a diff to the indicated account.
    pub fn apply(&mut self, address: Address, diff: &WalletDiff) {
        let wallet = self.0.entry(address).or_default();

        // Apply the diff to the wallet
        wallet.apply(diff);
    }
}

/// State tracked for each wallet.
///
/// This is a persistent data structure, meaning the [`Clone`] implementation is very cheap, even
/// for large wallets (e.g. those with many delegations), and partial changes can be made in a lazy,
/// copy-on-write fashion. This is important for performance when dealing with many large wallets
/// and managing different state snapshots for different points in history.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Wallet {
    /// Nodes that this user is delegating to.
    pub nodes: im::OrdMap<Address, Delegation>,

    /// Stake that has been undelegated but not yet withdrawn.
    pub pending_undelegations: im::OrdMap<Address, PendingWithdrawal>,

    /// Stake previously delegated to nodes that have exited.
    pub pending_exits: im::OrdMap<Address, PendingWithdrawal>,

    /// Total amount of rewards ever claimed from the contract.
    pub claimed_rewards: ESPTokenAmount,
}

impl Wallet {
    /// Convert this wallet into the public API representation of a wallet snapshot.
    pub fn into_snapshot(self, l1_block: L1BlockInfo) -> WalletSnapshot {
        WalletSnapshot {
            nodes: self
                .nodes
                .into_iter()
                .map(|(_, delegation)| delegation)
                .collect(),
            pending_undelegations: self
                .pending_undelegations
                .into_iter()
                .map(|(_, withdrawal)| withdrawal)
                .collect(),
            pending_exits: self
                .pending_exits
                .into_iter()
                .map(|(_, withdrawal)| withdrawal)
                .collect(),
            claimed_rewards: self.claimed_rewards,
            l1_block,
        }
    }

    /// Mutate this wallet by applying a diff.
    pub fn apply(&mut self, diff: &WalletDiff) {
        match diff {
            WalletDiff::ClaimedRewards(amount) => {
                self.claimed_rewards += *amount;
            }
            WalletDiff::DelegatedToNode(delegation) => {
                self.nodes
                    .entry(delegation.node)
                    .and_modify(|d| {
                        // Update existing delegation amount
                        d.amount += delegation.amount;
                    })
                    .or_insert(*delegation);
            }
            WalletDiff::UndelegatedFromNode(pending) => {
                let node = pending.node;
                let delegation = self.nodes.get_mut(&pending.node).unwrap_or_else(|| {
                    panic!("attempted to undelegate from node {node} with no delegation")
                });

                // Reduce the delegation by the undelegated amount
                delegation.amount -= pending.amount;

                // If the delegation is now zero, remove it
                if delegation.amount.is_zero() {
                    self.nodes.remove(&pending.node);
                }
                // Add to pending undelegations
                if self
                    .pending_undelegations
                    .insert(pending.node, *pending)
                    .is_some()
                {
                    panic!("attempted to add duplicate pending undelegation for node {node}");
                }
            }
            WalletDiff::NodeExited(pending) => {
                // Remove delegation to the exited node
                let node = pending.node;
                if self.nodes.remove(&pending.node).is_none() {
                    panic!("attempted to process exit for node {node} with no delegation");
                }
                // Add to pending exits
                self.pending_exits.insert(pending.node, *pending);
            }
            WalletDiff::UndelegationWithdrawal(withdrawal) => {
                // Remove from pending undelegations
                let node = withdrawal.node;
                let amount = withdrawal.amount;
                if self
                    .pending_undelegations
                    .remove(&withdrawal.node)
                    .is_none()
                {
                    panic!("attempted to withdraw undelegation from node {node} amount: {amount}");
                }
            }
            WalletDiff::NodeExitWithdrawal(withdrawal) => {
                // Remove from pending exits
                let node = withdrawal.node;
                let amount = withdrawal.amount;
                if self.pending_exits.remove(&withdrawal.node).is_none() {
                    panic!("attempted to withdraw node exit from node {node} amount: {amount}");
                }
            }
        }
    }
}

/// State tracked for the full node set.
///
/// This is a persistent data structure, meaning the [`Clone`] implementation is very cheap, even
/// for large sets, and partial changes can be made in a lazy, copy-on-write fashion. This is
/// important for performance when managing different state snapshots for different points in
/// history.
#[derive(Clone, Debug, Default, PartialEq, Deref, DerefMut)]
pub struct NodeSet(im::OrdMap<Address, NodeSetEntry>);

impl NodeSet {
    /// Convert this node set into the public API representation of a node set snapshot.
    pub fn into_snapshot(self, l1_block: L1BlockInfo) -> FullNodeSetSnapshot {
        FullNodeSetSnapshot {
            nodes: self.0.values().cloned().collect(),
            l1_block,
        }
    }

    /// Mutate this node set by applying a diff.
    pub fn apply(&mut self, diff: &FullNodeSetDiff) {
        match diff {
            FullNodeSetDiff::NodeUpdate(node) => {
                self.insert(node.address, node.as_ref().clone());
            }
            FullNodeSetDiff::NodeExit(node) => {
                self.remove(&node.address);
            }
        }
    }

    /// Add a node to the set.
    pub fn push(&mut self, node: NodeSetEntry) {
        self.0.insert(node.address, node);
    }
}

/// The minimal data we need in order to ingest a new L1 block.
#[derive(Clone, Debug)]
pub struct BlockInput {
    /// The L1 block.
    pub block: L1BlockId,

    /// The latest finalized block, as of the time of this block being produced as the head.
    pub finalized: L1BlockId,

    /// The timestamp of this L1 block.
    pub timestamp: Timestamp,

    /// Relevant events emitted by this block.
    pub events: Vec<L1Event>,
}

/// The set of L1 events that we care about.
#[derive(Clone)]
pub enum L1Event {
    /// An event emitted by the reward claim contract.
    Reward(Arc<RewardClaimEvents>),

    /// An event emitted by the stake table contract.
    StakeTable(Arc<StakeTableV3Events>),

    /// An event that only the StakeTable V4 contract emits.
    StakeTableV4(Arc<StakeTableV4OnlyEvent>),
}

/// An event that only the StakeTable V4 contract emits.
///
/// Every other event of a V4 contract is also emitted by V1 to V3 contracts and decodes as
/// [`StakeTableV3Events`], whose V2 and V3 event types carry the signature checks.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub enum StakeTableV4OnlyEvent {
    ValidatorRegistered(ValidatorRegisteredV4),
    SlhDsaKeyUpdated(SlhDsaKeyUpdated),
    ConsensusKeysUpdated(ConsensusKeysUpdatedV4),
}

// Names the event and its validator only: a V4 event carries a 17,088-byte SLH-DSA signature.
impl fmt::Debug for StakeTableV4OnlyEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, account) = match self {
            Self::ValidatorRegistered(e) => ("ValidatorRegisteredV4", e.account),
            Self::SlhDsaKeyUpdated(e) => ("SlhDsaKeyUpdated", e.validator),
            Self::ConsensusKeysUpdated(e) => ("ConsensusKeysUpdatedV4", e.account),
        };
        write!(f, "{name}({account})")
    }
}

// The generated sol event enums no longer derive `Debug`, but they do implement `Serialize`, so
// render their contents as JSON.
impl fmt::Debug for L1Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reward(e) => write!(
                f,
                "Reward({})",
                serde_json::to_string(e).unwrap_or_default()
            ),
            Self::StakeTable(e) => {
                write!(
                    f,
                    "StakeTable({})",
                    serde_json::to_string(e).unwrap_or_default()
                )
            }
            Self::StakeTableV4(e) => write!(f, "StakeTableV4({e:?})"),
        }
    }
}

impl From<RewardClaimEvents> for L1Event {
    fn from(event: RewardClaimEvents) -> Self {
        Self::Reward(Arc::new(event))
    }
}

impl From<StakeTableV3Events> for L1Event {
    fn from(event: StakeTableV3Events) -> Self {
        Self::StakeTable(Arc::new(event))
    }
}

impl From<StakeTableV4OnlyEvent> for L1Event {
    fn from(event: StakeTableV4OnlyEvent) -> Self {
        Self::StakeTableV4(Arc::new(event))
    }
}

/// Build a node set entry from already-parsed consensus keys.
fn node_set_entry(
    address: Address,
    commission: u16,
    staking_key: PubKey,
    state_key: StateVerKey,
) -> NodeSetEntry {
    NodeSetEntry {
        address,
        staking_key: staking_key.into(),
        state_key: state_key.into(),
        commission: Ratio::new(commission as usize, COMMISSION_BASIS_POINTS as usize),
        // All nodes start with 0 stake, a separate delegation event will be generated when someone
        // delegates non-zero stake to a node.
        stake: ESPTokenAmount::ZERO,
        metadata: None,
    }
}

/// The keys a V4 event proves, or [`None`] if a proof is invalid.
///
/// # Panics
///
/// If the SLH-DSA verifier did not run. That says nothing about the event, and ignoring the event
/// would leave the node set wrong for good; the restarted service replays the block.
fn verified<T>(event: &str, account: Address, proof: Result<T, StakeTableSolError>) -> Option<T> {
    match proof {
        Ok(keys) => Some(keys),
        Err(StakeTableSolError::SlhDsaInternal(err)) => {
            panic!("could not check the SLH-DSA proof of {event} for {account}: {err:#}")
        }
        Err(err) => {
            tracing::warn!(%account, "got invalid {event} event: {err:#}");
            None
        }
    }
}

/// The staking key of a validator named by its SLH-DSA key.
fn slh_dsa_staking_key(key: SlhDsaKeyBytes) -> PubKey {
    SlhDsaPubKey::from(key).into()
}

/// Whether `node` is named by its SLH-DSA key, because it has no BLS key.
fn has_slh_dsa_staking_key(node: &NodeSetEntry) -> bool {
    node.staking_key.tag() == SlhDsaPubKey::TAG
}

impl TryFrom<&ValidatorRegistered> for NodeSetEntry {
    type Error = StakeTableSolError;

    fn try_from(e: &ValidatorRegistered) -> std::result::Result<Self, Self::Error> {
        Ok(node_set_entry(
            e.account,
            e.commission,
            BLSPubKey::try_from(e.blsVk)?.into(),
            StateVerKey::try_from(e.schnorrVk)?,
        ))
    }
}

/// A stream of information incoming from the L1.
///
/// This stream is special in that it has an interface for resetting back to the finalized block.
/// This is used to handle reorgs.
///
/// This interface is also unique in that it outputs just the information that the L1 input source
/// needs, namely minimal information about the L1 block itself, plus the parsed event logs that we
/// care about.
///
/// Note that both the stream interface and the [`reset`](Self::reset) function are infallible. It
/// is expected that the underlying implementation has its own way of retrying and/or reconnecting
/// when errors occur, so that, in theory, the interface we consume is that of a never-ending stream
/// of L1 blocks.
pub trait ResettableStream: Unpin + Stream<Item = BlockInput> {
    /// Reset a stream to the state just after block number `number`.
    ///
    /// Typically, `number` will be the number of the latest known finalized block, and this is used
    /// to reset back to the finalized state.
    ///
    /// The first call to `next()` after calling this function should yield the L1 block _after_
    /// `number`, i.e. `number + 1`.
    fn reset(&mut self, number: u64) -> impl Send + Future<Output = ()>;
}

/// Fast, cheap catchup for a state which is lagging far behind the L1.
pub trait L1Catchup {
    /// Fetch all events since block `from` to the latest finalized block.
    ///
    /// This method bypasses the normal mode of block-by-block state updates, which is good in the
    /// common case when we are streaming new L1 heads as they appear (~every 12 seconds), but which
    /// can be extremely slow and expensive if we have a long way to catch up.
    ///
    /// If catchup is necessary, returns a sequence of inputs for _only the blocks which have
    /// events_. Together, these inputs will update the [`L1BlockSnapshot`] to the latest finalized
    /// block and will contain all relevant events from all L1 blocks between `from` (exclusive) and
    /// the new finalized block (inclusive). But there will be no input corresponding to L1 blocks
    /// which do not have events.
    ///
    /// The result is grouped and ordered by block number, so that there is a single input for each
    /// block that has events, containing all events for that block. This ensures that the
    /// [`Update`]s generated by [`apply`](Snapshot::apply)ing these inputs will be identical to the
    /// [`Update`]s generated by streaming and applying new inputs, block by block, except excluding
    /// blocks with no diffs.
    ///
    /// If `from` is already up to date, returns an empty set.
    fn fast_forward(
        &self,
        from: u64,
    ) -> impl Send + Future<Output = Result<BTreeMap<L1BlockId, (Timestamp, Vec<L1Event>)>>>;
}

/// Persistent storage for the L1 data.
pub trait L1Persistence: Send {
    /// Fetch the latest persisted snapshot.
    fn finalized_snapshot(&self) -> impl Send + Future<Output = Result<Option<Snapshot>>>;

    /// Apply changes to persistent storage.
    fn apply_updates(&mut self, updates: Vec<Update>) -> impl Send + Future<Output = Result<()>>;

    /// Save an initial snapshot to a previously empty database.
    fn save_genesis(&mut self, snapshot: Snapshot) -> impl Send + Future<Output = Result<()>>;
}

#[cfg(test)]
mod test {
    use std::time::{Duration, Instant};

    use crate::{
        input::l1::{
            metadata::METADATA_REFRESH_BLOCKS,
            testing::{ConstMetadata, NoMetadata},
        },
        types::common::{Address, NodeMetadataContent},
    };
    use alloy::primitives::{FixedBytes, U256};
    use espresso_types::{
        StakeTableState,
        v0_3::{AuthenticatedValidator, StakeTableEvent},
    };
    use hotshot_contract_adapter::sol_types::StakeTableV3::{
        Delegated, ExitEscrowPeriodUpdated, MetadataUriUpdated, P2pAddrUpdated, Undelegated,
        ValidatorExit, ValidatorExitClaimed, ValidatorRegisteredV2, WithdrawalClaimed,
        X25519KeyUpdated,
    };
    use hotshot_types::traits::signature_key::SchemeId;
    use pretty_assertions::assert_eq;
    use reqwest::Url;
    use tide_disco::{Error as _, StatusCode};

    use super::{
        testing::{FailStorage, MemoryStorage, VecStream, block_id, make_node},
        *,
    };

    use crate::{
        input::l1::testing::{
            CatchupFromEvents, EventGenerator, InputGenerator, NoCatchup, block_snapshot,
            subscribe_until, validator_registered_event, validator_registered_v3_event,
        },
        types::common::{Delegation, Ratio},
    };
    use rand::{SeedableRng, rngs::StdRng};

    use crate::input::l1::testing::{
        schnorr_state_key, slh_dsa_staking_key, validator_registered_v4_event,
    };
    use espresso_types::testing::{
        TestValidator, key_update_v4, slh_dsa_key_bytes, slh_dsa_key_update, slh_dsa_proof,
    };
    use hotshot_types::slh_dsa::{SlhDsaPrivKey, SlhDsaPubKey};

    /// Generate a test [`State`] from a list of L1 blocks.
    fn from_blocks<S: Default, M: Default>(
        blocks: impl IntoIterator<Item = BlockData>,
    ) -> State<S, M> {
        let mut state = State {
            blocks: Default::default(),
            blocks_by_hash: Default::default(),
            storage: S::default(),
            metadata_fetcher: M::default(),
            metrics: PrometheusMetrics::default(),
        };
        for block in blocks {
            state
                .blocks_by_hash
                .insert(block.block().hash(), block.block().number());
            state.blocks.push(block);
        }
        state
    }

    /// Check consistency between the [`NodeSet`] used by this service and the [`StakeTableState`]
    /// used by consensus.
    fn check_stake_table_consistency(nodes: &NodeSet, stake_table: &StakeTableState) {
        tracing::debug!("checking state consistency");
        // The node set holds the validators the node can take into a stake table: authenticated,
        // with a Schnorr key and a BLS or an SLH-DSA key.
        let validators: HashMap<Address, AuthenticatedValidator<BLSPubKey>> = stake_table
            .validators()
            .values()
            .filter_map(|v| AuthenticatedValidator::try_from(v).ok())
            .map(|v| (v.account, v))
            .collect();
        assert_eq!(validators.len(), nodes.len());
        for node in nodes.values() {
            let validator = &validators[&node.address];
            assert_eq!(node.address, validator.account);
            assert_eq!(
                node.commission,
                Ratio::new(validator.commission.into(), 10_000),
            );
            assert_eq!(node.stake, validator.stake);
            let staking_key = validator
                .consensus_key(SchemeId::Bls)
                .or_else(|| validator.consensus_key(SchemeId::SlhDsa))
                .unwrap();
            assert_eq!(node.staking_key, staking_key.into());
        }
    }

    #[test_log::test]
    fn test_gc() {
        for finalized in 0..3 {
            tracing::info!(finalized, "test garbage collection");
            let blocks = (0..3).map(BlockData::empty).collect::<Vec<_>>();
            let mut state = from_blocks::<MemoryStorage, NoMetadata>(blocks.clone());

            state.garbage_collect(finalized as u64);

            assert_eq!(&state.blocks, &blocks[finalized..]);
            assert_eq!(state.blocks.len(), state.blocks_by_hash.len());
            for block in &state.blocks {
                assert_eq!(
                    state.blocks_by_hash[&block.block().hash()],
                    block.block().number()
                );
            }
        }
    }

    #[test_log::test]
    fn test_api_l1_block() {
        let block = BlockData::empty(1);
        let state = from_blocks::<MemoryStorage, NoMetadata>([block.clone()]);

        // Query for old block.
        let err = state.l1_block(0).unwrap_err();
        assert_eq!(err.status(), StatusCode::GONE);

        // Query for future block.
        let err = state.l1_block(2).unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);

        // Query for known block.
        assert_eq!(state.l1_block(1).unwrap(), block.block().id());
        assert_eq!(state.latest_l1_block(), block.block().id());
    }

    #[test_log::test]
    fn test_api_node_set() {
        let mut finalized = BlockData::empty(0);
        finalized.node_set_update = None;

        let mut block = BlockData::empty(1);
        let node = make_node(0);
        block.state.node_set.push(node.clone());
        block.node_set_update = Some(vec![FullNodeSetDiff::NodeUpdate(Arc::new(node))]);

        let state = from_blocks::<MemoryStorage, NoMetadata>([finalized.clone(), block.clone()]);

        // Query for unknown block.
        let unknown = BlockData::empty(2).block().hash();
        let err = state.full_node_set(unknown).unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        let err = state.full_node_set_update(unknown).unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);

        // Query for deleted update.
        let err = state
            .full_node_set_update(finalized.block().hash())
            .unwrap_err();
        assert_eq!(err.status(), StatusCode::GONE);

        // Query for known block.
        assert_eq!(
            state.full_node_set(block.block().hash()).unwrap(),
            (block.state.node_set.clone(), block.block().info())
        );
        let update = state.full_node_set_update(block.block().hash()).unwrap();
        assert_eq!(&update.diff, block.node_set_update.as_ref().unwrap());
        assert_eq!(update.l1_block, block.block().info());
    }

    #[test_log::test]
    fn test_api_wallet() {
        let mut finalized = BlockData::empty(0);
        finalized.wallets_update = None;

        let address = Address::random();
        let node_address = Address::random();
        let delegation = Delegation {
            delegator: address,
            node: node_address,
            amount: Default::default(),
        };
        let mut nodes = im::OrdMap::new();
        nodes.insert(node_address, delegation);
        let wallet = Wallet {
            nodes,
            ..Default::default()
        };

        let mut block = BlockData::empty(1);
        block.state.wallets.insert(address, wallet.clone());
        block
            .wallets_update
            .as_mut()
            .unwrap()
            .insert(address, vec![WalletDiff::DelegatedToNode(delegation)]);
        // Let `address` be known even in the finalized snapshot, so we can test queries for a known
        // wallet in a block whose update field has been deleted.
        finalized.state.wallets = block.state.wallets.clone();
        // Insert a second wallet that is not updated by this block, so we can test queries for
        // updates for a known wallet with no non-trivial update.
        let not_updated = Address::random();
        let not_updated_wallet = Wallet::default();
        block
            .state
            .wallets
            .insert(not_updated, not_updated_wallet.clone());

        let state = from_blocks::<MemoryStorage, NoMetadata>([finalized.clone(), block.clone()]);

        // Query for unknown block.
        let unknown = BlockData::empty(2).block().hash();
        let err = state.wallet(address, unknown).unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        let err = state.wallet_update(address, unknown).unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);

        // Query for unknown address.
        let err = state
            .wallet(Address::random(), block.block().hash())
            .unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        let err = state
            .wallet_update(Address::random(), block.block().hash())
            .unwrap_err();
        assert_eq!(err.status(), StatusCode::NOT_FOUND);

        // Query for known address with no updates.
        assert_eq!(
            state.wallet(not_updated, block.block().hash()).unwrap(),
            (not_updated_wallet, block.block().info())
        );
        assert_eq!(
            state
                .wallet_update(not_updated, block.block().hash())
                .unwrap(),
            WalletUpdate {
                l1_block: block.block().info(),
                diff: vec![]
            }
        );

        // Query for deleted update.
        let err = state
            .wallet_update(address, finalized.block().hash())
            .unwrap_err();
        assert_eq!(err.status(), StatusCode::GONE);

        // Query for known wallet.
        assert_eq!(
            state.wallet(address, block.block().hash()).unwrap(),
            (wallet, block.block().info())
        );
        let update = state.wallet_update(address, block.block().hash()).unwrap();
        assert_eq!(&update.diff, &[WalletDiff::DelegatedToNode(delegation)]);
        assert_eq!(update.l1_block, block.block().info());
    }

    #[test_log::test(tokio::test)]
    async fn test_register_validator_v3() {
        // Regression: StakeTableV3 introduced ValidatorRegisteredV3, X25519KeyUpdated, and
        // P2pAddrUpdated events. The service previously only decoded StakeTableV2 events and
        // panicked on any V3 event. A V3 registration must produce a node the same as V2, ignoring
        // the x25519 key and p2p address.
        let event = validator_registered_v3_event(StdRng::seed_from_u64(0));
        let input = BlockInput::empty(1)
            .with_event(StakeTableV3Events::ValidatorRegisteredV3(event.clone()));
        let block = BlockData::empty(0).next(&NoMetadata, &input).await;

        let node = block
            .state
            .node_set
            .get(&event.account)
            .expect("V3-registered node present in node set");
        assert_eq!(node.address, event.account);
        assert_eq!(
            node.staking_key,
            BLSPubKey::from(BLSPubKey::try_from(event.blsVK).unwrap()).into()
        );
        assert_eq!(
            node.state_key,
            StateVerKey::try_from(event.schnorrVK).unwrap().into()
        );
        assert_eq!(
            node.commission,
            Ratio::new(event.commission as usize, COMMISSION_BASIS_POINTS as usize),
        );
        assert_eq!(node.stake, ESPTokenAmount::ZERO);

        // The V3-only X25519KeyUpdated and P2pAddrUpdated events carry networking data the service
        // ignores. Applying them must not panic and must not change the node set.
        let x25519 = BlockInput::empty(2).with_event(StakeTableV3Events::X25519KeyUpdated(
            X25519KeyUpdated {
                validator: event.account,
                x25519Key: FixedBytes::<32>::with_last_byte(2),
            },
        ));
        let p2p =
            BlockInput::empty(3).with_event(StakeTableV3Events::P2pAddrUpdated(P2pAddrUpdated {
                validator: event.account,
                p2pAddr: "/ip4/127.0.0.1/tcp/5678".into(),
            }));
        let block = block.next(&NoMetadata, &x25519).await;
        assert_eq!(block.node_set_update.as_deref(), Some(&[][..]));
        let block = block.next(&NoMetadata, &p2p).await;
        assert_eq!(block.node_set_update.as_deref(), Some(&[][..]));
        assert_eq!(block.state.node_set.get(&event.account), Some(node));
    }

    #[test_log::test(tokio::test)]
    async fn test_register_validator_v2() {
        // The V2 registration event predates V3 but stays in on-chain history, so it must still
        // produce a node.
        let event = validator_registered_event(StdRng::seed_from_u64(1));
        let input = BlockInput::empty(1)
            .with_event(StakeTableV3Events::ValidatorRegisteredV2(event.clone()));
        let block = BlockData::empty(0).next(&NoMetadata, &input).await;

        let node = block
            .state
            .node_set
            .get(&event.account)
            .expect("V2-registered node present in node set");
        assert_eq!(
            node.staking_key,
            BLSPubKey::from(BLSPubKey::try_from(event.blsVK).unwrap()).into()
        );
        assert_eq!(
            node.state_key,
            StateVerKey::try_from(event.schnorrVK).unwrap().into()
        );
        assert_eq!(
            node.commission,
            Ratio::new(event.commission as usize, COMMISSION_BASIS_POINTS as usize),
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_register_validator_v1() {
        // The original (V1) registration event has no signatures and predates V2/V3 but stays in
        // on-chain history, so it must still produce a node.
        let v2 = validator_registered_event(StdRng::seed_from_u64(2));
        let event = ValidatorRegistered {
            account: v2.account,
            blsVk: v2.blsVK,
            schnorrVk: v2.schnorrVK,
            commission: v2.commission,
        };
        let input = BlockInput::empty(1).with_event(StakeTableV3Events::ValidatorRegistered(event));
        let block = BlockData::empty(0).next(&NoMetadata, &input).await;

        let node = block
            .state
            .node_set
            .get(&event.account)
            .expect("V1-registered node present in node set");
        assert_eq!(
            node.staking_key,
            BLSPubKey::from(BLSPubKey::try_from(event.blsVk).unwrap()).into()
        );
        assert_eq!(
            node.state_key,
            StateVerKey::try_from(event.schnorrVk).unwrap().into()
        );
        assert_eq!(
            node.commission,
            Ratio::new(event.commission as usize, COMMISSION_BASIS_POINTS as usize),
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_replay_consistency() {
        let mut block = BlockData::empty(0);
        let mut state = StakeTableState::default();
        let mut num_events = 0;

        let inputs = InputGenerator::from_events(EventGenerator::stake_table_events()).take(100);
        for input in inputs {
            tracing::info!(?input, "apply input");
            num_events += input.events.len();

            // Compute the full node set snapshot as the staking UI service would do it.
            let start = Instant::now();
            block = block.next(&NoMetadata, &input).await;
            tracing::debug!(elapsed = ?start.elapsed(), "updated BlockData");

            // Compute the Espresso validator set as the protocol does it.
            let start = Instant::now();
            for event in &input.events {
                if let L1Event::StakeTable(e) = event {
                    let Ok(stake_table_event) = e.as_ref().clone().try_into() else {
                        let event = serde_json::to_string(e.as_ref()).unwrap();
                        tracing::info!(%event, "skipping GCL-irrelevant contract event");
                        continue;
                    };
                    state.apply_event(stake_table_event).unwrap().unwrap();
                }
            }
            tracing::debug!(
                elapsed = ?start.elapsed(),
                events = input.events.len(),
                "updated StakeTableState",
            );

            check_stake_table_consistency(&block.state.node_set, &state);
        }

        tracing::info!(
            "complete replay, processed {num_events} events and ended with {} nodes",
            block.state.node_set.len()
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_large_state() {
        let mut block = BlockData::empty(0);

        // Realistically large state: 500 registered validators, 10000 delegators, each delegating
        // to 10 different nodes.
        for i in 0..500 {
            block.state.node_set.push(make_node(i));
        }
        for i in 0..10_000 {
            let delegator = Address::random();
            let mut wallet = Wallet::default();
            for j in 0..10 {
                let node = *block
                    .state
                    .node_set
                    .keys()
                    .nth((i + j) % block.state.node_set.len())
                    .unwrap();
                let delegation = Delegation {
                    delegator,
                    node,
                    amount: 1.try_into().unwrap(),
                };
                wallet.nodes.insert(node, delegation);
            }
            block.state.wallets.insert(delegator, wallet);
        }

        // Apply random events. It should take on average no more than 12 seconds (although in
        // practice it should be much less), since that is how long we have to process an L1 block
        // in the real world.
        let inputs = InputGenerator::default().take(100);
        let start = Instant::now();
        for input in inputs {
            block = block.next(&NoMetadata, &input).await;
        }
        let elapsed = start.elapsed();
        tracing::info!(?elapsed, avg_duration = ?elapsed / 100, "processed 100 inputs");
        assert!(elapsed / 100 < Duration::from_secs(12));
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_finalize_success() {
        let inputs = (1..3).map(BlockInput::empty).collect::<Vec<_>>();
        let stream = &mut VecStream::default();

        // Start with just the finalized state.
        let state = RwLock::new(from_blocks::<MemoryStorage, NoMetadata>([
            BlockData::empty(0),
        ]));

        // Apply blocks without finalizing a new block.
        for input in &inputs {
            State::handle_new_head(state.upgradable_read().await, stream, input)
                .await
                .unwrap();
        }

        // Apply a finalized block.
        let mut finalized = BlockInput::empty(3);
        finalized.finalized = block_id(2);
        State::handle_new_head(state.upgradable_read().await, stream, &finalized)
            .await
            .unwrap();

        // Check that the new block has been added and state has been garbage collected.
        let state = state.read().await;
        assert_eq!(state.blocks.len(), 2);
        assert_eq!(state.blocks[0].block(), block_snapshot(2));
        assert_eq!(state.blocks[1].block(), block_snapshot(3));
        assert_eq!(state.blocks_by_hash.len(), 2);
        assert_eq!(
            state.blocks_by_hash[&finalized.finalized.hash],
            finalized.finalized.number
        );
        assert_eq!(
            state.blocks_by_hash[&finalized.block.hash],
            finalized.block.number
        );

        // Check that the finalized snapshot has been persisted.
        assert_eq!(
            state
                .storage
                .finalized_snapshot()
                .await
                .unwrap()
                .unwrap()
                .block
                .id(),
            finalized.finalized
        );
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_finalize_storage_failure() {
        let inputs = (1..3).map(BlockInput::empty).collect::<Vec<_>>();
        let stream = &mut VecStream::default();

        // Start with just the finalized state.
        let state = RwLock::new(from_blocks::<FailStorage, NoMetadata>([BlockData::empty(
            0,
        )]));

        // Apply blocks without finalizing a new block.
        for input in &inputs {
            State::handle_new_head(state.upgradable_read().await, stream, input)
                .await
                .unwrap();
        }

        // Apply a finalized block. Storing the finalized snapshot will fail, and on failure the
        // state should not be modified.
        let initial_state = { state.read().await.clone() };
        let mut finalized = BlockInput::empty(3);
        finalized.finalized = block_id(2);
        State::handle_new_head(state.upgradable_read().await, stream, &finalized)
            .await
            .unwrap_err();
        let final_state = state.read().await;
        assert_eq!(initial_state.blocks, final_state.blocks);
        assert_eq!(initial_state.blocks_by_hash, final_state.blocks_by_hash);
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_subscribe_happy_path() {
        let mut stream = VecStream::infinite();
        for i in 1..3 {
            stream.push(BlockInput::empty(i));
        }

        // Start with just the finalized state.
        let state = Arc::new(RwLock::new(from_blocks::<MemoryStorage, NoMetadata>([
            BlockData::empty(0),
        ])));

        // Process the updates in `stream`.
        let state = subscribe_until(&state, stream, |state| state.blocks.len() >= 3).await;
        assert_eq!(state.blocks.len(), 3);
        assert_eq!(state.blocks_by_hash.len(), 3);
        for i in 0..3 {
            assert_eq!(state.blocks[i as usize].block(), block_snapshot(i));
            assert_eq!(state.blocks_by_hash[&block_id(i).hash], i);
        }
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_subscribe_reorg_head() {
        let inputs = (1..5).map(BlockInput::empty).collect::<Vec<_>>();

        let mut stream = VecStream::infinite();
        stream.push(inputs[0].clone());
        // For the second input, push something with the wrong hash, so that on the following input,
        // we will detect the reorg.
        let mut uncle = inputs[1].clone();
        uncle.block.hash = block_id(1000).hash;
        stream.push(uncle);
        // One more input will trigger the reorg handling when we find that the parent hash of this
        // block does not match the hash of the previous block.
        stream.push(inputs[2].clone());

        // Provide the correct sequence of blocks after reorging.
        stream = stream.with_reorg(inputs);

        // Start with just the finalized state.
        let state = Arc::new(RwLock::new(from_blocks::<MemoryStorage, NoMetadata>([
            BlockData::empty(0),
        ])));

        // Process the updates in `stream`.
        let state = subscribe_until(&state, stream, |state| state.blocks.len() >= 5).await;
        assert_eq!(state.blocks.len(), 5);
        assert_eq!(state.blocks_by_hash.len(), 5);
        for i in 0..5 {
            assert_eq!(state.blocks[i as usize].block(), block_snapshot(i));
            assert_eq!(state.blocks_by_hash[&block_id(i).hash], i);
        }
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_subscribe_reorg_finalized() {
        let mut inputs = (1..5).map(BlockInput::empty).collect::<Vec<_>>();

        let mut stream = VecStream::infinite();
        stream.push(inputs[0].clone());
        stream.push(inputs[1].clone());
        // The last input causes the first input to become finalized, but with a different hash than
        // we originally saw.
        inputs[2].finalized.number = 1;
        let finalized_hash = block_id(1000).hash;
        inputs[2].finalized.hash = finalized_hash;
        stream.push(inputs[2].clone());

        // This will causes us to reorg back to the original finalized block 0, after which we
        // produce a block stream consistent with the now-finalized hash.
        inputs[0].block.hash = finalized_hash;
        inputs[1].block.parent = finalized_hash;
        stream = stream.with_reorg(inputs.clone());

        // Start with just the genesis state.
        let state = Arc::new(RwLock::new(from_blocks::<MemoryStorage, NoMetadata>([
            BlockData::empty(0),
        ])));

        // Process the updates in `stream`.
        let state = subscribe_until(&state, stream, |state| state.blocks.len() >= 4).await;

        // We should have garbage collected block 0 after block 1 became finalized.
        assert_eq!(state.blocks.len(), 4);
        assert_eq!(state.blocks_by_hash.len(), 4);
        for (input, block) in inputs.iter().zip(&state.blocks) {
            assert_eq!(block.block().id(), input.block);
            assert_eq!(state.blocks_by_hash[&input.block.hash], input.block.number);
        }

        // Block 1 should have become finalized.
        assert_eq!(
            state
                .storage
                .finalized_snapshot()
                .await
                .unwrap()
                .unwrap()
                .block
                .id(),
            inputs[0].block
        );
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_restart() {
        let mut stream = VecStream::infinite();
        stream.push(BlockInput::empty(1));
        // Second block finalizes the first block.
        let mut block_2 = BlockInput::empty(2);
        block_2.finalized = block_id(1);
        stream.push(block_2);

        // Start up and run until block 1 is finalized.
        let genesis = Snapshot::empty(block_snapshot(0));
        let storage = MemoryStorage::default();
        let state = Arc::new(RwLock::new(
            State::new(
                storage.clone(),
                NoMetadata,
                genesis.clone(),
                &NoCatchup,
                PrometheusMetrics::default(),
            )
            .await
            .unwrap(),
        ));
        // Initializing the state should cause a genesis snapshot to be saved.
        assert_eq!(
            storage.finalized_snapshot().await.unwrap().unwrap(),
            genesis
        );
        let state = subscribe_until(&state, stream, |state| {
            state.blocks[0].block().number() == 1
        })
        .await;
        assert_eq!(state.blocks.len(), 2);
        assert_eq!(
            storage.finalized_snapshot().await.unwrap().unwrap().block,
            block_snapshot(1)
        );
        drop(state);

        // Restart and check that we reload the finalized snapshot (and don't use the genesis, for
        // which we will pass in some nonsense).
        let genesis = Snapshot::empty(block_snapshot(1000));
        let state = State::new(
            storage.clone(),
            NoMetadata,
            genesis,
            &NoCatchup,
            PrometheusMetrics::default(),
        )
        .await
        .unwrap();
        assert_eq!(state.blocks.len(), 1);
        assert_eq!(state.blocks[0].block(), block_snapshot(1));

        // Subscribe to new blocks starting from where we left off (with block 1 being finalized,
        // the next block would be block 2).
        let mut stream = VecStream::infinite();
        stream.push(BlockInput::empty(2));
        let state = Arc::new(RwLock::new(state));
        let state = subscribe_until(&state, stream, |state| state.blocks.len() >= 2).await;
        assert_eq!(state.blocks.len(), 2);
        assert_eq!(state.blocks[0].block(), block_snapshot(1));
        assert_eq!(state.blocks[1].block(), block_snapshot(2));
    }

    /// Helper for testing event handling.
    ///
    /// Pass in a single event or an event sequence. Get back the state after applying those events
    /// to the empty state. Perform whatever validation you want on the result.
    ///
    /// Automatically validates
    /// * L1 data is snapshotted correctly
    /// * the result of applying the each event is consistent with applying it to a
    ///   [`StakeTableState`].
    /// * if an event is invalid, the state is not modified and no updates are recorded.
    async fn test_events(
        metadata_fetcher: &impl MetadataFetcher,
        events: impl IntoIterator<Item = impl Into<L1Event>>,
    ) -> BlockData {
        let mut curr = BlockData::empty(0);
        let mut stake_table = StakeTableState::default();

        for (i, event) in events.into_iter().enumerate() {
            let event: L1Event = event.into();
            let number = i as u64 + 1;
            let next = curr
                .next(
                    metadata_fetcher,
                    &BlockInput::empty(number).with_event(event.clone()),
                )
                .await;
            assert_eq!(next.block().id(), block_id(number));

            // Calling `next` should always populate the update fields.
            let node_set_update = next.node_set_update.as_ref().unwrap();
            let wallets_update = next.wallets_update.as_ref().unwrap();

            if let Some(stake_table_event) = node_stake_table_event(&event) {
                // This event affects the stake table. Check consistency between `next` and the
                // consensus protocol's [`StakeTableState`].
                if !matches!(stake_table.apply_event(stake_table_event), Ok(Ok(_))) {
                    // This event was invalid and should not have changed the stake table.
                    assert_eq!(next.state.node_set, curr.state.node_set);
                    assert!(node_set_update.is_empty());
                    assert!(wallets_update.is_empty());
                }
                check_stake_table_consistency(&next.state.node_set, &stake_table);
            }

            curr = next;
        }

        curr
    }

    /// The event the Espresso node applies to its stake table for `event`, if any.
    fn node_stake_table_event(event: &L1Event) -> Option<StakeTableEvent> {
        match event {
            L1Event::StakeTable(ev) => StakeTableEvent::try_from(ev.as_ref().clone()).ok(),
            L1Event::StakeTableV4(ev) => Some(match ev.as_ref().clone() {
                StakeTableV4OnlyEvent::ValidatorRegistered(e) => e.into(),
                StakeTableV4OnlyEvent::SlhDsaKeyUpdated(e) => e.into(),
                StakeTableV4OnlyEvent::ConsensusKeysUpdated(e) => e.into(),
            }),
            L1Event::Reward(_) => None,
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_registered_v2_valid() {
        let mut event = validator_registered_event(rand::thread_rng());
        event.metadataUri = "".into();
        let block = test_events(
            &NoMetadata,
            [StakeTableV3Events::ValidatorRegisteredV2(event.clone())],
        )
        .await;
        let expected = NodeSetEntry::from_event_no_metadata(&event);
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set[&event.account], expected);
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_registered_v2_invalid_bls() {
        let mut event = validator_registered_event(rand::thread_rng());

        // Change the signature so it doesn't match the public key.
        event.blsSig = validator_registered_event(rand::thread_rng()).blsSig;

        let block = test_events(
            &NoMetadata,
            [StakeTableV3Events::ValidatorRegisteredV2(event)],
        )
        .await;
        assert_eq!(block.state.node_set.len(), 0);
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_registered_v2_invalid_schnorr() {
        let mut event = validator_registered_event(rand::thread_rng());

        // Change the signature so it doesn't match the public key.
        event.schnorrSig = validator_registered_event(rand::thread_rng()).schnorrSig;

        let block = test_events(
            &NoMetadata,
            [StakeTableV3Events::ValidatorRegisteredV2(event)],
        )
        .await;
        assert_eq!(block.state.node_set.len(), 0);
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_exit_valid() {
        let node = validator_registered_event(rand::thread_rng());
        let next = test_events(
            &NoMetadata,
            [
                StakeTableV3Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV3Events::ValidatorExit(ValidatorExit {
                    validator: node.account,
                }),
            ],
        )
        .await;
        assert_eq!(next.state.node_set.len(), 0);
        assert_eq!(
            next.node_set_update.as_ref().unwrap(),
            &[FullNodeSetDiff::NodeExit(NodeExit {
                address: node.account,
                exit_time: next.block().timestamp() + next.block().exit_escrow_period
            })]
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_exit_invalid_not_found() {
        test_events(
            &NoMetadata,
            [StakeTableV3Events::ValidatorExit(ValidatorExit {
                validator: Address::random(),
            })],
        )
        .await;
    }

    #[test_log::test(tokio::test)]
    async fn test_event_registration_no_metadata() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".into();
        let block = test_events(
            &NoMetadata,
            [StakeTableV3Events::ValidatorRegisteredV2(node.clone())],
        )
        .await;
        assert_eq!(block.state.node_set[&node.account].metadata, None);
    }

    #[test_log::test(tokio::test)]
    async fn test_event_registration_with_metadata() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "https://testmetadata.com".to_string();
        let block: BlockData = test_events(
            &ConstMetadata::with_key(PubKey::from(BLSPubKey::try_from(node.blsVK).unwrap())),
            [StakeTableV3Events::ValidatorRegisteredV2(node.clone())],
        )
        .await;
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri: node.metadataUri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key: PubKey::from(BLSPubKey::try_from(node.blsVK).unwrap()),
                    ..Default::default()
                })
            })
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_registration_with_metadata_wrong_pub_key() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "https://testmetadata.com".to_string();
        let block: BlockData = test_events(
            // Use default metadata, not one with a public key corresponding to this node.
            &ConstMetadata::default(),
            [StakeTableV3Events::ValidatorRegisteredV2(node.clone())],
        )
        .await;
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri: node.metadataUri.parse().unwrap(),
                content: None
            })
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_updated_no_metadata() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "https://testmetadata.com".to_string();
        let block = test_events(
            &ConstMetadata::default(),
            [
                StakeTableV3Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV3Events::MetadataUriUpdated(MetadataUriUpdated {
                    validator: node.account,
                    metadataUri: "".to_string(),
                }),
            ],
        )
        .await;
        assert_eq!(block.state.node_set[&node.account].metadata, None);
    }

    #[test_log::test(tokio::test)]
    async fn test_event_updated_with_metadata() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".to_string();

        let uri = "https://testmetadata.com";
        let block = test_events(
            &ConstMetadata::with_key(PubKey::from(BLSPubKey::try_from(node.blsVK).unwrap())),
            [
                StakeTableV3Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV3Events::MetadataUriUpdated(MetadataUriUpdated {
                    validator: node.account,
                    metadataUri: uri.to_string(),
                }),
            ],
        )
        .await;
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key: PubKey::from(BLSPubKey::try_from(node.blsVK).unwrap()),
                    ..Default::default()
                })
            })
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_updated_with_metadata_wrong_pub_key() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".to_string();

        let uri = "https://testmetadata.com";
        let block = test_events(
            // Use default metadata, not one with a public key corresponding to this node.
            &ConstMetadata::default(),
            [
                StakeTableV3Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV3Events::MetadataUriUpdated(MetadataUriUpdated {
                    validator: node.account,
                    metadataUri: uri.to_string(),
                }),
            ],
        )
        .await;
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: None
            })
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_exit_escrow_period_updated() {
        let block = test_events(
            &NoMetadata,
            [StakeTableV3Events::ExitEscrowPeriodUpdated(
                ExitEscrowPeriodUpdated {
                    newExitEscrowPeriod: 12345,
                },
            )],
        )
        .await;
        assert_eq!(block.block().exit_escrow_period, 12345);
    }

    #[test_log::test(tokio::test)]
    async fn test_exit_escrow_period_updated_and_validator_exit_in_same_block() {
        let genesis = BlockData::empty(0);
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".into();

        let input = BlockInput::empty(1)
            .with_event(StakeTableV3Events::ValidatorRegisteredV2(node.clone()))
            .with_event(StakeTableV3Events::ExitEscrowPeriodUpdated(
                ExitEscrowPeriodUpdated {
                    newExitEscrowPeriod: genesis.block().exit_escrow_period + 100,
                },
            ))
            .with_event(StakeTableV3Events::ValidatorExit(ValidatorExit {
                validator: node.account,
            }));
        let block = genesis.next(&NoMetadata, &input).await;
        assert!(block.state.node_set.is_empty());
        assert_eq!(
            block.block().exit_escrow_period,
            genesis.block().exit_escrow_period + 100
        );
        assert_eq!(
            block.node_set_update.as_ref().unwrap(),
            &[
                FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry::from_event_no_metadata(&node))),
                FullNodeSetDiff::NodeExit(NodeExit {
                    address: node.account,
                    exit_time: block.block().timestamp() + block.block().exit_escrow_period
                })
            ]
        );
    }

    // tests edge case where a delegator can have both
    // a pending undelegation AND a pending exit for the same validator.
    #[test_log::test(tokio::test)]
    async fn test_simultaneous_pending_undelegation_and_exit() {
        let delegator = Address::random();

        // Create a validator registration event
        let validator_reg = validator_registered_event(rand::thread_rng());
        let validator_address = validator_reg.account;

        // Register validator and delegate
        let events = vec![
            StakeTableV3Events::ValidatorRegisteredV2(validator_reg.clone()),
            StakeTableV3Events::Delegated(Delegated {
                delegator,
                validator: validator_address,
                amount: U256::from(1000),
            }),
        ];
        let block1 = test_events(&NoMetadata, events).await;

        // Verify delegation exists
        let wallet = block1.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.len(), 1);
        assert_eq!(
            wallet.nodes.get(&validator_address).unwrap().amount,
            U256::from(1000)
        );
        assert_eq!(wallet.pending_undelegations.len(), 0);
        assert_eq!(wallet.pending_exits.len(), 0);

        // undelegation of 400 tokens
        let block2 = block1
            .next(
                &NoMetadata,
                &BlockInput::empty(2).with_event(StakeTableV3Events::Undelegated(Undelegated {
                    delegator,
                    validator: validator_address,
                    amount: U256::from(400),
                })),
            )
            .await;

        // Verify
        let wallet = block2.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.len(), 1);
        assert_eq!(
            wallet.nodes.get(&validator_address).unwrap().amount,
            U256::from(600)
        ); // Remaining delegation
        assert_eq!(wallet.pending_undelegations.len(), 1);
        assert_eq!(
            wallet
                .pending_undelegations
                .get(&validator_address)
                .unwrap()
                .amount,
            U256::from(400)
        );
        assert_eq!(wallet.pending_exits.len(), 0);

        // Validator exits
        let block3 = block2
            .next(
                &NoMetadata,
                &BlockInput::empty(3).with_event(StakeTableV3Events::ValidatorExit(
                    ValidatorExit {
                        validator: validator_address,
                    },
                )),
            )
            .await;

        // Verify both pending operations exists
        let wallet = block3.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.len(), 0);
        assert_eq!(wallet.pending_undelegations.len(), 1);
        assert_eq!(
            wallet
                .pending_undelegations
                .get(&validator_address)
                .unwrap()
                .amount,
            U256::from(400)
        );
        assert_eq!(wallet.pending_exits.len(), 1);
        assert_eq!(
            wallet.pending_exits.get(&validator_address).unwrap().amount,
            U256::from(600)
        ); // Exit for remaining delegation

        // Withdraw the undelegation
        let block4 = block3
            .next(
                &NoMetadata,
                &BlockInput::empty(4).with_event(StakeTableV3Events::WithdrawalClaimed(
                    WithdrawalClaimed {
                        delegator,
                        validator: validator_address,
                        undelegationId: 0,
                        amount: U256::from(400),
                    },
                )),
            )
            .await;

        // Verify undelegation withdrawn but exit still pending
        let wallet = block4.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.len(), 0);
        assert_eq!(wallet.pending_undelegations.len(), 0);
        assert_eq!(wallet.pending_exits.len(), 1);
        assert_eq!(
            wallet.pending_exits.get(&validator_address).unwrap().amount,
            U256::from(600)
        );

        // Withdraw the exit
        let block5 = block4
            .next(
                &NoMetadata,
                &BlockInput::empty(5).with_event(StakeTableV3Events::ValidatorExitClaimed(
                    ValidatorExitClaimed {
                        delegator,
                        validator: validator_address,
                        amount: U256::from(600),
                    },
                )),
            )
            .await;

        let wallet = block5.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.len(), 0);
        assert_eq!(wallet.pending_undelegations.len(), 0);
        assert_eq!(wallet.pending_exits.len(), 0);
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_catchup_consistency() {
        // Generate a bunch of events. We will break these events into blocks and replay them two
        // ways:
        // * One state applies the events block by block as in normal operation
        // * One state starts from genesis and applies all events at once
        //
        // They should end up with the same state snapshot.
        let events = EventGenerator::default().take(500).collect::<Vec<_>>();

        // Both states will start from the same genesis, the only difference is one starts before
        // the blocks are generated, and one starts later and needs to catch up.
        let genesis = Snapshot::empty(block_snapshot(0));

        // Segment events into blocks (starting from block 1).
        let blocks = InputGenerator::from_events(events.clone())
            .from_block(1)
            .collect::<Vec<_>>();
        let last_block = blocks.last().unwrap();

        // Start the normal state.
        let state_block_by_block = Arc::new(RwLock::new(
            State::new(
                MemoryStorage::default(),
                NoMetadata,
                genesis.clone(),
                &NoCatchup,
                PrometheusMetrics::default(),
            )
            .await
            .unwrap(),
        ));
        let mut stream = VecStream::infinite();
        for block in &blocks {
            stream.push(block.clone());
        }
        let state_block_by_block = subscribe_until(&state_block_by_block, stream, |state| {
            state.latest_l1_block().number == last_block.block.number
        })
        .await;

        // Have a state do fast catchup from genesis.
        let state_catchup = State::new(
            MemoryStorage::default(),
            NoMetadata,
            genesis,
            &CatchupFromEvents::from_blocks(blocks.clone()),
            PrometheusMetrics::default(),
        )
        .await
        .unwrap();

        // Both states end up with the same snapshot.
        assert_eq!(
            state_block_by_block.blocks.last().unwrap().state,
            state_catchup.blocks.last().unwrap().state
        );

        // The normal state has the whole history.
        assert_eq!(state_block_by_block.blocks.len(), 1 + blocks.len());

        // The caught up state only has the latest block.
        assert_eq!(state_catchup.blocks.len(), 1);
    }

    #[test_log::test(tokio::test)]
    async fn test_metadata_refresh() {
        let node = ValidatorRegisteredV2 {
            metadataUri: "https://www.metadata.com".into(),
            ..validator_registered_event(rand::thread_rng())
        };
        let uri: Url = node.metadataUri.parse().unwrap();

        let mut block = BlockData::empty(0);

        // Suppose we register a node and for some reason (possibly the third party website is down,
        // possibly our own network fails) we fail to fetch the metadata. We will register this node
        // as having the default metadata for a time.
        block = block
            .next(
                &NoMetadata,
                &BlockInput::empty(1)
                    .with_event(StakeTableV3Events::ValidatorRegisteredV2(node.clone())),
            )
            .await;
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri: uri.clone(),
                content: None,
            })
        );

        // Eventually, after processing a number of blocks, regardless of the events in those
        // blocks, we will refresh the node's metadata, which gives us another chance to load it
        // successfully.
        let content = NodeMetadataContent {
            pub_key: PubKey::from(BLSPubKey::try_from(node.blsVK).unwrap()),
            name: Some("refreshed".into()),
            ..Default::default()
        };
        for i in 0..METADATA_REFRESH_BLOCKS {
            block = block
                .next(
                    &vec![(uri.clone(), Some(content.clone()))],
                    &BlockInput::empty(2 + i),
                )
                .await;
        }
        assert_eq!(
            block.state.node_set[&node.account].metadata,
            Some(NodeMetadata {
                uri,
                content: Some(content)
            })
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_refresh_metadata() {
        // With five nodes, we cover the five cases that we can encounter in `refresh_metadata`:
        // * One node that has no metadata
        // * One whose metadata doesn't change
        // * One that has metadata and fails to refresh, so we keep the old metadata
        // * One that has metadata and refreshes with the wrong public key, so we keep the old
        //   metadata
        // * One that refreshes and changes.
        let metadata_const = NodeMetadata {
            uri: "https://const-metadata.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                pub_key: PubKey::try_from(&make_node(1).staking_key).unwrap(),
                name: Some("const".into()),
                ..Default::default()
            }),
        };
        let metadata_fail = NodeMetadata {
            uri: "https://fail-metadata.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                pub_key: PubKey::try_from(&make_node(2).staking_key).unwrap(),
                name: Some("fail".into()),
                ..Default::default()
            }),
        };
        let metadata_pub_key = NodeMetadata {
            uri: "https://metadata-with-pub-key.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                name: Some("pub-key".into()),
                pub_key: PubKey::try_from(&make_node(3).staking_key).unwrap(),
                ..Default::default()
            }),
        };
        let metadata_change = NodeMetadata {
            uri: "https://change-metadata.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                pub_key: PubKey::try_from(&make_node(4).staking_key).unwrap(),
                name: Some("change".into()),
                ..Default::default()
            }),
        };
        let after_change_metadata = NodeMetadataContent {
            name: Some("changed metadata".into()),
            ..metadata_change.content.clone().unwrap()
        };

        let mut state = Snapshot::empty(block_snapshot(0));
        state.node_set = NodeSet(
            [
                NodeSetEntry {
                    metadata: None,
                    ..make_node(0)
                },
                NodeSetEntry {
                    metadata: Some(metadata_const.clone()),
                    ..make_node(1)
                },
                NodeSetEntry {
                    metadata: Some(metadata_fail.clone()),
                    ..make_node(2)
                },
                NodeSetEntry {
                    metadata: Some(metadata_pub_key.clone()),
                    ..make_node(3)
                },
                NodeSetEntry {
                    metadata: Some(metadata_change.clone()),
                    ..make_node(4)
                },
            ]
            .into_iter()
            .map(|node| (node.address, node))
            .collect(),
        );

        let fetcher = vec![
            (metadata_const.uri, metadata_const.content),
            (metadata_fail.uri, None),
            (
                metadata_pub_key.uri,
                Some(NodeMetadataContent {
                    pub_key: PubKey::try_from(&make_node(100).staking_key).unwrap(),
                    ..metadata_pub_key.content.clone().unwrap()
                }),
            ),
            (
                metadata_change.uri.clone(),
                Some(after_change_metadata.clone()),
            ),
        ];
        assert_eq!(
            state.refresh_metadata(&fetcher).await,
            [NodeSetEntry {
                metadata: Some(NodeMetadata {
                    uri: metadata_change.uri,
                    content: Some(after_change_metadata)
                }),
                ..make_node(4)
            }]
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_refresh_and_update_metadata_same_block() {
        // If we get a `MetadataUriUpdated` event in the same block that has an automatic metadata
        // refresh, we prioritize the metadata from the URI in the contract event.

        let before = NodeMetadata {
            uri: "https://before.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                pub_key: PubKey::try_from(&make_node(0).staking_key).unwrap(),
                name: Some("before".to_string()),
                ..Default::default()
            }),
        };
        let after = NodeMetadata {
            uri: "https://after.com".parse().unwrap(),
            content: Some(NodeMetadataContent {
                pub_key: PubKey::try_from(&make_node(0).staking_key).unwrap(),
                name: Some("after".to_string()),
                ..Default::default()
            }),
        };

        let mut state = Snapshot::empty(block_snapshot(METADATA_REFRESH_BLOCKS - 1));
        let node = NodeSetEntry {
            metadata: Some(before.clone()),
            ..make_node(0)
        };
        state.node_set = NodeSet(
            [node.clone()]
                .into_iter()
                .map(|node| (node.address, node))
                .collect(),
        );

        let fetcher = vec![
            (before.uri, before.content),
            (after.uri.clone(), after.content.clone()),
        ];
        let update = state
            .apply(
                &fetcher,
                block_id(METADATA_REFRESH_BLOCKS),
                12 * METADATA_REFRESH_BLOCKS,
                [&StakeTableV3Events::MetadataUriUpdated(MetadataUriUpdated {
                    validator: node.address,
                    metadataUri: after.uri.to_string(),
                })
                .into()],
            )
            .await;
        assert_eq!(state.node_set[&node.address].metadata, Some(after.clone()));
        assert_eq!(
            update.node_set_diffs,
            [FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                metadata: Some(after),
                ..node
            }))]
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_registration_valid() {
        let (validator, slh_dsa_key, event) = validator_registered_v4_event();
        let block = test_events(
            &NoMetadata,
            [StakeTableV4OnlyEvent::ValidatorRegistered(event.clone())],
        )
        .await;

        // A V4 validator has no BLS key: its SLH-DSA key is its staking key.
        let expected = NodeSetEntry {
            address: event.account,
            staking_key: slh_dsa_staking_key(&slh_dsa_key),
            state_key: schnorr_state_key(&validator),
            stake: ESPTokenAmount::ZERO,
            commission: Ratio::new(event.commission.into(), COMMISSION_BASIS_POINTS.into()),
            metadata: None,
        };
        assert_eq!(expected.staking_key.tag(), "SLH_DSA_SHA2_128F_VER_KEY");
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set[&event.account], expected);
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_registration_invalid_schnorr() {
        let (_, _, mut event) = validator_registered_v4_event();

        // A proof of another Schnorr key, for another account.
        event.schnorrSig = TestValidator::random().schnorr_sig;

        let block = test_events(
            &NoMetadata,
            [StakeTableV4OnlyEvent::ValidatorRegistered(event)],
        )
        .await;
        assert!(block.state.node_set.is_empty());
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_registration_invalid_slh_dsa() {
        let (_, _, mut event) = validator_registered_v4_event();

        // A proof of another SLH-DSA key, for the same account.
        event.slhDsaSig = slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), event.account);

        let block = test_events(
            &NoMetadata,
            [StakeTableV4OnlyEvent::ValidatorRegistered(event)],
        )
        .await;
        assert!(block.state.node_set.is_empty());
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_registration_with_metadata() {
        let (_, slh_dsa_key, mut event) = validator_registered_v4_event();
        event.metadataUri = "https://testmetadata.com".to_string();

        // Metadata naming the validator's SLH-DSA key is authentic.
        let pub_key = PubKey::from(SlhDsaPubKey::from(slh_dsa_key_bytes(&slh_dsa_key)));
        let block = test_events(
            &ConstMetadata::with_key(pub_key),
            [StakeTableV4OnlyEvent::ValidatorRegistered(event.clone())],
        )
        .await;

        let node = block.state.node_set[&event.account].clone();
        assert_eq!(
            node.metadata,
            Some(NodeMetadata {
                uri: event.metadataUri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key,
                    ..Default::default()
                })
            })
        );
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(node))]
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_registration_with_metadata_wrong_pub_key() {
        let (validator, _, mut event) = validator_registered_v4_event();
        event.metadataUri = "https://testmetadata.com".to_string();

        // Metadata naming the validator's BLS key, which it did not register, or another SLH-DSA
        // key, is not authentic. As for a V2 registration, the URI is kept and the content
        // dropped.
        let other_keys = [
            PubKey::from(BLSPubKey::try_from(validator.bls_vk).unwrap()),
            PubKey::from(SlhDsaPrivKey::generate().unwrap().public_key()),
        ];
        for pub_key in other_keys {
            tracing::info!(%pub_key, "metadata naming another key");
            let block = test_events(
                &ConstMetadata::with_key(pub_key),
                [StakeTableV4OnlyEvent::ValidatorRegistered(event.clone())],
            )
            .await;
            assert_eq!(
                block.state.node_set[&event.account].metadata,
                Some(NodeMetadata {
                    uri: event.metadataUri.parse().unwrap(),
                    content: None
                })
            );
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_delegate_undelegate() {
        let (_, _, event) = validator_registered_v4_event();
        let validator = event.account;
        let delegator = Address::random();
        let registered = L1Event::from(StakeTableV4OnlyEvent::ValidatorRegistered(event));
        let delegated = L1Event::from(StakeTableV3Events::Delegated(Delegated {
            delegator,
            validator,
            amount: U256::from(1000),
        }));
        let undelegated = L1Event::from(StakeTableV3Events::Undelegated(Undelegated {
            delegator,
            validator,
            amount: U256::from(400),
        }));

        // Delegate.
        let block = test_events(&NoMetadata, [registered.clone(), delegated.clone()]).await;
        let node = block.state.node_set[&validator].clone();
        assert_eq!(node.stake, U256::from(1000));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(node))]
        );
        let delegation = Delegation {
            delegator,
            node: validator,
            amount: U256::from(1000),
        };
        let wallet = block.state.wallets.get(&delegator).unwrap();
        assert_eq!(wallet.nodes.get(&validator), Some(&delegation));
        assert_eq!(
            block.wallets_update.unwrap(),
            BTreeMap::from([(delegator, vec![WalletDiff::DelegatedToNode(delegation)])])
        );

        // Undelegate part of it.
        let block = test_events(&NoMetadata, [registered, delegated, undelegated]).await;
        let node = block.state.node_set[&validator].clone();
        assert_eq!(node.stake, U256::from(600));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(node))]
        );
        let wallet = block.state.wallets.get(&delegator).unwrap();
        assert_eq!(
            wallet.nodes.get(&validator).unwrap().amount,
            U256::from(600)
        );
        assert_eq!(
            wallet.pending_undelegations.get(&validator).unwrap().amount,
            U256::from(400)
        );
        assert_eq!(block.wallets_update.unwrap()[&delegator].len(), 1);
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_slh_dsa_key_updated_unknown_validator() {
        let (_, _, event) = validator_registered_v4_event();
        let registered = L1Event::from(StakeTableV4OnlyEvent::ValidatorRegistered(event));
        let update = L1Event::from(StakeTableV4OnlyEvent::SlhDsaKeyUpdated(slh_dsa_key_update(
            Address::random(),
            &SlhDsaPrivKey::generate().unwrap(),
        )));

        let before = test_events(&NoMetadata, [registered.clone()]).await;
        let block = test_events(&NoMetadata, [registered, update]).await;
        assert_eq!(block.state.node_set, before.state.node_set);
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_slh_dsa_key_updated_invalid_proof() {
        let (_, slh_dsa_key, event) = validator_registered_v4_event();
        let account = event.account;

        // A proof of another key than the new one.
        let mut update = slh_dsa_key_update(account, &SlhDsaPrivKey::generate().unwrap());
        update.slhDsaSig = slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), account);

        let block = test_events(
            &NoMetadata,
            [
                StakeTableV4OnlyEvent::ValidatorRegistered(event),
                StakeTableV4OnlyEvent::SlhDsaKeyUpdated(update),
            ],
        )
        .await;
        assert_eq!(
            block.state.node_set[&account].staking_key,
            slh_dsa_staking_key(&slh_dsa_key)
        );
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_slh_dsa_key_updated_bls_validator() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".into();
        let update = slh_dsa_key_update(node.account, &SlhDsaPrivKey::generate().unwrap());

        // A validator with a BLS key keeps it as its staking key.
        let block = test_events(
            &NoMetadata,
            [
                L1Event::from(StakeTableV3Events::ValidatorRegisteredV2(node.clone())),
                L1Event::from(StakeTableV4OnlyEvent::SlhDsaKeyUpdated(update)),
            ],
        )
        .await;
        assert_eq!(
            block.state.node_set[&node.account],
            NodeSetEntry::from_event_no_metadata(&node)
        );
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_slh_dsa_key_updated_slh_dsa_validator() {
        let (_, slh_dsa_key, mut event) = validator_registered_v4_event();
        event.metadataUri = "https://testmetadata.com".to_string();
        let account = event.account;
        let fetcher = ConstMetadata::with_key(PubKey::from(SlhDsaPubKey::from(slh_dsa_key_bytes(
            &slh_dsa_key,
        ))));
        let registered = L1Event::from(StakeTableV4OnlyEvent::ValidatorRegistered(event));
        let delegated = L1Event::from(StakeTableV3Events::Delegated(Delegated {
            delegator: Address::random(),
            validator: account,
            amount: U256::from(1000),
        }));
        let new_key = SlhDsaPrivKey::generate().unwrap();
        let update = L1Event::from(StakeTableV4OnlyEvent::SlhDsaKeyUpdated(slh_dsa_key_update(
            account, &new_key,
        )));

        let before = test_events(&fetcher, [registered.clone(), delegated.clone()]).await;
        let before = before.state.node_set[&account].clone();
        assert_eq!(before.stake, U256::from(1000));
        assert!(before.metadata.as_ref().unwrap().content.is_some());

        // Only the staking key changes.
        let block = test_events(&fetcher, [registered, delegated, update]).await;
        let expected = NodeSetEntry {
            staking_key: slh_dsa_staking_key(&new_key),
            ..before
        };
        assert_eq!(block.state.node_set[&account], expected);
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_consensus_keys_updated_unknown_validator() {
        let (_, _, event) = validator_registered_v4_event();
        let registered = L1Event::from(StakeTableV4OnlyEvent::ValidatorRegistered(event));
        let update = L1Event::from(StakeTableV4OnlyEvent::ConsensusKeysUpdated(key_update_v4(
            &TestValidator::random(),
            &SlhDsaPrivKey::generate().unwrap(),
        )));

        let before = test_events(&NoMetadata, [registered.clone()]).await;
        let block = test_events(&NoMetadata, [registered, update]).await;
        assert_eq!(block.state.node_set, before.state.node_set);
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_consensus_keys_updated_invalid_schnorr() {
        let (validator, slh_dsa_key, event) = validator_registered_v4_event();
        let account = event.account;

        // A proof of another Schnorr key, for another account.
        let mut update = key_update_v4(
            &validator.randomize_keys(),
            &SlhDsaPrivKey::generate().unwrap(),
        );
        update.schnorrSig = TestValidator::random().schnorr_sig;

        let block = test_events(
            &NoMetadata,
            [
                StakeTableV4OnlyEvent::ValidatorRegistered(event),
                StakeTableV4OnlyEvent::ConsensusKeysUpdated(update),
            ],
        )
        .await;
        let node = &block.state.node_set[&account];
        assert_eq!(node.staking_key, slh_dsa_staking_key(&slh_dsa_key));
        assert_eq!(node.state_key, schnorr_state_key(&validator));
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_consensus_keys_updated_invalid_slh_dsa() {
        let (validator, slh_dsa_key, event) = validator_registered_v4_event();
        let account = event.account;

        // A proof of another SLH-DSA key than the new one.
        let mut update = key_update_v4(
            &validator.randomize_keys(),
            &SlhDsaPrivKey::generate().unwrap(),
        );
        update.slhDsaSig = slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), account);

        let block = test_events(
            &NoMetadata,
            [
                StakeTableV4OnlyEvent::ValidatorRegistered(event),
                StakeTableV4OnlyEvent::ConsensusKeysUpdated(update),
            ],
        )
        .await;
        let node = &block.state.node_set[&account];
        assert_eq!(node.staking_key, slh_dsa_staking_key(&slh_dsa_key));
        assert_eq!(node.state_key, schnorr_state_key(&validator));
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_consensus_keys_updated_bls_validator() {
        let mut node = validator_registered_event(rand::thread_rng());
        node.metadataUri = "".into();
        let new_keys = TestValidator::random_update_keys(node.account, node.commission);
        let update = key_update_v4(&new_keys, &SlhDsaPrivKey::generate().unwrap());

        // The Schnorr key changes. The BLS key stays the staking key.
        let block = test_events(
            &NoMetadata,
            [
                L1Event::from(StakeTableV3Events::ValidatorRegisteredV2(node.clone())),
                L1Event::from(StakeTableV4OnlyEvent::ConsensusKeysUpdated(update)),
            ],
        )
        .await;
        let expected = NodeSetEntry {
            state_key: schnorr_state_key(&new_keys),
            ..NodeSetEntry::from_event_no_metadata(&node)
        };
        assert_eq!(block.state.node_set[&node.account], expected);
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_v4_consensus_keys_updated_slh_dsa_validator() {
        let (validator, slh_dsa_key, mut event) = validator_registered_v4_event();
        event.metadataUri = "https://testmetadata.com".to_string();
        let account = event.account;
        let fetcher = ConstMetadata::with_key(PubKey::from(SlhDsaPubKey::from(slh_dsa_key_bytes(
            &slh_dsa_key,
        ))));
        let registered = L1Event::from(StakeTableV4OnlyEvent::ValidatorRegistered(event));
        let delegated = L1Event::from(StakeTableV3Events::Delegated(Delegated {
            delegator: Address::random(),
            validator: account,
            amount: U256::from(1000),
        }));
        let new_keys = validator.randomize_keys();
        let new_key = SlhDsaPrivKey::generate().unwrap();
        let update = L1Event::from(StakeTableV4OnlyEvent::ConsensusKeysUpdated(key_update_v4(
            &new_keys, &new_key,
        )));

        let before = test_events(&fetcher, [registered.clone(), delegated.clone()]).await;
        let before = before.state.node_set[&account].clone();
        assert_eq!(before.stake, U256::from(1000));
        assert!(before.metadata.as_ref().unwrap().content.is_some());

        // Both keys change.
        let block = test_events(&fetcher, [registered, delegated, update]).await;
        let expected = NodeSetEntry {
            staking_key: slh_dsa_staking_key(&new_key),
            state_key: schnorr_state_key(&new_keys),
            ..before
        };
        assert_eq!(block.state.node_set[&account], expected);
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test]
    fn test_v4_event_debug_is_short() {
        let (validator, _, registration) = validator_registered_v4_event();
        assert_eq!(registration.slhDsaSig.len(), 17_088);
        let events = [
            StakeTableV4OnlyEvent::ValidatorRegistered(registration),
            StakeTableV4OnlyEvent::SlhDsaKeyUpdated(slh_dsa_key_update(
                validator.account,
                &SlhDsaPrivKey::generate().unwrap(),
            )),
            StakeTableV4OnlyEvent::ConsensusKeysUpdated(key_update_v4(
                &validator.randomize_keys(),
                &SlhDsaPrivKey::generate().unwrap(),
            )),
        ];

        let account = alloy::hex::encode(validator.account);
        for event in events {
            let output = format!("{:?}", L1Event::from(event));
            tracing::info!(%output, "Debug output");
            assert!(output.len() < 500, "Debug output of {} bytes", output.len());
            assert!(
                output.to_lowercase().contains(&account),
                "Debug output {output} does not name {account}"
            );
        }
    }
}
