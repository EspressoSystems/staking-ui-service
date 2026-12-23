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
        StakeTableV4::{
            ConsensusKeysUpdatedV4, SlhDsaKeyUpdated, StakeTableV4Events, ValidatorRegistered,
            ValidatorRegisteredV4,
        },
    },
    stake_table::{SlhDsaKeyBytes, StakeTableSolError},
};
use hotshot_types::{light_client::StateVerKey, signature_key::BLSPubKey, slh_dsa::SlhDsaPubKey};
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
                unlisted: block.state.unlisted.clone(),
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

    /// The validators registered on L1 that the node set does not list yet, as of this L1 block.
    pub unlisted: UnlistedValidators,
}

impl Snapshot {
    /// An empty snapshot starting at the given L1 block.
    pub fn empty(block: L1BlockSnapshot) -> Self {
        Self::new(
            block,
            Default::default(),
            Default::default(),
            Default::default(),
        )
    }

    /// A snapshot from an L1 block snapshot and snapshots of the node set, the wallet state and
    /// the unlisted validators.
    pub fn new(
        block: L1BlockSnapshot,
        node_set: NodeSet,
        wallets: Wallets,
        unlisted: UnlistedValidators,
    ) -> Self {
        Self {
            block,
            node_set,
            wallets,
            unlisted,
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
            unlisted: self.unlisted.clone(),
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
                // V4 registrations, which carry no BLS key, are handled below.
                ev @ (StakeTableV4Events::ValidatorRegisteredV2(_)
                | StakeTableV4Events::ValidatorRegisteredV3(_)) => {
                    // Authenticate signatures. The contract doesn't check all the signatures. As
                    // the Espresso node does, keep a registration whose signatures do not verify,
                    // unlisted, until a key update authenticates it.
                    let (name, account, commission, metadata_uri, bls_vk, keys) = match ev {
                        StakeTableV4Events::ValidatorRegisteredV2(ev) => (
                            "ValidatorRegisteredV2",
                            ev.account,
                            ev.commission,
                            &ev.metadataUri,
                            ev.blsVK,
                            ev.authenticate(),
                        ),
                        StakeTableV4Events::ValidatorRegisteredV3(ev) => (
                            "ValidatorRegisteredV3",
                            ev.account,
                            ev.commission,
                            &ev.metadataUri,
                            ev.blsVK,
                            ev.authenticate(),
                        ),
                        _ => unreachable!(),
                    };
                    match keys {
                        Ok((bls, schnorr)) => {
                            let node = node_set_entry(account, commission, bls.into(), schnorr);
                            node_update(Some(
                                with_metadata(metadata_fetcher, node, metadata_uri).await,
                            ))
                        }
                        Err(err) => {
                            tracing::warn!(%account, "got unauthenticated {name} event: {err:#}");
                            let bls_key = BLSPubKey::try_from(bls_vk).ok();
                            self.keep_unlisted(
                                account,
                                commission,
                                metadata_uri,
                                PendingKeys::Unauthenticated { bls_key },
                            );
                            Default::default()
                        }
                    }
                }
                StakeTableV4Events::ValidatorRegistered(ev) => {
                    tracing::warn!("received V1 ValidatorRegistered event");
                    match NodeSetEntry::try_from(ev) {
                        Ok(node) => node_update(Some(node)),
                        Err(err) => {
                            tracing::warn!(
                                "got unauthenticated ValidatorRegistered event: {err:#}"
                            );
                            let bls_key = BLSPubKey::try_from(ev.blsVk).ok();
                            self.keep_unlisted(
                                ev.account,
                                ev.commission,
                                "",
                                PendingKeys::Unauthenticated { bls_key },
                            );
                            Default::default()
                        }
                    }
                }
                StakeTableV4Events::ExitEscrowPeriodUpdated(ev) => {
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
                ev @ (StakeTableV4Events::ValidatorExit(_)
                | StakeTableV4Events::ValidatorExitV2(_)) => {
                    let (validator, exit_time) = match ev {
                        StakeTableV4Events::ValidatorExit(e) => {
                            (e.validator, timestamp + self.block.exit_escrow_period)
                        }
                        StakeTableV4Events::ValidatorExitV2(e) => {
                            (e.validator, e.unlocksAt.to::<u64>())
                        }
                        _ => unreachable!(),
                    };

                    let node_diffs = if self.node_set.contains_key(&validator) {
                        vec![FullNodeSetDiff::NodeExit(NodeExit {
                            address: validator,
                            exit_time,
                        })]
                    } else if self.unlisted.remove(&validator).is_some() {
                        // The node set never listed it.
                        vec![]
                    } else {
                        // This should not happen, but if we somehow see a validator exit event for
                        // a non-existent validator:
                        // * don't generate an invalid diff to pass along to the front end
                        // * complain loudly because it probably means our node set is out of sync
                        //   with the contract

                        tracing::error!(%validator, "got ValidatorExit event for non-existent validator");
                        return Default::default();
                    };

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

                    (node_diffs, wallet_diffs)
                }
                StakeTableV4Events::ConsensusKeysUpdated(ev) => {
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

                    let update = KeyUpdate::Bls(staking_key, state_key);
                    node_update(
                        self.update_keys(
                            metadata_fetcher,
                            "ConsensusKeysUpdated",
                            ev.account,
                            update,
                        )
                        .await,
                    )
                }
                StakeTableV4Events::ConsensusKeysUpdatedV2(ev) => {
                    let (staking_key, state_key) = match ev.authenticate() {
                        Ok(keys) => keys,
                        Err(err) => {
                            tracing::warn!("got invalid ConsensusKeysUpdatedV2 event: {err:#}");
                            return Default::default();
                        }
                    };

                    let update = KeyUpdate::Bls(staking_key, state_key);
                    node_update(
                        self.update_keys(
                            metadata_fetcher,
                            "ConsensusKeysUpdatedV2",
                            ev.account,
                            update,
                        )
                        .await,
                    )
                }
                StakeTableV4Events::CommissionUpdated(ev) => {
                    match self.registered("CommissionUpdated", ev.validator) {
                        Registered::Listed(node) => node_update(Some(NodeSetEntry {
                            commission: Ratio::new(
                                ev.newCommission.into(),
                                COMMISSION_BASIS_POINTS.into(),
                            ),
                            ..node.clone()
                        })),
                        Registered::Unlisted(validator) => {
                            validator.commission = ev.newCommission;
                            Default::default()
                        }
                    }
                }
                StakeTableV4Events::MetadataUriUpdated(ev) => {
                    match self.registered("MetadataUriUpdated", ev.validator) {
                        Registered::Listed(node) => {
                            let node = node.clone();
                            node_update(Some(
                                with_metadata(metadata_fetcher, node, &ev.metadataUri).await,
                            ))
                        }
                        Registered::Unlisted(validator) => {
                            // Its metadata is fetched when it is listed.
                            validator.metadata_uri = ev.metadataUri.clone();
                            Default::default()
                        }
                    }
                }
                StakeTableV4Events::Delegated(ev) => {
                    let node_diffs = match self.registered("Delegated", ev.validator) {
                        Registered::Listed(node) => {
                            vec![FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                                stake: node.stake + ev.amount,
                                ..node.clone()
                            }))]
                        }
                        Registered::Unlisted(validator) => {
                            validator.stake += ev.amount;
                            vec![]
                        }
                    };

                    let delegation = Delegation {
                        delegator: ev.delegator,
                        node: ev.validator,
                        amount: ev.amount,
                    };
                    let wallet_diff = WalletDiff::DelegatedToNode(delegation);

                    (node_diffs, vec![(ev.delegator, wallet_diff)])
                }
                ev
                @ (StakeTableV4Events::Undelegated(_) | StakeTableV4Events::UndelegatedV2(_)) => {
                    let (validator, delegator, amount, available_time) = match ev {
                        StakeTableV4Events::Undelegated(e) => (
                            e.validator,
                            e.delegator,
                            e.amount,
                            timestamp + self.block.exit_escrow_period,
                        ),
                        StakeTableV4Events::UndelegatedV2(e) => {
                            (e.validator, e.delegator, e.amount, e.unlocksAt.to::<u64>())
                        }
                        _ => unreachable!(),
                    };

                    let node_diffs = match self.registered("Undelegated", validator) {
                        Registered::Listed(node) => {
                            vec![FullNodeSetDiff::NodeUpdate(Arc::new(NodeSetEntry {
                                stake: node.stake - amount,
                                ..node.clone()
                            }))]
                        }
                        Registered::Unlisted(unlisted) => {
                            unlisted.stake -= amount;
                            vec![]
                        }
                    };

                    let pending_withdrawal = PendingWithdrawal {
                        delegator,
                        node: validator,
                        amount,
                        available_time,
                    };
                    let wallet_diff = WalletDiff::UndelegatedFromNode(pending_withdrawal);

                    (node_diffs, vec![(delegator, wallet_diff)])
                }
                // V1 withdrawal event from the old StakeTable contract.
                //
                // The StakeTable contract since V2 emits `WithdrawalClaimed` and
                // `ValidatorExitClaimed` events which include the validator address.
                //
                // This event should never be emitted on mainnet because
                // mainnet will have new stake table contract
                StakeTableV4Events::Withdrawal(ev) => {
                    panic!(
                        "Received V1 Withdrawal event account={}, amount={}. \
                        This event is from the old StakeTable contract.
                        The StakeTable contract since V2 emits WithdrawalClaimed and ValidatorExitClaimed instead.",
                        ev.account, ev.amount
                    );
                }
                StakeTableV4Events::WithdrawalClaimed(ev) => {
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
                StakeTableV4Events::ValidatorExitClaimed(ev) => {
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
                StakeTableV4Events::ValidatorRegisteredV4(ev) => {
                    node_update(self.register_v4(metadata_fetcher, ev).await)
                }
                StakeTableV4Events::SlhDsaKeyUpdated(ev) => {
                    node_update(self.update_slh_dsa_key(metadata_fetcher, ev).await)
                }
                StakeTableV4Events::ConsensusKeysUpdatedV4(ev) => {
                    node_update(self.update_consensus_keys_v4(metadata_fetcher, ev).await)
                }
                // These events are not relevant to this service. We still list them out explicitly
                // (rather than matching on _) so that it is clear that we are not missing any
                // important events, and if new event types are added, the compiler will force us to
                // handle them explicitly.
                StakeTableV4Events::X25519KeyUpdated(_)
                | StakeTableV4Events::P2pAddrUpdated(_)
                | StakeTableV4Events::MaxCommissionIncreaseUpdated(_)
                | StakeTableV4Events::MinDelegateAmountUpdated(_)
                | StakeTableV4Events::MinCommissionUpdateIntervalUpdated(_)
                | StakeTableV4Events::OwnershipTransferred(_)
                | StakeTableV4Events::Paused(_)
                | StakeTableV4Events::Unpaused(_)
                | StakeTableV4Events::Initialized(_)
                | StakeTableV4Events::RoleAdminChanged(_)
                | StakeTableV4Events::RoleGranted(_)
                | StakeTableV4Events::RoleRevoked(_)
                | StakeTableV4Events::Upgraded(_) => {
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
        }
    }

    /// Apply a StakeTable V4 registration, which names the validator by its SLH-DSA key.
    ///
    /// Returns the new node, or [`None`] if a proof does not verify: then, as the Espresso node
    /// does, the validator is kept unlisted until a key update makes it eligible.
    async fn register_v4(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        ev: &ValidatorRegisteredV4,
    ) -> Option<NodeSetEntry> {
        // Both proofs are checked before either decides, so that an SLH-DSA verifier failure stops
        // the service whatever the Schnorr proof.
        let schnorr = ev.authenticate_schnorr();
        let slh_dsa = verified(
            "ValidatorRegisteredV4",
            ev.account,
            ev.authenticate_slh_dsa(),
        );
        let keys = match (
            verified("ValidatorRegisteredV4", ev.account, schnorr),
            slh_dsa,
        ) {
            (Some(state_key), Some(slh_dsa)) => {
                let staking_key = slh_dsa_staking_key(slh_dsa);
                let node = node_set_entry(ev.account, ev.commission, staking_key, state_key);
                return Some(with_metadata(metadata_fetcher, node, &ev.metadataUri).await);
            }
            (Some(state_key), None) => PendingKeys::NoStakingKey { state_key },
            (None, _) => PendingKeys::Unauthenticated { bls_key: None },
        };
        self.keep_unlisted(ev.account, ev.commission, &ev.metadataUri, keys);
        None
    }

    /// Apply a new SLH-DSA key: the staking key of a node named by its SLH-DSA key, or of an
    /// unlisted validator that has no staking key yet.
    ///
    /// Returns the updated or newly listed node, or [`None`] if the event changes no node.
    async fn update_slh_dsa_key(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        ev: &SlhDsaKeyUpdated,
    ) -> Option<NodeSetEntry> {
        let key = verified("SlhDsaKeyUpdated", ev.validator, ev.authenticate())?;
        if !self.is_registered("SlhDsaKeyUpdated", ev.validator) {
            return None;
        }
        let update = KeyUpdate::SlhDsa(key);
        self.update_keys(metadata_fetcher, "SlhDsaKeyUpdated", ev.validator, update)
            .await
    }

    /// Apply a V4 key rotation: the Schnorr key, and the staking key of a node named by its SLH-DSA
    /// key.
    ///
    /// Returns the updated or newly listed node, or [`None`] if the event changes no node.
    async fn update_consensus_keys_v4(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        ev: &ConsensusKeysUpdatedV4,
    ) -> Option<NodeSetEntry> {
        let (state_key, key) = verified("ConsensusKeysUpdatedV4", ev.account, ev.authenticate())?;
        if !self.is_registered("ConsensusKeysUpdatedV4", ev.account) {
            return None;
        }
        let update = KeyUpdate::V4(state_key, key);
        self.update_keys(
            metadata_fetcher,
            "ConsensusKeysUpdatedV4",
            ev.account,
            update,
        )
        .await
    }

    /// Whether a V4 key update names a validator registered on L1, listed or not.
    ///
    /// The contract emits a key update only for a registered validator, so a missing one means
    /// the state is out of sync with the contract. The update is ignored, with a warning.
    fn is_registered(&self, event: &str, account: Address) -> bool {
        let registered =
            self.node_set.contains_key(&account) || self.unlisted.contains_key(&account);
        if !registered {
            tracing::warn!(%account, "got {event} event for a validator not registered");
        }
        registered
    }

    /// The validator an event names, listed or not.
    ///
    /// # Panics
    ///
    /// If no validator `account` is registered: the contract emits the event only for a registered
    /// validator, so the state is out of sync with the contract.
    fn registered(&mut self, event: &str, account: Address) -> Registered<'_> {
        if let Some(node) = self.node_set.get(&account) {
            return Registered::Listed(node);
        }
        match self.unlisted.get_mut(&account) {
            Some(validator) => Registered::Unlisted(validator),
            None => panic!("got {event} event for non existent validator: {account}"),
        }
    }

    /// Keep a registration that the node set does not list yet, with no stake.
    fn keep_unlisted(
        &mut self,
        address: Address,
        commission: u16,
        metadata_uri: &str,
        keys: PendingKeys,
    ) {
        let validator = UnlistedValidator {
            address,
            commission,
            stake: ESPTokenAmount::ZERO,
            metadata_uri: metadata_uri.into(),
            keys,
        };
        self.unlisted.insert(address, validator);
    }

    /// Apply a key update with verified proofs to the validator `account`, listed or not.
    ///
    /// Returns the updated node, or the node of an unlisted validator the update makes eligible,
    /// with its metadata, or [`None`] if the update changes no node.
    ///
    /// # Panics
    ///
    /// If no validator `account` is registered, as [`registered`](Self::registered).
    async fn update_keys(
        &mut self,
        metadata_fetcher: &impl MetadataFetcher,
        event: &str,
        account: Address,
        update: KeyUpdate,
    ) -> Option<NodeSetEntry> {
        let node = match self.registered(event, account) {
            Registered::Listed(node) => return update.apply(node),
            Registered::Unlisted(validator) => update.list(validator)?,
        };
        let validator = self.unlisted.remove(&account)?;
        tracing::info!(%account, "listing validator after {event} event");
        Some(with_metadata(metadata_fetcher, node, &validator.metadata_uri).await)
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
    /// The unlisted validators after applying the input: the whole set, not a change.
    pub unlisted: UnlistedValidators,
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

/// A validator registered on L1 that the node set does not list yet.
///
/// The Espresso node keeps a registration whose proof does not verify, or that names no staking
/// key, and applies later events to it. So does this service: delegations, commission and metadata
/// URI updates and exits apply to it, and it is listed once a key update makes it eligible.
#[derive(Clone, Debug, PartialEq)]
pub struct UnlistedValidator {
    /// The validator's Ethereum address.
    pub address: Address,

    /// The commission, in basis points.
    pub commission: u16,

    /// The total stake delegated to the validator.
    pub stake: ESPTokenAmount,

    /// The metadata URI of the validator, empty if it has none.
    pub metadata_uri: String,

    /// What the validator lacks to be listed, and the keys a later key update keeps.
    pub keys: PendingKeys,
}

/// What an [`UnlistedValidator`] lacks to be listed.
#[derive(Clone, Debug, PartialEq)]
pub enum PendingKeys {
    /// The proof of its registration did not verify, or a key did not parse. A key update that
    /// sets a Schnorr key lists it. The BLS key it registered, if it parses, stays its staking key
    /// after a V4 key update, as on the Espresso node.
    Unauthenticated { bls_key: Option<BLSPubKey> },

    /// Its registration verified, but it has no staking key: the SLH-DSA proof of its V4
    /// registration did not verify. A key update that sets a staking key lists it.
    NoStakingKey { state_key: StateVerKey },
}

/// The validators registered on L1 that the node set does not list yet.
///
/// A persistent data structure, like [`NodeSet`].
#[derive(Clone, Debug, Default, PartialEq, Deref, DerefMut)]
pub struct UnlistedValidators(im::OrdMap<Address, UnlistedValidator>);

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
#[derive(Clone, PartialEq, Eq)]
pub enum L1Event {
    /// An event emitted by the reward claim contract.
    Reward(Arc<RewardClaimEvents>),

    /// An event emitted by the stake table contract, of any contract version V1 to V4.
    StakeTable(Arc<StakeTableV4Events>),
}

impl fmt::Debug for L1Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reward(e) => write!(f, "Reward({e:?})"),
            // The V4-only events carry a 17,088-byte SLH-DSA signature: name the event and the
            // validator only.
            Self::StakeTable(e) => match e.as_ref() {
                StakeTableV4Events::ValidatorRegisteredV4(e) => {
                    write!(f, "StakeTable(ValidatorRegisteredV4({}))", e.account)
                }
                StakeTableV4Events::SlhDsaKeyUpdated(e) => {
                    write!(f, "StakeTable(SlhDsaKeyUpdated({}))", e.validator)
                }
                StakeTableV4Events::ConsensusKeysUpdatedV4(e) => {
                    write!(f, "StakeTable(ConsensusKeysUpdatedV4({}))", e.account)
                }
                e => write!(f, "StakeTable({e:?})"),
            },
        }
    }
}

impl From<RewardClaimEvents> for L1Event {
    fn from(event: RewardClaimEvents) -> Self {
        Self::Reward(Arc::new(event))
    }
}

impl From<StakeTableV4Events> for L1Event {
    fn from(event: StakeTableV4Events) -> Self {
        Self::StakeTable(Arc::new(event))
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

/// A validator registered on L1, listed in the node set or not.
enum Registered<'a> {
    Listed(&'a NodeSetEntry),
    Unlisted(&'a mut UnlistedValidator),
}

/// The keys a key update with verified proofs sets.
#[derive(Clone, Debug)]
enum KeyUpdate {
    /// `ConsensusKeysUpdated` or `ConsensusKeysUpdatedV2`: a BLS key and a Schnorr key, which
    /// authenticate the validator.
    Bls(BLSPubKey, StateVerKey),

    /// `SlhDsaKeyUpdated`: an SLH-DSA key alone, which does not authenticate the validator.
    SlhDsa(SlhDsaKeyBytes),

    /// `ConsensusKeysUpdatedV4`: a Schnorr key and an SLH-DSA key, which authenticate the
    /// validator.
    V4(StateVerKey, SlhDsaKeyBytes),
}

impl KeyUpdate {
    /// `node` with the new keys, or [`None`] if they change neither its staking key nor its
    /// Schnorr key.
    ///
    /// A validator with a BLS key keeps it as its staking key under the V4 updates.
    fn apply(self, node: &NodeSetEntry) -> Option<NodeSetEntry> {
        let (staking_key, state_key) = match self {
            Self::Bls(bls, schnorr) => (bls.into(), schnorr.into()),
            Self::SlhDsa(_) if !has_slh_dsa_staking_key(node) => return None,
            Self::SlhDsa(key) => (slh_dsa_staking_key(key).into(), node.state_key.clone()),
            Self::V4(schnorr, key) if has_slh_dsa_staking_key(node) => {
                (slh_dsa_staking_key(key).into(), schnorr.into())
            }
            Self::V4(schnorr, _) => (node.staking_key.clone(), schnorr.into()),
        };
        Some(NodeSetEntry {
            staking_key,
            state_key,
            ..node.clone()
        })
    }

    /// The node `validator` becomes with the new keys, without metadata, or [`None`] if it stays
    /// unlisted.
    ///
    /// As on the Espresso node, a BLS key it registered stays its staking key under a V4 update,
    /// and an SLH-DSA key alone does not authenticate it.
    fn list(self, validator: &UnlistedValidator) -> Option<NodeSetEntry> {
        let (staking_key, state_key) = match (self, &validator.keys) {
            (Self::Bls(bls, schnorr), _) => (bls.into(), schnorr),
            (Self::V4(schnorr, _), PendingKeys::Unauthenticated { bls_key: Some(bls) }) => {
                ((*bls).into(), schnorr)
            }
            (Self::V4(schnorr, key), _) => (slh_dsa_staking_key(key), schnorr),
            (Self::SlhDsa(key), PendingKeys::NoStakingKey { state_key }) => {
                (slh_dsa_staking_key(key), state_key.clone())
            }
            (Self::SlhDsa(_), PendingKeys::Unauthenticated { .. }) => return None,
        };
        let node = node_set_entry(
            validator.address,
            validator.commission,
            staking_key,
            state_key,
        );
        Some(NodeSetEntry {
            stake: validator.stake,
            ..node
        })
    }
}

/// `node` with the metadata at `uri`, authenticated against its staking key.
async fn with_metadata(
    metadata_fetcher: &impl MetadataFetcher,
    mut node: NodeSetEntry,
    uri: &str,
) -> NodeSetEntry {
    node.metadata = metadata_fetcher
        .fetch_infallible_authenticated(uri, &node.staking_key)
        .await;
    node
}

/// The diffs of an event that changes at most one node and no wallet.
fn node_update(node: Option<NodeSetEntry>) -> (Vec<FullNodeSetDiff>, Vec<(Address, WalletDiff)>) {
    let diffs = node
        .map(|node| FullNodeSetDiff::NodeUpdate(Arc::new(node)))
        .into_iter()
        .collect();
    (diffs, vec![])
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
    use hotshot_contract_adapter::sol_types::StakeTableV4::{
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

    use hotshot_contract_adapter::sol_types::{
        EdOnBN254PointSol, G2PointSol,
        StakeTableV4::{
            CommissionUpdated, ConsensusKeysUpdated, ConsensusKeysUpdatedV2, UndelegatedV2,
            ValidatorExitV2,
        },
    };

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

    /// Check consistency between the [`Snapshot`] of this service and the [`StakeTableState`] used
    /// by consensus.
    fn check_stake_table_consistency(snapshot: &Snapshot, stake_table: &StakeTableState) {
        tracing::debug!("checking state consistency");
        let nodes = &snapshot.node_set;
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

        // The unlisted validators are the other validators the node keeps.
        let others = stake_table
            .validators()
            .values()
            .filter(|v| AuthenticatedValidator::try_from(*v).is_err())
            .collect::<Vec<_>>();
        assert_eq!(others.len(), snapshot.unlisted.len());
        for validator in others {
            let unlisted = &snapshot.unlisted[&validator.account];
            assert_eq!(unlisted.address, validator.account);
            assert_eq!(unlisted.commission, validator.commission);
            assert_eq!(unlisted.stake, validator.stake);
            let keys = if validator.authenticated {
                PendingKeys::NoStakingKey {
                    state_key: validator.state_ver_key.clone().unwrap(),
                }
            } else {
                PendingKeys::Unauthenticated {
                    bls_key: validator.stake_table_key,
                }
            };
            assert_eq!(unlisted.keys, keys);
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
            .with_event(StakeTableV4Events::ValidatorRegisteredV3(event.clone()));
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
        let x25519 = BlockInput::empty(2).with_event(StakeTableV4Events::X25519KeyUpdated(
            X25519KeyUpdated {
                validator: event.account,
                x25519Key: FixedBytes::<32>::with_last_byte(2),
            },
        ));
        let p2p =
            BlockInput::empty(3).with_event(StakeTableV4Events::P2pAddrUpdated(P2pAddrUpdated {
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
            .with_event(StakeTableV4Events::ValidatorRegisteredV2(event.clone()));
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
        let input = BlockInput::empty(1).with_event(StakeTableV4Events::ValidatorRegistered(event));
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

            check_stake_table_consistency(&block.state, &state);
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
                    assert_eq!(next.state.unlisted, curr.state.unlisted);
                    assert!(node_set_update.is_empty());
                    assert!(wallets_update.is_empty());
                }
                check_stake_table_consistency(&next.state, &stake_table);
            }

            curr = next;
        }

        curr
    }

    /// The event the Espresso node applies to its stake table for `event`, if any.
    fn node_stake_table_event(event: &L1Event) -> Option<StakeTableEvent> {
        match event {
            L1Event::StakeTable(ev) => StakeTableEvent::try_from(ev.as_ref().clone()).ok(),
            L1Event::Reward(_) => None,
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_validator_registered_v2_valid() {
        let mut event = validator_registered_event(rand::thread_rng());
        event.metadataUri = "".into();
        let block = test_events(
            &NoMetadata,
            [StakeTableV4Events::ValidatorRegisteredV2(event.clone())],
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
            [StakeTableV4Events::ValidatorRegisteredV2(event)],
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
            [StakeTableV4Events::ValidatorRegisteredV2(event)],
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
                StakeTableV4Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV4Events::ValidatorExit(ValidatorExit {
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
            [StakeTableV4Events::ValidatorExit(ValidatorExit {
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
            [StakeTableV4Events::ValidatorRegisteredV2(node.clone())],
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
            [StakeTableV4Events::ValidatorRegisteredV2(node.clone())],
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
            [StakeTableV4Events::ValidatorRegisteredV2(node.clone())],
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
                StakeTableV4Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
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
                StakeTableV4Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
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
                StakeTableV4Events::ValidatorRegisteredV2(node.clone()),
                StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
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
            [StakeTableV4Events::ExitEscrowPeriodUpdated(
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
            .with_event(StakeTableV4Events::ValidatorRegisteredV2(node.clone()))
            .with_event(StakeTableV4Events::ExitEscrowPeriodUpdated(
                ExitEscrowPeriodUpdated {
                    newExitEscrowPeriod: genesis.block().exit_escrow_period + 100,
                },
            ))
            .with_event(StakeTableV4Events::ValidatorExit(ValidatorExit {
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
            StakeTableV4Events::ValidatorRegisteredV2(validator_reg.clone()),
            StakeTableV4Events::Delegated(Delegated {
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
                &BlockInput::empty(2).with_event(StakeTableV4Events::Undelegated(Undelegated {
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
                &BlockInput::empty(3).with_event(StakeTableV4Events::ValidatorExit(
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
                &BlockInput::empty(4).with_event(StakeTableV4Events::WithdrawalClaimed(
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
                &BlockInput::empty(5).with_event(StakeTableV4Events::ValidatorExitClaimed(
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
                    .with_event(StakeTableV4Events::ValidatorRegisteredV2(node.clone())),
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
                [&StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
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
            [StakeTableV4Events::ValidatorRegisteredV4(event.clone())],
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
            [StakeTableV4Events::ValidatorRegisteredV4(event)],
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
            [StakeTableV4Events::ValidatorRegisteredV4(event)],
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
            [StakeTableV4Events::ValidatorRegisteredV4(event.clone())],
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
                [StakeTableV4Events::ValidatorRegisteredV4(event.clone())],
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
        let registered = L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(event));
        let delegated = L1Event::from(StakeTableV4Events::Delegated(Delegated {
            delegator,
            validator,
            amount: U256::from(1000),
        }));
        let undelegated = L1Event::from(StakeTableV4Events::Undelegated(Undelegated {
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
        let registered = L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(event));
        let update = L1Event::from(StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_key_update(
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
                StakeTableV4Events::ValidatorRegisteredV4(event),
                StakeTableV4Events::SlhDsaKeyUpdated(update),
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
                L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(node.clone())),
                L1Event::from(StakeTableV4Events::SlhDsaKeyUpdated(update)),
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
        let registered = L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(event));
        let delegated = L1Event::from(StakeTableV4Events::Delegated(Delegated {
            delegator: Address::random(),
            validator: account,
            amount: U256::from(1000),
        }));
        let new_key = SlhDsaPrivKey::generate().unwrap();
        let update = L1Event::from(StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_key_update(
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
        let registered = L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(event));
        let update = L1Event::from(StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(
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
                StakeTableV4Events::ValidatorRegisteredV4(event),
                StakeTableV4Events::ConsensusKeysUpdatedV4(update),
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
                StakeTableV4Events::ValidatorRegisteredV4(event),
                StakeTableV4Events::ConsensusKeysUpdatedV4(update),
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
                L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(node.clone())),
                L1Event::from(StakeTableV4Events::ConsensusKeysUpdatedV4(update)),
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
        let registered = L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(event));
        let delegated = L1Event::from(StakeTableV4Events::Delegated(Delegated {
            delegator: Address::random(),
            validator: account,
            amount: U256::from(1000),
        }));
        let new_keys = validator.randomize_keys();
        let new_key = SlhDsaPrivKey::generate().unwrap();
        let update = L1Event::from(StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(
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

    /// A Schnorr key that is a point off its curve, so it does not parse.
    fn off_curve_schnorr_key() -> EdOnBN254PointSol {
        EdOnBN254PointSol {
            x: U256::from(5),
            y: U256::from(6),
        }
    }

    /// A BLS key that is a point off its curve, so it does not parse.
    fn off_curve_bls_key() -> G2PointSol {
        G2PointSol {
            x0: U256::from(1),
            x1: U256::from(2),
            y0: U256::from(3),
            y1: U256::from(4),
        }
    }

    /// A V2 registration of a random validator whose BLS signature does not verify: the node keeps
    /// the validator, unauthenticated.
    fn invalid_v2_registration(metadata_uri: &str) -> ValidatorRegisteredV2 {
        let mut event = validator_registered_event(rand::thread_rng());
        event.blsSig = validator_registered_event(rand::thread_rng()).blsSig;
        event.metadataUri = metadata_uri.into();
        event
    }

    /// An unauthenticated validator, as registered, with no stake.
    fn unauthenticated(
        address: Address,
        commission: u16,
        metadata_uri: &str,
        bls_key: Option<BLSPubKey>,
    ) -> UnlistedValidator {
        UnlistedValidator {
            address,
            commission,
            stake: ESPTokenAmount::ZERO,
            metadata_uri: metadata_uri.into(),
            keys: PendingKeys::Unauthenticated { bls_key },
        }
    }

    /// The unlisted validator a V2 registration whose signature does not verify gives.
    fn unlisted_v2(event: &ValidatorRegisteredV2) -> UnlistedValidator {
        unauthenticated(
            event.account,
            event.commission,
            &event.metadataUri,
            Some(BLSPubKey::try_from(event.blsVK).unwrap()),
        )
    }

    /// The set of `validators`.
    fn unlisted_set(validators: impl IntoIterator<Item = UnlistedValidator>) -> UnlistedValidators {
        let mut set = UnlistedValidators::default();
        for validator in validators {
            set.insert(validator.address, validator);
        }
        set
    }

    /// The commission ratio of `commission` basis points.
    fn commission_ratio(commission: u16) -> Ratio {
        Ratio::new(commission.into(), COMMISSION_BASIS_POINTS.into())
    }

    /// [`test_events`] on each prefix of `events`: the block after each event.
    async fn test_event_prefixes(
        metadata_fetcher: &impl MetadataFetcher,
        events: &[L1Event],
    ) -> Vec<BlockData> {
        let mut blocks = vec![];
        for n in 1..=events.len() {
            blocks.push(test_events(metadata_fetcher, events[..n].iter().cloned()).await);
        }
        blocks
    }

    /// A [`MetadataFetcher`] that finds no metadata and keeps each URI it is asked to fetch.
    #[derive(Debug, Default)]
    struct RecordingMetadata(std::sync::Mutex<Vec<Url>>);

    impl MetadataFetcher for RecordingMetadata {
        async fn fetch_content(&self, uri: &Url) -> Result<NodeMetadataContent> {
            self.0.lock().unwrap().push(uri.clone());
            Err(Error::internal().context("RecordingMetadata"))
        }
    }

    /// A [`MemoryStorage`] that also keeps each update it is given.
    #[derive(Clone, Debug, Default)]
    struct RecordingStorage {
        storage: MemoryStorage,
        updates: Arc<std::sync::Mutex<Vec<Update>>>,
    }

    impl L1Persistence for RecordingStorage {
        async fn finalized_snapshot(&self) -> Result<Option<Snapshot>> {
            self.storage.finalized_snapshot().await
        }

        async fn apply_updates(&mut self, updates: Vec<Update>) -> Result<()> {
            self.updates.lock().unwrap().extend(updates.iter().cloned());
            self.storage.apply_updates(updates).await
        }

        async fn save_genesis(&mut self, snapshot: Snapshot) -> Result<()> {
            self.storage.save_genesis(snapshot).await
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_registration_v1_unparsable_key() {
        let bad_schnorr = ValidatorRegistered {
            schnorrVk: off_curve_schnorr_key(),
            ..ValidatorRegistered::from(&TestValidator::random())
        };
        let bad_bls = ValidatorRegistered {
            blsVk: off_curve_bls_key(),
            ..ValidatorRegistered::from(&TestValidator::random())
        };
        let events = [bad_schnorr, bad_bls]
            .map(|event| L1Event::from(StakeTableV4Events::ValidatorRegistered(event)));
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // Both are kept unauthenticated, with the BLS key if it parses, and no metadata URI.
        let expected = unlisted_set([
            unauthenticated(
                bad_schnorr.account,
                bad_schnorr.commission,
                "",
                Some(BLSPubKey::try_from(bad_schnorr.blsVk).unwrap()),
            ),
            unauthenticated(bad_bls.account, bad_bls.commission, "", None),
        ]);
        assert_eq!(blocks[1].state.unlisted, expected);
        for block in &blocks {
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
            assert!(block.wallets_update.as_ref().unwrap().is_empty());
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_registration_v2_invalid_signature() {
        let bad_bls = invalid_v2_registration("https://testmetadata.com");
        let mut bad_schnorr = validator_registered_event(rand::thread_rng());
        bad_schnorr.schnorrSig = validator_registered_event(rand::thread_rng()).schnorrSig;
        bad_schnorr.metadataUri = "".into();
        let expected = unlisted_set([unlisted_v2(&bad_bls), unlisted_v2(&bad_schnorr)]);

        let events = [bad_bls, bad_schnorr]
            .map(|event| L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(event)));
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // Both are kept unauthenticated, with the registered BLS key and metadata URI.
        assert_eq!(blocks[1].state.unlisted, expected);
        for block in &blocks {
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
            assert!(block.wallets_update.as_ref().unwrap().is_empty());
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_registration_v3_invalid_signature() {
        let mut bad_bls = validator_registered_v3_event(rand::thread_rng());
        bad_bls.blsSig = validator_registered_v3_event(rand::thread_rng()).blsSig;
        bad_bls.metadataUri = "https://testmetadata.com".into();
        let mut bad_schnorr = validator_registered_v3_event(rand::thread_rng());
        bad_schnorr.schnorrSig = validator_registered_v3_event(rand::thread_rng()).schnorrSig;
        bad_schnorr.metadataUri = "".into();
        let expected = unlisted_set([&bad_bls, &bad_schnorr].map(|event| {
            unauthenticated(
                event.account,
                event.commission,
                &event.metadataUri,
                Some(BLSPubKey::try_from(event.blsVK).unwrap()),
            )
        }));

        let events = [bad_bls, bad_schnorr]
            .map(|event| L1Event::from(StakeTableV4Events::ValidatorRegisteredV3(event)));
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // Both are kept unauthenticated, with the registered BLS key and metadata URI.
        assert_eq!(blocks[1].state.unlisted, expected);
        for block in &blocks {
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
            assert!(block.wallets_update.as_ref().unwrap().is_empty());
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_registration_v4_invalid_schnorr() {
        let (_, _, mut event) = validator_registered_v4_event();
        event.schnorrSig = TestValidator::random().schnorr_sig;
        event.metadataUri = "https://testmetadata.com".into();

        let block = test_events(
            &NoMetadata,
            [StakeTableV4Events::ValidatorRegisteredV4(event.clone())],
        )
        .await;

        // Kept unauthenticated. A V4 registration carries no BLS key.
        assert_eq!(
            block.state.unlisted,
            unlisted_set([unauthenticated(
                event.account,
                event.commission,
                &event.metadataUri,
                None
            )])
        );
        assert!(block.state.node_set.is_empty());
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_registration_v4_invalid_slh_dsa() {
        let (validator, _, mut event) = validator_registered_v4_event();
        event.slhDsaSig = slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), event.account);
        event.metadataUri = "https://testmetadata.com".into();

        let block = test_events(
            &NoMetadata,
            [StakeTableV4Events::ValidatorRegisteredV4(event.clone())],
        )
        .await;

        // Its Schnorr proof verifies: it lacks only a staking key, and keeps its Schnorr key.
        let expected = UnlistedValidator {
            address: event.account,
            commission: event.commission,
            stake: ESPTokenAmount::ZERO,
            metadata_uri: event.metadataUri.clone(),
            keys: PendingKeys::NoStakingKey {
                state_key: StateVerKey::try_from(validator.schnorr_vk).unwrap(),
            },
        };
        assert_eq!(block.state.unlisted, unlisted_set([expected]));
        assert!(block.state.node_set.is_empty());
        assert!(block.node_set_update.unwrap().is_empty());
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_delegate_undelegate_commission_metadata() {
        let registration = invalid_v2_registration("");
        let validator = registration.account;
        let delegator1 = Address::random();
        let delegator2 = Address::random();
        let uri = "https://testmetadata.com";
        let events = [
            StakeTableV4Events::ValidatorRegisteredV2(registration.clone()),
            StakeTableV4Events::Delegated(Delegated {
                delegator: delegator1,
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::Delegated(Delegated {
                delegator: delegator2,
                validator,
                amount: U256::from(500),
            }),
            StakeTableV4Events::Undelegated(Undelegated {
                delegator: delegator1,
                validator,
                amount: U256::from(400),
            }),
            StakeTableV4Events::UndelegatedV2(UndelegatedV2 {
                delegator: delegator2,
                validator,
                undelegationId: 1,
                amount: U256::from(200),
                unlocksAt: U256::from(99_999),
            }),
            StakeTableV4Events::CommissionUpdated(CommissionUpdated {
                validator,
                timestamp: U256::ZERO,
                oldCommission: registration.commission,
                newCommission: 1234,
            }),
            StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
                validator,
                metadataUri: uri.into(),
            }),
        ]
        .map(L1Event::from);
        let fetcher = RecordingMetadata::default();
        let blocks = test_event_prefixes(&fetcher, &events).await;

        // The validator after each event.
        let unlisted = |stake: u64, commission: u16, metadata_uri: &str| {
            unlisted_set([UnlistedValidator {
                stake: U256::from(stake),
                commission,
                metadata_uri: metadata_uri.into(),
                ..unlisted_v2(&registration)
            }])
        };
        let old = registration.commission;
        let expected = [
            unlisted(0, old, ""),
            unlisted(1000, old, ""),
            unlisted(1500, old, ""),
            unlisted(1100, old, ""),
            unlisted(900, old, ""),
            unlisted(900, 1234, ""),
            unlisted(900, 1234, uri),
        ];
        for (block, expected) in blocks.iter().zip(expected) {
            assert_eq!(block.state.unlisted, expected);
            // The node set does not list it.
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
        }

        // The wallets change as for a listed validator.
        let delegation1 = Delegation {
            delegator: delegator1,
            node: validator,
            amount: U256::from(1000),
        };
        let delegation2 = Delegation {
            delegator: delegator2,
            node: validator,
            amount: U256::from(500),
        };
        let undelegation1 = PendingWithdrawal {
            delegator: delegator1,
            node: validator,
            amount: U256::from(400),
            available_time: blocks[3].block().timestamp() + blocks[3].block().exit_escrow_period,
        };
        let undelegation2 = PendingWithdrawal {
            delegator: delegator2,
            node: validator,
            amount: U256::from(200),
            available_time: 99_999,
        };
        let wallet_diffs = [
            BTreeMap::new(),
            BTreeMap::from([(delegator1, vec![WalletDiff::DelegatedToNode(delegation1)])]),
            BTreeMap::from([(delegator2, vec![WalletDiff::DelegatedToNode(delegation2)])]),
            BTreeMap::from([(
                delegator1,
                vec![WalletDiff::UndelegatedFromNode(undelegation1)],
            )]),
            BTreeMap::from([(
                delegator2,
                vec![WalletDiff::UndelegatedFromNode(undelegation2)],
            )]),
            BTreeMap::new(),
            BTreeMap::new(),
        ];
        for (block, wallet_diffs) in blocks.iter().zip(wallet_diffs) {
            assert_eq!(block.wallets_update.as_ref().unwrap(), &wallet_diffs);
        }
        let wallets = &blocks[6].state.wallets;
        let wallet1 = wallets.get(&delegator1).unwrap();
        assert_eq!(
            wallet1.nodes.get(&validator).unwrap().amount,
            U256::from(600)
        );
        assert_eq!(
            wallet1.pending_undelegations.get(&validator),
            Some(&undelegation1)
        );
        let wallet2 = wallets.get(&delegator2).unwrap();
        assert_eq!(
            wallet2.nodes.get(&validator).unwrap().amount,
            U256::from(300)
        );
        assert_eq!(
            wallet2.pending_undelegations.get(&validator),
            Some(&undelegation2)
        );

        // The metadata URI of an unlisted validator is not fetched.
        assert_eq!(*fetcher.0.lock().unwrap(), Vec::<Url>::new());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_exit_and_claim() {
        let registration = invalid_v2_registration("");
        let validator = registration.account;
        let delegator = Address::random();
        let events = [
            StakeTableV4Events::ValidatorRegisteredV2(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator,
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::ValidatorExit(ValidatorExit { validator }),
            StakeTableV4Events::ValidatorExitClaimed(ValidatorExitClaimed {
                delegator,
                validator,
                amount: U256::from(1000),
            }),
        ]
        .map(L1Event::from);
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // The exit removes the validator. It was never listed: the node set does not change.
        let exit = &blocks[2];
        assert_eq!(blocks[1].state.unlisted.len(), 1);
        assert!(exit.state.unlisted.is_empty());
        assert!(exit.state.node_set.is_empty());
        assert!(exit.node_set_update.as_ref().unwrap().is_empty());

        // The delegator's stake waits for the exit escrow period, as for a listed validator.
        let pending = PendingWithdrawal {
            delegator,
            node: validator,
            amount: U256::from(1000),
            available_time: exit.block().timestamp() + exit.block().exit_escrow_period,
        };
        assert_eq!(
            exit.wallets_update.as_ref().unwrap(),
            &BTreeMap::from([(delegator, vec![WalletDiff::NodeExited(pending)])])
        );
        let wallet = exit.state.wallets.get(&delegator).unwrap();
        assert!(wallet.nodes.is_empty());
        assert_eq!(wallet.pending_exits.get(&validator), Some(&pending));

        // The delegator claims it.
        let claim = &blocks[3];
        let withdrawal = Withdrawal {
            delegator,
            node: validator,
            amount: U256::from(1000),
        };
        assert_eq!(
            claim.wallets_update.as_ref().unwrap(),
            &BTreeMap::from([(delegator, vec![WalletDiff::NodeExitWithdrawal(withdrawal)])])
        );
        let wallet = claim.state.wallets.get(&delegator).unwrap();
        assert!(wallet.pending_exits.is_empty());
        assert!(claim.node_set_update.as_ref().unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_exit_v2() {
        let (_, _, mut registration) = validator_registered_v4_event();
        registration.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), registration.account);
        let validator = registration.account;
        let delegator = Address::random();
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator,
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::ValidatorExitV2(ValidatorExitV2 {
                validator,
                unlocksAt: U256::from(5000),
            }),
        ]
        .map(L1Event::from);
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        let exit = &blocks[2];
        assert_eq!(blocks[1].state.unlisted.len(), 1);
        assert!(exit.state.unlisted.is_empty());
        assert!(exit.node_set_update.as_ref().unwrap().is_empty());
        let pending = PendingWithdrawal {
            delegator,
            node: validator,
            amount: U256::from(1000),
            available_time: 5000,
        };
        assert_eq!(
            exit.wallets_update.as_ref().unwrap(),
            &BTreeMap::from([(delegator, vec![WalletDiff::NodeExited(pending)])])
        );
        let wallet = exit.state.wallets.get(&delegator).unwrap();
        assert!(wallet.nodes.is_empty());
        assert_eq!(wallet.pending_exits.get(&validator), Some(&pending));
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_listed_by_consensus_keys_updated_v2() {
        let registration = invalid_v2_registration("");
        let validator = registration.account;
        let uri = "https://testmetadata.com";
        let new_keys = TestValidator::random_update_keys(validator, registration.commission);
        let staking_key = BLSPubKey::try_from(new_keys.bls_vk).unwrap();
        let events = [
            StakeTableV4Events::ValidatorRegisteredV2(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator: Address::random(),
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::CommissionUpdated(CommissionUpdated {
                validator,
                timestamp: U256::ZERO,
                oldCommission: 0,
                newCommission: 1234,
            }),
            StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
                validator,
                metadataUri: uri.into(),
            }),
            StakeTableV4Events::ConsensusKeysUpdatedV2(ConsensusKeysUpdatedV2::from(&new_keys)),
        ];

        // The metadata names the new staking key: its content is kept.
        let block = test_events(&ConstMetadata::with_key(staking_key.into()), events).await;

        // Listed with the new keys, and the stake, commission and metadata URI it had unlisted.
        let expected = NodeSetEntry {
            address: validator,
            staking_key: PubKey::from(staking_key).into(),
            state_key: schnorr_state_key(&new_keys),
            stake: U256::from(1000),
            commission: commission_ratio(1234),
            metadata: Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key: staking_key.into(),
                    ..Default::default()
                }),
            }),
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_listed_by_consensus_keys_updated_v1() {
        let registration = ValidatorRegistered {
            schnorrVk: off_curve_schnorr_key(),
            ..ValidatorRegistered::from(&TestValidator::random())
        };
        let validator = registration.account;
        let uri = "https://testmetadata.com";
        let new_keys = TestValidator::random_update_keys(validator, registration.commission);
        let events = [
            StakeTableV4Events::ValidatorRegistered(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator: Address::random(),
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::CommissionUpdated(CommissionUpdated {
                validator,
                timestamp: U256::ZERO,
                oldCommission: registration.commission,
                newCommission: 1234,
            }),
            StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
                validator,
                metadataUri: uri.into(),
            }),
            StakeTableV4Events::ConsensusKeysUpdated(ConsensusKeysUpdated::from(&new_keys)),
        ];

        // The metadata names the registered BLS key, not the new staking key: its content is
        // dropped, its URI kept.
        let registered_key = BLSPubKey::try_from(registration.blsVk).unwrap();
        let block = test_events(&ConstMetadata::with_key(registered_key.into()), events).await;

        let expected = NodeSetEntry {
            address: validator,
            staking_key: PubKey::from(BLSPubKey::try_from(new_keys.bls_vk).unwrap()).into(),
            state_key: schnorr_state_key(&new_keys),
            stake: U256::from(1000),
            commission: commission_ratio(1234),
            metadata: Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: None,
            }),
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_no_staking_key_listed_by_consensus_keys_updated_v2() {
        let (_, _, mut registration) = validator_registered_v4_event();
        registration.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), registration.account);
        let validator = registration.account;
        let commission = registration.commission;
        let new_keys = TestValidator::random_update_keys(validator, commission);
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::ConsensusKeysUpdatedV2(ConsensusKeysUpdatedV2::from(&new_keys)),
        ];
        let block = test_events(&NoMetadata, events).await;

        // The new BLS key is its staking key. It has no metadata URI.
        let expected = NodeSetEntry {
            address: validator,
            staking_key: PubKey::from(BLSPubKey::try_from(new_keys.bls_vk).unwrap()).into(),
            state_key: schnorr_state_key(&new_keys),
            stake: ESPTokenAmount::ZERO,
            commission: commission_ratio(commission),
            metadata: None,
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_v4_registration_listed_by_consensus_keys_updated_v4() {
        let (keys, _, mut registration) = validator_registered_v4_event();
        registration.schnorrSig = TestValidator::random().schnorr_sig;
        let validator = registration.account;
        let commission = registration.commission;
        let new_keys = keys.randomize_keys();
        let new_slh_dsa_key = SlhDsaPrivKey::generate().unwrap();
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator: Address::random(),
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(&new_keys, &new_slh_dsa_key)),
        ];
        let block = test_events(&NoMetadata, events).await;

        // It has no BLS key: the new SLH-DSA key is its staking key. Its metadata URI is empty.
        let expected = NodeSetEntry {
            address: validator,
            staking_key: slh_dsa_staking_key(&new_slh_dsa_key),
            state_key: schnorr_state_key(&new_keys),
            stake: U256::from(1000),
            commission: commission_ratio(commission),
            metadata: None,
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_v2_registration_listed_by_consensus_keys_updated_v4() {
        let uri = "https://testmetadata.com";
        let registration = invalid_v2_registration(uri);
        let validator = registration.account;
        let commission = registration.commission;
        let bls_key = BLSPubKey::try_from(registration.blsVK).unwrap();
        let new_keys = TestValidator::random_update_keys(validator, commission);
        let events = [
            StakeTableV4Events::ValidatorRegisteredV2(registration),
            StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(
                &new_keys,
                &SlhDsaPrivKey::generate().unwrap(),
            )),
        ];

        // The metadata names the registered BLS key, which stays its staking key: its content is
        // kept.
        let block = test_events(&ConstMetadata::with_key(bls_key.into()), events).await;

        let expected = NodeSetEntry {
            address: validator,
            staking_key: PubKey::from(bls_key).into(),
            state_key: schnorr_state_key(&new_keys),
            stake: ESPTokenAmount::ZERO,
            commission: commission_ratio(commission),
            metadata: Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key: bls_key.into(),
                    ..Default::default()
                }),
            }),
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_no_staking_key_listed_by_consensus_keys_updated_v4() {
        let (keys, _, mut registration) = validator_registered_v4_event();
        registration.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), registration.account);
        let validator = registration.account;
        let commission = registration.commission;
        let new_keys = keys.randomize_keys();
        let new_slh_dsa_key = SlhDsaPrivKey::generate().unwrap();
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(&new_keys, &new_slh_dsa_key)),
        ];
        let block = test_events(&NoMetadata, events).await;

        let expected = NodeSetEntry {
            address: validator,
            staking_key: slh_dsa_staking_key(&new_slh_dsa_key),
            state_key: schnorr_state_key(&new_keys),
            stake: ESPTokenAmount::ZERO,
            commission: commission_ratio(commission),
            metadata: None,
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_no_staking_key_listed_by_slh_dsa_key_updated() {
        let uri = "https://testmetadata.com";
        let (keys, _, mut registration) = validator_registered_v4_event();
        registration.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), registration.account);
        registration.metadataUri = uri.into();
        let validator = registration.account;
        let new_slh_dsa_key = SlhDsaPrivKey::generate().unwrap();
        let staking_key = PubKey::from(SlhDsaPubKey::from(slh_dsa_key_bytes(&new_slh_dsa_key)));
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::Delegated(Delegated {
                delegator: Address::random(),
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::CommissionUpdated(CommissionUpdated {
                validator,
                timestamp: U256::ZERO,
                oldCommission: 0,
                newCommission: 1234,
            }),
            StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_key_update(validator, &new_slh_dsa_key)),
        ];

        // The metadata names the new SLH-DSA key: its content is kept.
        let block = test_events(&ConstMetadata::with_key(staking_key), events).await;

        // Listed with the new SLH-DSA key as staking key and the Schnorr key of its registration.
        let expected = NodeSetEntry {
            address: validator,
            staking_key: slh_dsa_staking_key(&new_slh_dsa_key),
            state_key: schnorr_state_key(&keys),
            stake: U256::from(1000),
            commission: commission_ratio(1234),
            metadata: Some(NodeMetadata {
                uri: uri.parse().unwrap(),
                content: Some(NodeMetadataContent {
                    pub_key: staking_key,
                    ..Default::default()
                }),
            }),
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.len(), 1);
        assert_eq!(block.state.node_set.get(&validator), Some(&expected));
        assert_eq!(
            block.node_set_update.unwrap(),
            [FullNodeSetDiff::NodeUpdate(Arc::new(expected))]
        );
        assert!(block.wallets_update.unwrap().is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_unauthenticated_not_listed_by_slh_dsa_key_updated() {
        // A V4 registration whose Schnorr proof does not verify, and a V2 registration whose
        // signature does not verify.
        let (_, _, mut v4) = validator_registered_v4_event();
        v4.schnorrSig = TestValidator::random().schnorr_sig;
        let v2 = invalid_v2_registration("");
        let expected = unlisted_set([
            unauthenticated(v4.account, v4.commission, "", None),
            unlisted_v2(&v2),
        ]);
        let updates = [v4.account, v2.account].map(|account| {
            L1Event::from(StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_key_update(
                account,
                &SlhDsaPrivKey::generate().unwrap(),
            )))
        });
        let events = [
            L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(v4)),
            L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(v2)),
        ]
        .into_iter()
        .chain(updates)
        .collect::<Vec<_>>();
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // An SLH-DSA key update does not authenticate: neither is listed, and neither changes.
        assert_eq!(blocks[1].state.unlisted, expected);
        for block in &blocks[2..] {
            assert_eq!(block.state.unlisted, expected);
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
            assert!(block.wallets_update.as_ref().unwrap().is_empty());
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_key_update_invalid_proof() {
        // A V4 registration whose SLH-DSA proof does not verify, with an SLH-DSA key update and a V4
        // key update whose proofs do not verify.
        let (keys, _, mut no_staking_key) = validator_registered_v4_event();
        no_staking_key.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), no_staking_key.account);
        let mut slh_dsa_update =
            slh_dsa_key_update(no_staking_key.account, &SlhDsaPrivKey::generate().unwrap());
        slh_dsa_update.slhDsaSig =
            slh_dsa_proof(&SlhDsaPrivKey::generate().unwrap(), no_staking_key.account);
        let mut v4_update =
            key_update_v4(&keys.randomize_keys(), &SlhDsaPrivKey::generate().unwrap());
        v4_update.schnorrSig = TestValidator::random().schnorr_sig;

        // A V2 registration whose signature does not verify, with a V2 key update whose signature
        // does not verify.
        let v2 = invalid_v2_registration("");
        let mut v2_update = ConsensusKeysUpdatedV2::from(&TestValidator::random_update_keys(
            v2.account,
            v2.commission,
        ));
        v2_update.blsSig = validator_registered_event(rand::thread_rng()).blsSig;

        // A V1 registration with a Schnorr key that does not parse, with a V1 key update whose BLS
        // key does not parse.
        let v1 = ValidatorRegistered {
            schnorrVk: off_curve_schnorr_key(),
            ..ValidatorRegistered::from(&TestValidator::random())
        };
        let v1_update = ConsensusKeysUpdated {
            blsVK: off_curve_bls_key(),
            ..ConsensusKeysUpdated::from(&TestValidator::random_update_keys(
                v1.account,
                v1.commission,
            ))
        };

        let no_staking_key =
            L1Event::from(StakeTableV4Events::ValidatorRegisteredV4(no_staking_key));
        let cases = [
            (
                no_staking_key.clone(),
                L1Event::from(StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_update)),
            ),
            (
                no_staking_key,
                L1Event::from(StakeTableV4Events::ConsensusKeysUpdatedV4(v4_update)),
            ),
            (
                L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(v2)),
                L1Event::from(StakeTableV4Events::ConsensusKeysUpdatedV2(v2_update)),
            ),
            (
                L1Event::from(StakeTableV4Events::ValidatorRegistered(v1)),
                L1Event::from(StakeTableV4Events::ConsensusKeysUpdated(v1_update)),
            ),
        ];
        for (registration, update) in cases {
            tracing::info!(?update, "key update that does not verify");
            let before = test_events(&NoMetadata, [registration.clone()]).await;
            assert_eq!(before.state.unlisted.len(), 1);

            let block = test_events(&NoMetadata, [registration, update]).await;
            assert_eq!(block.state.unlisted, before.state.unlisted);
            assert!(block.state.node_set.is_empty());
            assert!(block.node_set_update.unwrap().is_empty());
            assert!(block.wallets_update.unwrap().is_empty());
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_event_unlisted_events_leave_listed_node_unchanged() {
        let mut listed = validator_registered_event(rand::thread_rng());
        listed.metadataUri = "".into();
        let unlisted = invalid_v2_registration("");
        let validator = unlisted.account;
        let delegator = Address::random();
        let mut key_update = ConsensusKeysUpdatedV2::from(&TestValidator::random_update_keys(
            validator,
            unlisted.commission,
        ));
        key_update.blsSig = validator_registered_event(rand::thread_rng()).blsSig;
        let events = [
            StakeTableV4Events::ValidatorRegisteredV2(listed.clone()),
            StakeTableV4Events::ValidatorRegisteredV2(unlisted),
            StakeTableV4Events::Delegated(Delegated {
                delegator,
                validator,
                amount: U256::from(1000),
            }),
            StakeTableV4Events::Undelegated(Undelegated {
                delegator,
                validator,
                amount: U256::from(400),
            }),
            StakeTableV4Events::CommissionUpdated(CommissionUpdated {
                validator,
                timestamp: U256::ZERO,
                oldCommission: 0,
                newCommission: 1234,
            }),
            StakeTableV4Events::MetadataUriUpdated(MetadataUriUpdated {
                validator,
                metadataUri: "https://testmetadata.com".into(),
            }),
            StakeTableV4Events::ConsensusKeysUpdatedV2(key_update),
            StakeTableV4Events::ValidatorExit(ValidatorExit { validator }),
        ]
        .map(L1Event::from);
        let blocks = test_event_prefixes(&NoMetadata, &events).await;

        // After its registration, the listed node stays as it is, and no event changes the node
        // set.
        let node = NodeSetEntry::from_event_no_metadata(&listed);
        for block in &blocks[1..] {
            assert_eq!(block.state.node_set.len(), 1);
            assert_eq!(block.state.node_set.get(&listed.account), Some(&node));
            assert!(block.node_set_update.as_ref().unwrap().is_empty());
        }
        assert_eq!(blocks[6].state.unlisted.len(), 1);
        assert!(blocks[7].state.unlisted.is_empty());
    }

    #[test_log::test(tokio::test)]
    async fn test_apply_update_unlisted_whole_set() {
        let registration = invalid_v2_registration("");
        let expected = unlisted_set([unlisted_v2(&registration)]);
        let mut state = Snapshot::empty(block_snapshot(0));

        let event = L1Event::from(StakeTableV4Events::ValidatorRegisteredV2(registration));
        let update = state
            .apply(
                &NoMetadata,
                block_id(1),
                block_snapshot(1).timestamp(),
                [&event],
            )
            .await;
        assert_eq!(state.unlisted, expected);
        assert_eq!(update.unlisted, expected);

        // A block with no event for it: the update holds the whole set, not a change.
        let update = state
            .apply(
                &NoMetadata,
                block_id(2),
                block_snapshot(2).timestamp(),
                std::iter::empty(),
            )
            .await;
        assert_eq!(state.unlisted, expected);
        assert_eq!(update.unlisted, expected);
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_finalize_unlisted() {
        let first = unlisted_v2(&invalid_v2_registration(""));
        let second = unlisted_v2(&invalid_v2_registration("https://testmetadata.com"));
        let changed = UnlistedValidator {
            commission: 1234,
            stake: U256::from(1000),
            ..first.clone()
        };

        // Blocks 1, 2 and 3 hold different unlisted sets.
        let sets = [
            unlisted_set([first]),
            unlisted_set([changed, second.clone()]),
            unlisted_set([second]),
        ];
        let mut blocks = vec![BlockData::empty(0)];
        for (number, set) in (1..).zip(&sets) {
            let mut block = BlockData::empty(number);
            block.state.unlisted = set.clone();
            blocks.push(block);
        }
        let state = RwLock::new(from_blocks::<RecordingStorage, NoMetadata>(blocks));
        let stream = &mut VecStream::default();

        // Finalize block 1.
        let mut input = BlockInput::empty(4);
        input.finalized = block_id(1);
        State::handle_new_head(state.upgradable_read().await, stream, &input)
            .await
            .unwrap();
        let storage = state.read().await.storage.clone();
        let stored = storage.finalized_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.block, block_snapshot(1));
        assert_eq!(stored.unlisted, sets[0]);

        // Finalize blocks 2 and 3 at once: each update holds the set of its block, and the set of
        // the last one is stored.
        let mut input = BlockInput::empty(5);
        input.finalized = block_id(3);
        State::handle_new_head(state.upgradable_read().await, stream, &input)
            .await
            .unwrap();
        let stored = storage.finalized_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.block, block_snapshot(3));
        assert_eq!(stored.unlisted, sets[2]);
        let updates = storage
            .updates
            .lock()
            .unwrap()
            .iter()
            .map(|update| (update.block.number(), update.unlisted.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            updates,
            [1_u64, 2, 3].into_iter().zip(sets).collect::<Vec<_>>()
        );
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_catchup_unlisted() {
        let registration = invalid_v2_registration("");
        let expected = unlisted_set([unlisted_v2(&registration)]);
        let catchup = CatchupFromEvents::from_blocks([BlockInput::empty(1)
            .with_event(StakeTableV4Events::ValidatorRegisteredV2(registration))]);

        let storage = MemoryStorage::default();
        let state = State::new(
            storage.clone(),
            NoMetadata,
            Snapshot::empty(block_snapshot(0)),
            &catchup,
            PrometheusMetrics::default(),
        )
        .await
        .unwrap();

        // The caught up state and the stored snapshot both hold the validator.
        let stored = storage.finalized_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.block, block_snapshot(1));
        assert_eq!(stored.unlisted, expected);
        assert_eq!(state.blocks[0].state.unlisted, expected);
    }

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_restart_unlisted_then_key_update_lists_it() {
        let registration = invalid_v2_registration("");
        let validator = registration.account;
        let commission = registration.commission;
        let expected = unlisted_set([unlisted_v2(&registration)]);
        let storage = MemoryStorage::default();
        let stream = &mut VecStream::default();

        // Register the validator in block 1, and finalize block 1 in block 2.
        let state = RwLock::new(
            State::new(
                storage.clone(),
                NoMetadata,
                Snapshot::empty(block_snapshot(0)),
                &NoCatchup,
                PrometheusMetrics::default(),
            )
            .await
            .unwrap(),
        );
        let registered = BlockInput::empty(1)
            .with_event(StakeTableV4Events::ValidatorRegisteredV2(registration));
        let mut finalizing = BlockInput::empty(2);
        finalizing.finalized = block_id(1);
        for input in [&registered, &finalizing] {
            State::handle_new_head(state.upgradable_read().await, stream, input)
                .await
                .unwrap();
        }
        let stored = storage.finalized_snapshot().await.unwrap().unwrap();
        assert_eq!(stored.block, block_snapshot(1));
        assert_eq!(stored.unlisted, expected);
        drop(state);

        // Restart from storage: the state starts with the stored set.
        let state = State::new(
            storage.clone(),
            NoMetadata,
            Snapshot::empty(block_snapshot(1000)),
            &NoCatchup,
            PrometheusMetrics::default(),
        )
        .await
        .unwrap();
        assert_eq!(state.blocks.len(), 1);
        assert_eq!(state.blocks[0].block(), block_snapshot(1));
        assert_eq!(state.blocks[0].state.unlisted, expected);

        // A key update lists the validator.
        let new_keys = TestValidator::random_update_keys(validator, commission);
        let input = BlockInput::empty(2).with_event(StakeTableV4Events::ConsensusKeysUpdatedV2(
            ConsensusKeysUpdatedV2::from(&new_keys),
        ));
        let state = RwLock::new(state);
        State::handle_new_head(state.upgradable_read().await, stream, &input)
            .await
            .unwrap();
        let state = state.read().await;
        let block = &state.blocks[1];
        let node = NodeSetEntry {
            address: validator,
            staking_key: PubKey::from(BLSPubKey::try_from(new_keys.bls_vk).unwrap()).into(),
            state_key: schnorr_state_key(&new_keys),
            stake: ESPTokenAmount::ZERO,
            commission: commission_ratio(commission),
            metadata: None,
        };
        assert!(block.state.unlisted.is_empty());
        assert_eq!(block.state.node_set.get(&validator), Some(&node));
        assert_eq!(
            block.node_set_update.as_deref(),
            Some(&[FullNodeSetDiff::NodeUpdate(Arc::new(node))][..])
        );
    }

    #[test_log::test]
    fn test_v4_event_debug_is_short() {
        let (validator, _, registration) = validator_registered_v4_event();
        assert_eq!(registration.slhDsaSig.len(), 17_088);
        let events = [
            StakeTableV4Events::ValidatorRegisteredV4(registration),
            StakeTableV4Events::SlhDsaKeyUpdated(slh_dsa_key_update(
                validator.account,
                &SlhDsaPrivKey::generate().unwrap(),
            )),
            StakeTableV4Events::ConsensusKeysUpdatedV4(key_update_v4(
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
