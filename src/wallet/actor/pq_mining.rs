//! Single-account ZIP 333 mining. Keep key zero stable across restarts and
//! restore it by selecting the original profile after mnemonic recovery.
//! Discovery is opt-in and sends the public receiver only to the configured node.
use super::*;
use crate::wallet::{CoinbaseProposal, PqReceipt, ShieldCoinbasePlan};
use serde::Deserialize;
use serde_json::json;
use zakura_pq_keys::{
    PqKeyIndex, PqKeyOrigin, PqKeyPolicy, PqKeyScope, PqProfile, PqPublicKeyRecord, PqSignRequest,
    PqSigner, SeedPqSigner,
};
use zcash_client_backend::pq_transparent::PqTransparentReceiver;
use zcash_client_sqlite::wallet::pq_transparent::MAX_SHIELDED_COINS;
use zcash_primitives::transaction::{pq::pczt::KeyOrigin, v7::PqTxOut};
use zcash_protocol::consensus::{NetworkConstants, COINBASE_MATURITY_BLOCKS};
use zcash_transparent::bundle::OutPoint;

struct Miner {
    receiver: PqTransparentReceiver,
    key: PqPublicKeyRecord,
    fingerprint: [u8; 32],
}

struct Receipt {
    funding: Transaction,
    index: u32,
    output: PqTxOut,
    confirmations: u32,
}

impl Receipt {
    fn point(&self) -> (TxId, u32) {
        (self.funding.txid(), self.index)
    }
    fn mature(&self) -> bool {
        self.confirmations >= COINBASE_MATURITY_BLOCKS
    }
    fn reward(&self) -> bool {
        self.funding.is_coinbase() && self.mature()
    }
    fn amount(&self) -> u64 {
        self.output.value().into_u64()
    }
}

#[derive(serde::Deserialize)]
struct IndexedUtxo {
    txid: String,
    #[serde(rename = "outputIndex")]
    index: u32,
    satoshis: u64,
    height: u32,
}

impl WalletActor {
    fn pq_target(&self) -> Result<TargetHeight, RpcError> {
        self.db_data
            .get_target_and_anchor_heights(std::num::NonZeroU32::MIN)
            .map_err(RpcError::database_internal)?
            .map(|(t, _)| t)
            .ok_or_else(|| RpcError::wallet("wallet has no chain tip yet"))
    }

    fn miner(&self) -> Result<Miner, RpcError> {
        let account = self.require_account(None)?;
        let policy = self
            .db_data
            .pq_transparent_policy(account)
            .map_err(RpcError::database_internal)?
            .ok_or_else(|| RpcError::wallet("derive the PQ mining address first"))?;
        let stored =
            read::pq_mining_key(&self.engine_dir, account).map_err(RpcError::database_internal)?;
        let key = PqPublicKeyRecord {
            public_key: stored.public_key,
            origin: PqKeyOrigin {
                network: self.network.network_type(),
                account: self.account_index.ok_or_else(private_keys_disabled)?,
                policy,
                scope: PqKeyScope::External,
                index: PqKeyIndex::ZERO,
            },
        };
        let receiver = PqTransparentReceiver::from_provisioned_key(
            &self.network,
            &key,
            self.pq_target()?.into(),
        )
        .map_err(|_| RpcError::wallet("invalid or inactive PQ mining key"))?;
        if *receiver.commitment() != stored.commitment {
            return Err(RpcError::wallet("PQ mining key mismatch"));
        }
        Ok(Miner {
            receiver,
            key,
            fingerprint: stored.fingerprint,
        })
    }

    pub(super) async fn pq_mining_address(
        &mut self,
        profile: Option<PqProfile>,
        allow_reuse: bool,
    ) -> Result<String, RpcError> {
        self.account_index.ok_or_else(private_keys_disabled)?;
        let saved = store::WalletStore::read(&self.keys_path)
            .map_err(RpcError::database_internal)?
            .pq_mining;
        // A seed restore cannot tell whether the original receiver was already
        // shown. Ask even on initial enrollment and remember the specific address.
        if saved.is_none() && !allow_reuse {
            return Err(RpcError::invalid_parameter(
                "Payments to the same mining receiver are publicly linked. \
                 Set allow_reuse (argument 5) to true to agree to reuse this address.",
            ));
        }
        let saved_profile = saved.as_ref().map(|r| {
            if r.high_volume {
                PqProfile::HighVolume
            } else {
                PqProfile::Regular
            }
        });
        if profile.zip(saved_profile).is_some_and(|(a, b)| a != b) {
            return Err(RpcError::invalid_parameter(
                "the wallet backup records a different PQ key mode",
            ));
        }
        let miner = self.provision_miner(profile.or(saved_profile)).await?;
        let address = miner.receiver.address();
        store::WalletStore::record_mining_receiver(
            &self.keys_path,
            store::MiningReceiver {
                address: address.clone(),
                high_volume: miner.key.origin.policy.profile == PqProfile::HighVolume,
            },
        )
        .map_err(RpcError::database_internal)?;
        Ok(address)
    }

    async fn provision_miner(&mut self, profile: Option<PqProfile>) -> Result<Miner, RpcError> {
        self.sync_to_tip_for_send().await?;
        let account = self.require_account(None)?;
        if self
            .db_data
            .has_pq_transparent_keys(account)
            .map_err(RpcError::database_internal)?
        {
            let miner = self.miner()?;
            if profile.is_some_and(|p| p != miner.key.origin.policy.profile) {
                return Err(RpcError::invalid_parameter(
                    "the wallet already has a different PQ key mode",
                ));
            }
            return Ok(miner);
        }
        self.relock_if_expired();
        let seed = seed_guard(&self.seed)
            .clone_seed()
            .ok_or_else(RpcError::unlock_needed)?;
        let mut signer = SeedPqSigner::new(&seed, &self.network, self.pq_target()?.into())
            .map_err(|e| RpcError::wallet(format!("cannot provision a PQ receiver: {e}")))?;
        let policy = PqKeyPolicy {
            profile: profile.unwrap_or(PqProfile::Regular),
            ..PqKeyPolicy::first_slice()
        };
        tokio::task::block_in_place(|| {
            self.db_data.provision_pq_transparent_keys_with_policy(
                account,
                &mut signer,
                PqKeyIndex::ZERO..PqKeyIndex::ZERO.saturating_add(1),
                policy,
            )
        })
        .map_err(|e| RpcError::wallet(format!("PQ key provisioning failed: {e}")))?;
        self.miner()
    }

    // The node indexes mined outputs. Also exclude inputs already committed by
    // this wallet, including transactions waiting for rebroadcast after restart.
    async fn indexed_receipts<T>(
        &mut self,
        miner: &Miner,
        address: &str,
        include: impl Fn(&IndexedUtxo, u32) -> bool,
        project: impl Fn(Receipt) -> Option<T>,
    ) -> Result<Vec<T>, RpcError> {
        if miner.receiver.address() != address {
            return Err(RpcError::invalid_address_or_key(
                "not this wallet's PQ mining address",
            ));
        }
        let indexed = self
            .hub
            .passthrough(
                "getaddressutxos",
                json!([{"addresses":[address],"chainInfo":true}]),
            )
            .await
            .map_err(|e| {
                RpcError::wallet(format!(
                    "PQ discovery requires a Zakura address index: {e:?}"
                ))
            })?;
        let invalid = || RpcError::wallet("invalid PQ address index response");
        let tip = u32::try_from(indexed["height"].as_u64().ok_or_else(invalid)?)
            .map_err(|_| invalid())?;
        let mut held = std::collections::HashSet::new();
        for (_, raw) in read::unmined_raw_txs(self.network, &self.engine_dir, tip)
            .map_err(RpcError::database_internal)?
        {
            let tx =
                Transaction::read(&raw[..], BranchId::Nu8).map_err(RpcError::database_internal)?;
            if let Some(parts) = tx.pq_parts() {
                for input in parts.inputs() {
                    held.insert((*input.prevout().hash(), input.prevout().n()));
                }
            }
        }
        let mut receipts = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for value in indexed["utxos"].as_array().ok_or_else(invalid)? {
            let row = IndexedUtxo::deserialize(value).map_err(|_| invalid())?;
            let confirmations = tip
                .checked_sub(row.height)
                .and_then(|n| n.checked_add(1))
                .ok_or_else(invalid)?;
            if !include(&row, confirmations) {
                continue;
            }
            let verbose = self
                .hub
                .passthrough("getrawtransaction", json!([row.txid, 1]))
                .await
                .map_err(|e| {
                    RpcError::wallet(format!("cannot fetch PQ funding transaction: {e:?}"))
                })?;
            if verbose["height"] != row.height {
                return Err(invalid());
            }
            let raw =
                hex::decode(verbose["hex"].as_str().ok_or_else(invalid)?).map_err(|_| invalid())?;
            let mut bytes = &raw[..];
            let funding = Transaction::read(&mut bytes, BranchId::Nu8).map_err(|_| invalid())?;
            let id = funding.txid();
            if !bytes.is_empty() || id.to_string() != row.txid || !seen.insert((id, row.index)) {
                return Err(invalid());
            }
            if held.contains(&(*id.as_ref(), row.index)) {
                continue;
            }
            let legacy = funding.transparent_bundle().map_or(0, |b| b.vout.len());
            let output = (row.index as usize)
                .checked_sub(legacy)
                .and_then(|n| funding.pq_parts()?.outputs().get(n))
                .copied()
                .ok_or_else(invalid)?;
            if output.commitment() != miner.receiver.commitment()
                || output.value().into_u64() != row.satoshis
                || output.parameters() != zcash_transparent::pq::ParameterSet::Bonsai
            {
                return Err(invalid());
            }
            receipts.extend(project(Receipt {
                funding,
                index: row.index,
                output,
                confirmations,
            }));
        }
        Ok(receipts)
    }

    pub(super) async fn pq_receipts(
        &mut self,
        address: Option<String>,
        txid: Option<String>,
    ) -> Result<Vec<PqReceipt>, RpcError> {
        if !self
            .db_data
            .has_pq_transparent_keys(self.require_account(None)?)
            .map_err(RpcError::database_internal)?
        {
            let Some(requested) = address.as_deref() else {
                return Ok(vec![]);
            };
            // If the scan database was rebuilt, restore the recorded key before
            // looking it up. Never send an unrecognized address to the index.
            let saved = store::WalletStore::read(&self.keys_path)
                .map_err(RpcError::database_internal)?
                .pq_mining;
            if !saved.is_some_and(|r| r.address == requested) {
                return Err(RpcError::invalid_address_or_key(
                    "derive the wallet's PQ mining address first",
                ));
            }
            self.pq_mining_address(None, false).await?;
        }
        let miner = self.miner()?;
        let address = address.unwrap_or_else(|| miner.receiver.address());
        self.indexed_receipts(
            &miner,
            &address,
            |row, _| txid.as_ref().is_none_or(|id| *id == row.txid),
            |r| {
                Some(PqReceipt {
                    address: address.clone(),
                    txid: r.funding.txid(),
                    index: r.index,
                    amount: r.amount(),
                    confirmations: r.confirmations,
                    generated: r.funding.is_coinbase(),
                })
            },
        )
        .await
    }

    pub(super) async fn propose_pq_shield(
        &mut self,
        address: String,
        destination: zcash_address::ZcashAddress,
        limit: Option<usize>,
    ) -> Result<ShieldCoinbasePlan, RpcError> {
        ironwood(&self.network, &destination)?;
        let miner = self.miner()?;
        // Discard each funding transaction after checking it. Keep only the
        // amounts and outpoints until the operation rechecks the selected coins.
        let mut receipts = self
            .indexed_receipts(
                &miner,
                &address,
                |_, depth| depth >= COINBASE_MATURITY_BLOCKS,
                |r| r.reward().then(|| (r.point(), r.amount())),
            )
            .await?;
        if receipts.is_empty() {
            return Err(RpcError::wallet("no mature PQ coinbase rewards to shield"));
        }
        receipts.sort_by_key(|(_, value)| std::cmp::Reverse(*value));
        let n = limit
            .unwrap_or(MAX_SHIELDED_COINS)
            .min(MAX_SHIELDED_COINS)
            .min(receipts.len());
        let (selected, remaining) = receipts.split_at(n);
        Ok(ShieldCoinbasePlan {
            proposal: CoinbaseProposal::Pq {
                address,
                destination,
                inputs: selected.iter().map(|(point, _)| *point).collect(),
            },
            shielding_utxos: n as u64,
            shielding_value: selected.iter().map(|(_, value)| value).sum(),
            remaining_utxos: remaining.len() as u64,
            remaining_value: remaining.iter().map(|(_, value)| value).sum(),
        })
    }

    pub(super) async fn execute_pq_shield(
        &mut self,
        address: String,
        destination: zcash_address::ZcashAddress,
        inputs: Vec<(TxId, u32)>,
    ) -> Result<TxId, RpcError> {
        let keys = match self.orchard_keys.clone() {
            Some(keys) => keys.get().await?,
            None => ProvingKeys::new().get().await?,
        };
        let miner = self.miner()?;
        let receipts = self
            .indexed_receipts(
                &miner,
                &address,
                |row, depth| {
                    depth >= COINBASE_MATURITY_BLOCKS
                        && inputs
                            .iter()
                            .any(|(id, index)| *index == row.index && id.to_string() == row.txid)
                },
                |r| r.reward().then_some(r),
            )
            .await?;
        if inputs.is_empty() || receipts.len() != inputs.len() {
            return Err(RpcError::wallet(
                "a selected PQ reward is no longer spendable",
            ));
        }
        self.relock_if_expired();
        let seed = seed_guard(&self.seed)
            .clone_seed()
            .ok_or_else(RpcError::unlock_needed)?;
        let target = self.pq_target()?;
        let net = self.network;
        let account = self.require_account(None)?;
        let (txid, raw) = tokio::task::block_in_place(|| -> Result<_, RpcError> {
            let mut signer = SeedPqSigner::new(&seed, &net, target.into())
                .map_err(|e| RpcError::wallet(e.to_string()))?;
            let origin = miner.key.origin;
            let mut coins = Vec::new();
            let mut funding = Vec::new();
            for receipt in receipts {
                let (id, index) = receipt.point();
                coins.push(pq_payment::SelectedCoin::PqTransparent {
                    outpoint: OutPoint::new(*id.as_ref(), index),
                    coin: receipt.output,
                    public_key: miner.key.public_key,
                    origin: KeyOrigin::new(
                        miner.fingerprint,
                        333,
                        vec![
                            net.coin_type(),
                            u32::from(origin.account),
                            u32::from(origin.scope.code()),
                            origin.index.index(),
                        ],
                        origin.policy.scheme.code(),
                        origin.policy.profile.code(),
                    ),
                });
                funding.push(receipt.funding);
            }
            let recipient = ironwood(&net, &destination)?;
            let pq_payment::QuotedPayment {
                mut pczt,
                recipient_value,
                fee,
                ..
            } = pq_payment::propose(
                &net,
                target.into(),
                &coins,
                &recipient,
                pq_payment::PaymentAmount::Max,
                None,
                &Zip317FeeRule::standard(),
            )
            .map_err(pq_payment_err)?;
            let failed =
                |e: pczt::v3::Error| RpcError::wallet(format!("PQ shielding failed: {e:?}"));
            pczt.finalize_io().map_err(failed)?;
            pczt.verify_spent_coins(&funding).map_err(failed)?;
            pczt.prove(keys.pk).map_err(failed)?;
            pczt.sign_bonsai(|request| {
                if request.public_key() != miner.key.public_key {
                    return Ok(None);
                }
                let sigs = signer.sign(&[PqSignRequest {
                    origin,
                    message: request.digest().to_vec(),
                    ctx: request.signing_context().into(),
                }])?;
                Ok::<_, zakura_pq_keys::PqSignerError>(sigs.into_iter().next().map(|s| s.0))
            })
            .map_err(|e| RpcError::wallet(format!("Bonsai signing failed: {e:?}")))?;
            let tx = pczt.finalize().and_then(|p| p.extract()).map_err(failed)?;
            tx.ironwood_bundle()
                .ok_or_else(|| RpcError::wallet("missing Ironwood output"))?
                .verify_proof(&keys.vk)
                .map_err(|e| RpcError::wallet(format!("invalid Ironwood proof: {e:?}")))?;
            let mut raw = Vec::new();
            tx.write(&mut raw).map_err(RpcError::database_internal)?;
            let max = self.spend_limits.max_tx_bytes();
            if max != 0 && raw.len() > max {
                return Err(RpcError::invalid_parameter(
                    "PQ sweep exceeds max_tx_bytes; reduce the input limit",
                ));
            }
            let outputs = [SentTransactionOutput::from_parts(
                0,
                Recipient::External {
                    recipient_address: destination,
                    output_pool: PoolType::Shielded(ShieldedPool::Ironwood),
                },
                recipient_value,
                None,
            )];
            let sent = SentTransaction::new(
                &tx,
                time::OffsetDateTime::now_utc(),
                target,
                account,
                &outputs,
                fee,
                &[],
            );
            self.db_data
                .store_transactions_to_be_sent(&[sent])
                .map_err(RpcError::database_internal)?;
            decrypt_and_store_transaction(&net, &mut self.db_data, &tx, None)
                .map_err(RpcError::database_internal)?;
            Ok((tx.txid(), raw))
        })?;
        self.broadcast_committed(txid, raw).await?;
        self.update_status();
        Ok(txid)
    }
}

fn ironwood(
    net: &ZNetwork,
    destination: &zcash_address::ZcashAddress,
) -> Result<pq_payment::Destination, RpcError> {
    if let Some(Address::Unified(ua)) = Address::decode(net, &destination.encode()) {
        if ua.expiry_height().is_none() && ua.expiry_time().is_none() {
            if let Some(address) = ua.orchard() {
                return Ok(pq_payment::Destination::Ironwood {
                    network: net.network_type(),
                    address: *address,
                    ovk: None,
                    user_address: Some(destination.clone()),
                });
            }
        }
    }
    Err(RpcError::invalid_parameter(
        "PQ shielding requires a non-expiring Ironwood destination",
    ))
}
