use std::{sync::Arc, time::Duration};

use anyhow::Result;
use futures::StreamExt;
use simulator_core::broadcaster::BroadcasterBackend;
use simulator_core::models::protocol::ProtocolKind;
use simulator_replay::{DecoderConfig, ReplayBackend, ReplayDecoder};
use tokio_stream::wrappers::ReceiverStream;
use tracing::info;

use crate::models::tokens::TokenStore;
use tycho_simulation::{
    tycho_client::feed::component_tracker::ComponentFilter,
    tycho_client::{
        feed::{BlockHeader, FeedMessage},
        stream::{RetryConfiguration, TychoStreamBuilder},
    },
    tycho_common::models::Chain,
};

pub(crate) const RFQ_QUOTE_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const LIQUORICE_QUOTE_EXPIRY_SECS: u64 = 300;

pub async fn build_broadcaster_raw_stream(
    tycho_url: &str,
    api_key: &str,
    tvl_add_threshold: f64,
    tvl_keep_threshold: f64,
    chain: Chain,
    protocols: &BroadcasterProtocols,
) -> Result<(
    tokio::task::JoinHandle<()>,
    impl futures::Stream<
            Item = Result<
                FeedMessage<BlockHeader>,
                Box<dyn std::error::Error + Send + Sync + 'static>,
            >,
        > + Unpin
        + Send,
)> {
    let mut builder = raw_base_builder(tycho_url, api_key, chain);
    for protocol in protocols.native.iter().chain(protocols.vm.iter()) {
        let (keep, add) = pool_thresholds(chain, *protocol, tvl_keep_threshold, tvl_add_threshold);
        info!(
            protocol = protocol.as_str(),
            keep, add, "Using pool TVL thresholds"
        );
        builder = builder.exchange(
            protocol.as_str(),
            ComponentFilter::with_tvl_range(keep, add),
        );
    }

    let (lifecycle_task, rx) = builder.build().await?;
    Ok((
        lifecycle_task,
        ReceiverStream::new(rx).map(|item| {
            item.map_err(
                |err| -> Box<dyn std::error::Error + Send + Sync + 'static> { Box::new(err) },
            )
        }),
    ))
}

pub async fn build_broadcaster_subscription_decoder(
    tokens: Arc<TokenStore>,
    backend: BroadcasterBackend,
    protocols: &[ProtocolKind],
) -> Result<Arc<ReplayDecoder>> {
    let config = subscription_decoder_config(backend, protocols).with_chain(tokens.chain());
    Ok(Arc::new(
        ReplayDecoder::new(config, tokens.snapshot().await).await?,
    ))
}

pub(crate) fn subscription_decoder_config(
    backend: BroadcasterBackend,
    protocols: &[ProtocolKind],
) -> DecoderConfig {
    if backend == BroadcasterBackend::Rfq {
        // The standalone simulator keeps one selected book store. A legacy snapshot
        // can put every configured book under RFQ, while new snapshots split it.
        DecoderConfig::new(
            0,
            [
                (ReplayBackend::Rfq, protocols.to_vec()),
                (
                    ReplayBackend::PropAmm,
                    protocols
                        .iter()
                        .copied()
                        .filter(|kind| {
                            BroadcasterBackend::from_protocol_kind(*kind)
                                == BroadcasterBackend::PropAmm
                        })
                        .collect(),
                ),
            ],
        )
    } else {
        DecoderConfig::for_backend(ReplayBackend::from(backend), protocols.to_vec(), 0)
    }
}

#[derive(Clone)]
pub struct RFQConfig {
    pub native_key: String,
    pub metric_key: String,
    pub min_tvl_usd: f64,
    pub bebop_key: String,
    pub hashflow_user: String,
    pub hashflow_key: String,
    pub liquorice_user: String,
    pub liquorice_key: String,
}

#[derive(Clone, Debug, Default)]
pub struct BroadcasterProtocols {
    pub native: Vec<ProtocolKind>,
    pub vm: Vec<ProtocolKind>,
}

pub use super::rfq_stream::build_rfq_stream;

// Ethereum Aero Basic pools are below the normal entry threshold. Use the
// lowest supported Tycho query floor for this venue and preserve the keep ratio.
fn pool_thresholds(chain: Chain, protocol: ProtocolKind, keep: f64, add: f64) -> (f64, f64) {
    const AERO_BASIC_ETH: f64 = 0.1;
    let keep = keep.min(add);
    if chain == Chain::Ethereum && protocol == ProtocolKind::AeroBasic && add > AERO_BASIC_ETH {
        return (keep / add * AERO_BASIC_ETH, AERO_BASIC_ETH);
    }
    (keep, add)
}

fn raw_base_builder(tycho_url: &str, api_key: &str, chain: Chain) -> TychoStreamBuilder {
    TychoStreamBuilder::new(tycho_url, chain)
        .timeout(15)
        .websockets_retry_config(&RetryConfiguration::constant(
            u64::MAX,
            Duration::from_secs(1),
        ))
        .state_synchronizer_retry_config(&RetryConfiguration::constant(
            u64::MAX,
            Duration::from_secs(2),
        ))
        .auth_key(Some(api_key.to_string()))
}

#[cfg(test)]
#[expect(
    clippy::panic,
    reason = "stream builder tests use explicit panics for invalid fixture setup"
)]
mod tests {
    use std::{
        collections::{BTreeSet, HashMap},
        path::PathBuf,
    };

    use crate::config::{load_manifest_registries, resolve_chain_config, MANIFEST_PATH};
    use simulator_core::models::protocol::ProtocolKind;
    use simulator_replay::{DecoderConfig, ReplayBackend, ReplayDecoder};
    use tycho_simulation::tycho_common::models::Chain;

    fn manifest_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../")
            .join(MANIFEST_PATH)
    }

    fn chain_protocols(chain_id: u64) -> (Vec<ProtocolKind>, Vec<ProtocolKind>) {
        let registries = load_manifest_registries(&manifest_path())
            .unwrap_or_else(|err| panic!("test manifest must load: {err}"));
        let resolved = resolve_chain_config(&registries, chain_id, None)
            .unwrap_or_else(|err| panic!("test manifest must resolve chain {chain_id}: {err}"));

        (
            resolved.chain_profile.broadcaster_native_protocols(),
            resolved.chain_profile.broadcaster_vm_protocols(),
        )
    }

    #[test]
    fn ethereum_aero_basic_uses_its_own_entry_floor_and_the_same_keep_ratio() {
        use super::pool_thresholds;
        let (keep, add) = pool_thresholds(Chain::Ethereum, ProtocolKind::AeroBasic, 2.0, 10.0);
        assert!((add - 0.1).abs() < f64::EPSILON);
        assert!((keep - 0.02).abs() < f64::EPSILON);
        for (chain, kind) in [
            (Chain::Base, ProtocolKind::AeroBasic),
            (Chain::Ethereum, ProtocolKind::AeroCl),
            (Chain::Ethereum, ProtocolKind::UniswapV2),
        ] {
            assert_eq!(pool_thresholds(chain, kind, 2.0, 10.0), (2.0, 10.0));
        }
        assert_eq!(
            pool_thresholds(Chain::Ethereum, ProtocolKind::AeroBasic, 0.02, 0.1),
            (0.02, 0.1)
        );
    }

    #[test]
    fn retained_writer_profile_covers_every_configured_onchain_feed() {
        let profile = DecoderConfig::retained_v2();
        for chain_id in [1, 8453] {
            let (native, vm) = chain_protocols(chain_id);
            for (backend, published) in [(ReplayBackend::Native, native), (ReplayBackend::Vm, vm)] {
                let retained = profile.protocols(backend).unwrap_or_default();
                for protocol in published {
                    assert!(
                        retained.contains(&protocol),
                        "missing retained decoder for {chain_id}/{protocol}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn manifest_native_protocols_all_register_successfully() {
        let (ethereum_native_protocols, _) = chain_protocols(1);
        let (base_native_protocols, _) = chain_protocols(8453);
        let protocols = ethereum_native_protocols
            .iter()
            .chain(base_native_protocols.iter())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let result = ReplayDecoder::new(
            DecoderConfig::for_backend(ReplayBackend::Native, protocols, 0)
                .with_chain(Chain::Ethereum),
            HashMap::new(),
        )
        .await;

        assert!(result.is_ok(), "expected all native protocols to register");
    }

    #[tokio::test]
    async fn manifest_vm_protocols_all_register_successfully() {
        let (_, ethereum_vm_protocols) = chain_protocols(1);
        let (_, base_vm_protocols) = chain_protocols(8453);
        let protocols = ethereum_vm_protocols
            .iter()
            .chain(base_vm_protocols.iter())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let result = ReplayDecoder::new(
            DecoderConfig::for_backend(ReplayBackend::Vm, protocols, 0).with_chain(Chain::Ethereum),
            HashMap::new(),
        )
        .await;

        assert!(result.is_ok(), "expected all VM protocols to register");
    }
}
