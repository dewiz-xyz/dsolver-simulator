//! Adapt complete provider books to the broadcaster's RFQ and proprietary AMM partitions.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::Duration,
};

use anyhow::{anyhow, bail, Result};
use futures::{
    future::ready,
    stream::{self, BoxStream},
    Stream, StreamExt,
};
use simulator_core::models::protocol::ProtocolKind;
use tokio::time::Instant;
use tracing::{info, warn};
use tycho_simulation::{
    book::{
        quote_tokens::usd_stablecoins_for_chain, BookFeedConfig, BookFeedEvent, BookFeedStream,
        BookSnapshot,
    },
    pamm::protocols::{
        baibai::{self, BaibaiFeedBuilder},
        elfomofi::{self, feed::ElfomofiFeedBuilder},
        hanji::{self, HanjiFeedBuilder},
        liquidfi::{self, feed::LiquidfiFeedBuilder},
        metric::feed::MetricFeedBuilder,
    },
    protocol::models::{ProtocolComponent, Update},
    rfq::protocols::{
        bebop::feed::BebopFeedBuilder, euclid::feed::EuclidFeedBuilder,
        hashflow::feed::HashflowFeedBuilder, liquorice::feed::LiquoriceFeedBuilder,
        native::feed::NativeFeedBuilder,
    },
    tycho_common::{models::Chain, Bytes},
};

use super::{
    rfq_tokens::RfqProviderTokens,
    stream_builder::{RFQConfig, LIQUORICE_QUOTE_EXPIRY_SECS, RFQ_QUOTE_TIMEOUT},
};
use crate::broadcaster::redis_publisher::current_time_ms;

type StreamError = Box<dyn std::error::Error + Send + Sync + 'static>;

const DIRECT_BOOK_PROVIDERS: [&str; 10] = [
    "rfq:bebop",
    "rfq:hashflow",
    "rfq:liquorice",
    "rfq:native",
    "rfq:metric",
    "rfq:euclid",
    baibai::PROTOCOL_SYSTEM,
    elfomofi::PROTOCOL_SYSTEM,
    hanji::PROTOCOL_SYSTEM,
    liquidfi::PROTOCOL_SYSTEM,
];

/// How long a provider waits before it starts its feed again.
const PROVIDER_RESTART_DELAY: Duration = Duration::from_secs(5);

/// A provider that stays down warns on its first failed start and then once every
/// this many, which is about once a minute.
const UNAVAILABLE_WARNING_INTERVAL: u32 = 12;

pub async fn build_rfq_stream(
    provider_tokens: RfqProviderTokens,
    chain: Chain,
    protocols: &[ProtocolKind],
    config: RFQConfig,
) -> Result<BoxStream<'static, Result<Update, StreamError>>> {
    let mut seen = HashSet::new();
    for kind in protocols {
        if !seen.insert(kind) {
            bail!("Duplicate RFQ provider: {kind}");
        }
    }
    let mut streams = Vec::new();
    if protocols
        .iter()
        .any(|protocol| protocol.titan_venue().is_some())
    {
        streams.push(
            super::titan_stream::build_titan_stream(
                chain,
                protocols,
                provider_tokens.tycho().await,
            )?
            .map(Ok)
            .boxed(),
        );
    }
    let quote_tokens = Arc::new(
        usd_stablecoins_for_chain(chain)
            .ok_or_else(|| anyhow!("No USD quote tokens for {chain}"))?,
    );
    for kind in protocols.iter().filter(|kind| kind.titan_venue().is_none()) {
        let protocol = kind.as_str();
        if !DIRECT_BOOK_PROVIDERS.contains(&protocol) {
            bail!("Unknown RFQ protocol in chain profile: {protocol}");
        }
        let provider_tokens = provider_tokens.clone();
        let config = config.clone();
        let quote_tokens = Arc::clone(&quote_tokens);
        // The token request belongs to the start, so a provider whose list is
        // unreachable keeps retrying by itself and the others publish meanwhile.
        let start = move || {
            let provider_tokens = provider_tokens.clone();
            let config = config.clone();
            let quote_tokens = Arc::clone(&quote_tokens);
            async move {
                let tokens = provider_tokens.for_provider(protocol).await?;
                let book_config = BookFeedConfig {
                    chain,
                    tokens: Arc::new(tokens),
                    min_tvl_usd: config.min_tvl_usd,
                };
                spawn_provider_feed(protocol, book_config, quote_tokens, &config)
            }
        };
        streams.push(provider_updates(protocol, PROVIDER_RESTART_DELAY, start));
    }
    Ok(stream::select_all(streams).boxed())
}

fn spawn_provider_feed(
    protocol: &str,
    book_config: BookFeedConfig,
    quote_tokens: Arc<HashSet<Bytes>>,
    config: &RFQConfig,
) -> Result<BookFeedStream> {
    // Original integration using the Base RPC and Tycho book builder pattern.
    // Keep an unavailable RPC local to the provider being started.
    let book_rpc = || {
        config
            .rpc_url
            .clone()
            .filter(|url| !url.trim().is_empty())
            .ok_or_else(|| anyhow!("{protocol} requires the broadcaster RPC_URL"))
    };
    let feed = match protocol {
        "rfq:bebop" => BookFeedStream::spawn(
            protocol,
            BebopFeedBuilder::new(book_config, quote_tokens, config.bebop_key.clone())
                .quote_timeout(RFQ_QUOTE_TIMEOUT)
                .build()?,
        ),
        "rfq:hashflow" => BookFeedStream::spawn(
            protocol,
            HashflowFeedBuilder::new(
                book_config,
                quote_tokens,
                config.hashflow_user.clone(),
                config.hashflow_key.clone(),
            )
            .quote_timeout(RFQ_QUOTE_TIMEOUT)
            .build()?,
        ),
        "rfq:liquorice" => BookFeedStream::spawn(
            protocol,
            LiquoriceFeedBuilder::new(
                book_config,
                quote_tokens,
                config.liquorice_user.clone(),
                config.liquorice_key.clone(),
            )
            .quote_timeout(RFQ_QUOTE_TIMEOUT)
            .quote_expiry_secs(LIQUORICE_QUOTE_EXPIRY_SECS)
            .build()?,
        ),
        "rfq:native" => BookFeedStream::spawn(
            protocol,
            NativeFeedBuilder::new(book_config, quote_tokens, config.native_key.clone())
                .quote_timeout(RFQ_QUOTE_TIMEOUT)
                .build()?,
        ),
        "rfq:euclid" => BookFeedStream::spawn(
            protocol,
            EuclidFeedBuilder::new(book_config, quote_tokens)
                .quote_timeout(RFQ_QUOTE_TIMEOUT)
                .build()?,
        ),
        baibai::PROTOCOL_SYSTEM => BookFeedStream::spawn(
            protocol,
            BaibaiFeedBuilder::new(book_config, book_rpc()?).build()?,
        ),
        elfomofi::PROTOCOL_SYSTEM => BookFeedStream::spawn(
            protocol,
            ElfomofiFeedBuilder::new(book_config, book_rpc()?).build()?,
        ),
        hanji::PROTOCOL_SYSTEM => BookFeedStream::spawn(
            protocol,
            HanjiFeedBuilder::new(book_config, book_rpc()?).build()?,
        ),
        // Standard prices only. Voucher pricing is specific to an execution router.
        liquidfi::PROTOCOL_SYSTEM => BookFeedStream::spawn(
            protocol,
            LiquidfiFeedBuilder::new(book_config, book_rpc()?).build()?,
        ),
        "rfq:metric" => BookFeedStream::spawn(
            protocol,
            MetricFeedBuilder::new(book_config, config.metric_key.clone()).build()?,
        ),
        other => bail!("Unknown RFQ provider: {other}"),
    };
    Ok(feed)
}

/// Runs one provider by itself: start its feed, publish its books, and start again
/// after the feed ends. A failed start is retried here and yields nothing, so the
/// other providers keep their published pair IDs and can still withdraw them. A
/// terminal event withdraws only this provider's books.
fn provider_updates<S, F>(
    provider: &'static str,
    restart_delay: Duration,
    start: impl Fn() -> F + Send + 'static,
) -> BoxStream<'static, Result<Update, StreamError>>
where
    S: Stream<Item = BookFeedEvent> + Send + Unpin + 'static,
    F: Future<Output = Result<S>> + Send + 'static,
{
    let events = stream::unfold(
        (None::<S>, start, ProviderOutage::default(), false),
        move |(feed, start, mut outage, mut restarting)| async move {
            let mut feed = match feed {
                Some(feed) => feed,
                None => loop {
                    if restarting {
                        tokio::time::sleep(restart_delay).await;
                    }
                    restarting = true;
                    match start().await {
                        Ok(feed) => break feed,
                        Err(error) => outage.start_failed(provider, &error),
                    }
                },
            };
            let (snapshot, next) = match feed.next().await {
                Some(BookFeedEvent::Published(snapshot)) => {
                    outage.book_published(provider, snapshot.books.iter().count());
                    (Some(snapshot), Some(feed))
                }
                Some(BookFeedEvent::Withdrawn) => (None, Some(feed)),
                terminal => {
                    warn!(%provider, ?terminal, "RFQ provider ended; withdrawing its books before reconnecting");
                    outage.feed_ended();
                    (None, None)
                }
            };
            Some((snapshot, (next, start, outage, restarting)))
        },
    );
    let mut books = ProviderBooks::default();
    events
        .filter_map(move |snapshot| ready(books.replace(provider, snapshot).map(Ok)))
        .boxed()
}

/// Tracks one provider's outage so the log has a start, a periodic reminder and an
/// end, without a line for every retry.
#[derive(Default)]
struct ProviderOutage {
    since: Option<Instant>,
    failed_starts: u32,
}

impl ProviderOutage {
    fn start_failed(&mut self, provider: &str, error: &anyhow::Error) {
        self.since.get_or_insert_with(Instant::now);
        self.failed_starts = self.failed_starts.saturating_add(1);
        if self.failed_starts == 1
            || self
                .failed_starts
                .is_multiple_of(UNAVAILABLE_WARNING_INTERVAL)
        {
            warn!(
                event = "rfq_provider_unavailable",
                %provider,
                failed_starts = self.failed_starts,
                %error,
                "RFQ provider could not start; it publishes no books while the others continue"
            );
        }
    }

    fn feed_ended(&mut self) {
        self.since.get_or_insert_with(Instant::now);
    }

    /// The provider counts as back only once it publishes a book of its own.
    fn book_published(&mut self, provider: &str, pairs: usize) {
        let Some(since) = self.since.take() else {
            return;
        };
        info!(
            event = "rfq_provider_recovered",
            %provider,
            failed_starts = self.failed_starts,
            unavailable_ms = u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX),
            pairs,
            "RFQ provider is publishing books again"
        );
        self.failed_starts = 0;
    }
}

#[derive(Default)]
struct ProviderBooks {
    pairs: HashMap<String, HashMap<String, ProtocolComponent>>,
}

impl ProviderBooks {
    fn replace(
        &mut self,
        provider: &str,
        snapshot: Option<BookSnapshot<tycho_simulation::book::ReceivedAt>>,
    ) -> Option<Update> {
        let first_publication = !self.pairs.contains_key(provider);
        if first_publication && snapshot.is_none() {
            return None;
        }
        let previous = self.pairs.entry(provider.to_string()).or_default();
        let mut pairs = HashMap::new();
        let mut states = HashMap::new();
        let published = snapshot.is_some();
        if let Some(snapshot) = snapshot {
            for (id, book) in snapshot.books.iter() {
                pairs.insert(id.clone(), book.component.clone());
                states.insert(id.clone(), book.state.clone_box());
            }
        }
        let removed = previous
            .iter()
            .filter(|(id, _)| !pairs.contains_key(*id))
            .map(|(id, component)| (id.clone(), component.clone()))
            .collect::<HashMap<_, _>>();
        let added = pairs
            .iter()
            .filter(|(id, component)| previous.get(*id) != Some(*component))
            .map(|(id, component)| (id.clone(), component.clone()))
            .collect();
        *previous = pairs;
        if !published && removed.is_empty() {
            return None;
        }
        let first_empty = first_publication && states.is_empty();
        let mut update = Update::new(current_time_ms(), states, added).set_removed_pairs(removed);
        if first_empty {
            // Name the responding feed so its empty book advances the correct partition.
            // Later empty publications only refresh supervisor liveness.
            update.sync_states.insert(
                provider.to_owned(),
                tycho_simulation::tycho_client::feed::SynchronizerState::Started,
            );
        }
        Some(update)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "test fixtures and assertions")]
mod tests {
    use std::str::FromStr;

    use futures::channel::mpsc;

    use super::*;
    use crate::broadcaster::state::BroadcasterSnapshotCache;
    use crate::models::tokens::TokenStore;
    use crate::services::rfq_tokens::{
        test_support::{TokenEndpoint, TokenEndpointReply, BASE_TOKEN_ADDRESS},
        RfqProviderTokensConfig,
    };
    use chrono::NaiveDateTime;
    use num_bigint::BigUint;
    use serde_json::json;
    use simulator_core::broadcaster::{
        BroadcasterBackend, BroadcasterPayload, BroadcasterUpdateMessage,
    };
    use tycho_simulation::{
        book::{Book, Books},
        pamm::protocols::metric::state::MetricState,
        rfq::protocols::{
            bebop::state::BebopState, hashflow::state::HashflowState, native::state::NativeState,
        },
        tycho_common::{models::token::Token, simulation::protocol_sim::ProtocolSim, Bytes},
    };

    fn tokens() -> (Token, Token) {
        (
            Token::new(
                &Bytes::from([1u8; 20]),
                "WETH",
                18,
                0,
                &[],
                Chain::Ethereum,
                100,
            ),
            Token::new(
                &Bytes::from([2u8; 20]),
                "USDC",
                6,
                0,
                &[],
                Chain::Ethereum,
                100,
            ),
        )
    }

    fn book(provider: &str, id: u8) -> Book {
        let (base, quote) = tokens();
        let levels = json!([{"price": 3000.0, "quantity": 10.0}]);
        let state: Arc<dyn ProtocolSim> = match provider {
            "rfq:native" => Arc::new(
                serde_json::from_value::<NativeState>(json!({
                    "base_token": base, "quote_token": quote,
                    "book": {
                        "base_address": base.address, "quote_address": quote.address,
                        "bids": {"levels": levels, "minimum_in": 0.0, "minimum_out": 0.0},
                        "asks": {"levels": levels, "minimum_in": 0.0, "minimum_out": 0.0}
                    }
                }))
                .unwrap(),
            ),
            "rfq:hashflow" => Arc::new(
                serde_json::from_value::<HashflowState>(json!({
                    "base_token": base, "quote_token": quote,
                    "market_maker": format!("maker-{id}"),
                    "levels": {"pair": {"baseToken": base.address, "quoteToken": quote.address},
                               "levels": [{"p": "3000", "q": "1"}, {"p": "2990", "q": "10"}]}
                }))
                .unwrap(),
            ),
            "rfq:metric" => Arc::new(
                serde_json::from_value::<MetricState>(json!({
                    "base_token": base, "quote_token": quote,
                    "metadata": {
                        "poolAddress": Bytes::from([id; 20]), "token0": base.address,
                        "token1": quote.address, "tvlFiat": 30000.0, "pauseLevel": 0
                    },
                    "bid_ask": {
                        "bidAdj": "55340232221128654848000", "askAdj": "55524699661865750400000",
                        "totalToken0Available": "10000000000000000000",
                        "totalToken1Available": "30000000000", "serverTs": 100,
                        "priceProviderStatus": "healthy",
                        "depth": {"bids": [{"binIdx": 0, "price": "55340232221128654848000",
                            "cumulativeInputVolume": "1000000000000000000",
                            "cumulativeVolume": "3000000000"}]}
                    }
                }))
                .unwrap(),
            ),
            _ => Arc::new(
                serde_json::from_value::<BebopState>(json!({
                    "base_token": base, "quote_token": quote,
                    "book": {"base": base.address, "quote": quote.address,
                             "last_update_ts": 1, "bids": levels, "asks": levels},
                    "usd_per_quote_token": 1.0
                }))
                .unwrap(),
            ),
        };
        let component = ProtocolComponent::new(
            Bytes::from([id; 20]),
            provider.to_string(),
            match provider {
                "rfq:native" => "native_relay_pool",
                "rfq:hashflow" => "hashflow_pool",
                "rfq:metric" => "metric_pool",
                _ => "bebop_pool",
            }
            .to_string(),
            Chain::Ethereum,
            vec![base, quote],
            Vec::new(),
            HashMap::new(),
            Bytes::default(),
            NaiveDateTime::default(),
        );
        Book {
            component,
            state,
            updated_at: None,
        }
    }

    fn snapshot(books: Vec<Book>) -> BookSnapshot<tycho_simulation::book::ReceivedAt> {
        let mut result = Books::new();
        result.extend(books);
        BookSnapshot::received_now(result)
    }

    // Original synthetic book. Exercise a priced Hanji fill independently of live depth.
    #[tokio::test]
    async fn hanji_native_fill_survives_the_base_wire() -> Result<()> {
        let base = Chain::Base.native_token();
        let quote = Token::new(&Bytes::from([2u8; 20]), "USDC", 6, 0, &[], Chain::Base, 100);
        let id = Bytes::from([3u8; 20]);
        let state = serde_json::from_value::<hanji::HanjiState>(json!({
            "orderbook": id, "base_token": base, "quote_token": quote,
            "scaling_x": "1000000000000000", "scaling_y": "1", "fee_rate": 0,
            "gas": {"first_level": 120000, "per_further_level": 10000},
            "asks": [], "bids": [{"price": "3000000", "shares": "2000"}]
        }))?;
        let component = ProtocolComponent::new(
            id,
            hanji::PROTOCOL_SYSTEM.to_owned(),
            "hanji_pool".to_owned(),
            Chain::Base,
            vec![base.clone(), quote.clone()],
            Vec::new(),
            HashMap::new(),
            Bytes::default(),
            NaiveDateTime::default(),
        );
        let book = Book {
            component,
            state: Arc::new(state),
            updated_at: None,
        };
        let update = ProviderBooks::default()
            .replace(hanji::PROTOCOL_SYSTEM, Some(snapshot(vec![book])))
            .ok_or_else(|| anyhow!("missing Hanji update"))?;
        let cache = BroadcasterSnapshotCache::new(8453, vec![BroadcasterBackend::PropAmm]);
        let message = cache.apply_update(&update).await?;
        let replay: BroadcasterUpdateMessage =
            serde_json::from_slice(&serde_json::to_vec(&message)?)?;
        let partition = &replay.partitions[0];
        assert_eq!(partition.backend, BroadcasterBackend::PropAmm);
        let fill = partition.new_pairs[0].state.get_amount_out(
            BigUint::from(1_000_000_000_000_000_000u64),
            &base,
            &quote,
        )?;
        assert_eq!(fill.amount, BigUint::from(3_000_000_000u64));
        Ok(())
    }

    #[tokio::test]
    async fn providers_round_trip_through_broadcast_and_keep_exact_quotes() {
        let cache = BroadcasterSnapshotCache::new(
            1,
            vec![BroadcasterBackend::Rfq, BroadcasterBackend::PropAmm],
        );
        let mut providers = ProviderBooks::default();
        let (base, quote) = tokens();
        let amount = BigUint::from(1_000_000_000_000_000_000u64);
        for (provider, id) in [
            ("rfq:bebop", 3),
            ("rfq:native", 4),
            ("rfq:metric", 5),
            ("rfq:hashflow", 6),
        ] {
            let original = book(provider, id);
            let expected = original
                .state
                .get_amount_out(amount.clone(), &base, &quote)
                .unwrap();
            let update = providers
                .replace(provider, Some(snapshot(vec![original])))
                .unwrap();
            let message = cache.apply_update(&update).await.unwrap();
            let wire = serde_json::to_string(&message).unwrap();
            assert!(!wire.contains("client"));
            let replay: BroadcasterUpdateMessage = serde_json::from_str(&wire).unwrap();
            assert_eq!(replay.partitions.len(), 1);
            let partition = &replay.partitions[0];
            assert_eq!(
                Some(partition.backend),
                BroadcasterBackend::for_protocol(provider)
            );
            let entry = &partition.new_pairs[0];
            assert_eq!(entry.component.protocol_system, provider);
            let actual = entry
                .state
                .get_amount_out(amount.clone(), &base, &quote)
                .unwrap();
            assert_eq!(actual.amount, expected.amount);
            assert_eq!(actual.gas, expected.gas);
        }
        let update = providers.replace("rfq:native", None).unwrap();
        let removal = cache.apply_update(&update).await.unwrap();
        let removal: BroadcasterUpdateMessage =
            serde_json::from_slice(&serde_json::to_vec(&removal).unwrap()).unwrap();
        assert_eq!(removal.partitions[0].removed_pairs.len(), 1);
        assert_eq!(
            removal.partitions[0].removed_pairs[0]
                .component
                .protocol_system,
            "rfq:native"
        );
        let exported = cache.export_snapshot(1_000_000).await.unwrap();
        let protocols: Vec<_> = exported
            .payloads
            .iter()
            .filter_map(|payload| match payload {
                BroadcasterPayload::SnapshotChunk(chunk) => Some(chunk),
                _ => None,
            })
            .flat_map(|chunk| &chunk.partitions)
            .flat_map(|partition| &partition.states)
            .map(|entry| entry.component.protocol_system.as_str())
            .collect();
        assert_eq!(protocols.len(), 3);
        assert!(protocols.contains(&"rfq:bebop"));
        assert!(protocols.contains(&"rfq:metric"));
        assert!(protocols.contains(&"rfq:hashflow"));
    }

    #[test]
    fn first_empty_publication_records_the_provider_observation() {
        let mut providers = ProviderBooks::default();
        assert!(providers.replace("rfq:metric", None).is_none());
        let empty = providers
            .replace("rfq:metric", Some(snapshot(vec![])))
            .unwrap();
        assert!(empty.sync_states.contains_key("rfq:metric"));
        assert!(empty.block_number > 0 && empty.states.is_empty());
        let repeated = providers
            .replace("rfq:metric", Some(snapshot(vec![])))
            .unwrap();
        assert!(repeated.sync_states.is_empty());
    }

    #[test]
    fn complete_books_replace_pairs_and_withdrawal_is_idempotent() {
        let mut providers = ProviderBooks::default();
        let initial = providers
            .replace(
                "rfq:native",
                Some(snapshot(vec![book("rfq:native", 3), book("rfq:native", 4)])),
            )
            .unwrap();
        assert_eq!(initial.new_pairs.len(), 2);
        let next = providers
            .replace(
                "rfq:native",
                Some(snapshot(vec![book("rfq:native", 4), book("rfq:native", 5)])),
            )
            .unwrap();
        assert_eq!(next.states.len(), 2);
        assert_eq!(next.new_pairs.len(), 1);
        assert_eq!(next.removed_pairs.len(), 1);
        let empty = providers
            .replace("rfq:native", Some(snapshot(vec![])))
            .unwrap();
        assert_eq!(empty.removed_pairs.len(), 2);
        let heartbeat = providers
            .replace("rfq:native", Some(snapshot(vec![])))
            .unwrap();
        assert!(
            heartbeat.new_pairs.is_empty()
                && heartbeat.states.is_empty()
                && heartbeat.removed_pairs.is_empty()
        );
        assert!(providers.replace("rfq:native", None).is_none());
        let resumed = providers
            .replace("rfq:native", Some(snapshot(vec![book("rfq:native", 4)])))
            .unwrap();
        assert_eq!(resumed.new_pairs.len(), 1);
    }
    #[tokio::test(start_paused = true)]
    async fn terminal_provider_restarts_independently_and_peers_keep_tracking_removals(
    ) -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tycho_simulation::book::BookFeedOutcome;
        let attempts = Arc::new(AtomicUsize::new(0));
        let starts = attempts.clone();
        let mut native = provider_updates("rfq:native", PROVIDER_RESTART_DELAY, move || {
            let id = starts.fetch_add(1, Ordering::SeqCst);
            let mut events = Vec::new();
            if id > 0 {
                events.push(BookFeedEvent::Published(snapshot(vec![book(
                    "rfq:native",
                    3,
                )])));
            }
            events.push(BookFeedEvent::Ended(BookFeedOutcome::RanOut));
            ready(Ok(stream::iter(events)))
        });
        let mut peer = provider_updates("rfq:bebop", PROVIDER_RESTART_DELAY, || {
            ready(Ok(stream::iter([
                BookFeedEvent::Published(snapshot(vec![
                    book("rfq:bebop", 4),
                    book("rfq:bebop", 5),
                ])),
                BookFeedEvent::Published(snapshot(vec![book("rfq:bebop", 5)])),
                BookFeedEvent::Withdrawn,
                BookFeedEvent::Published(snapshot(vec![book("rfq:bebop", 5)])),
            ])))
        });
        assert_eq!(peer.next().await.unwrap().unwrap().new_pairs.len(), 2);
        assert_eq!(native.next().await.unwrap().unwrap().new_pairs.len(), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(native.next().await.unwrap().unwrap().removed_pairs.len(), 1);
        assert_eq!(peer.next().await.unwrap().unwrap().removed_pairs.len(), 1);
        assert_eq!(peer.next().await.unwrap().unwrap().removed_pairs.len(), 1);
        assert_eq!(peer.next().await.unwrap().unwrap().new_pairs.len(), 1);
        assert_eq!(native.next().await.unwrap().unwrap().new_pairs.len(), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        Ok(())
    }

    const TEST_RESTART_DELAY: Duration = Duration::from_millis(20);
    const TEST_TOKEN_TIMEOUT: Duration = Duration::from_millis(100);

    fn bebop_tokens(endpoint: &TokenEndpoint) -> Result<RfqProviderTokens> {
        RfqProviderTokens::new(RfqProviderTokensConfig {
            tokens: Arc::new(TokenStore::local_only(
                HashMap::new(),
                Chain::Base,
                TEST_TOKEN_TIMEOUT,
            )),
            chain: Chain::Base,
            token_refresh_timeout: TEST_TOKEN_TIMEOUT,
            protocols: &[ProtocolKind::Bebop],
            bebop_url: &endpoint.url,
            hashflow_filename: "",
            liquorice_url: None,
            liquorice_user: "",
            liquorice_key: "",
        })
    }

    /// Bebop's real token request in front of a scripted book feed. The feed is
    /// handed out once, on the first start whose token list loads.
    fn bebop_updates(
        tokens: RfqProviderTokens,
        feed: mpsc::UnboundedReceiver<BookFeedEvent>,
    ) -> BoxStream<'static, Result<Update, StreamError>> {
        let feed = Arc::new(std::sync::Mutex::new(Some(feed)));
        provider_updates("rfq:bebop", TEST_RESTART_DELAY, move || {
            let tokens = tokens.clone();
            let feed = Arc::clone(&feed);
            async move {
                let loaded = tokens.for_provider("rfq:bebop").await?;
                let weth = Bytes::from_str(BASE_TOKEN_ADDRESS)?;
                if !loaded.contains_key(&weth) {
                    bail!("the feed must start with the tokens Bebop just listed");
                }
                feed.lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("the scripted Bebop feed was already started"))
            }
        })
    }

    /// Polls the merged providers the way the stream supervisor does and hands
    /// each update to the test.
    fn drive(
        providers: Vec<BoxStream<'static, Result<Update, StreamError>>>,
    ) -> (mpsc::UnboundedReceiver<Update>, tokio::task::JoinHandle<()>) {
        let (updates, received) = mpsc::unbounded();
        let driver = tokio::spawn(async move {
            let mut merged = stream::select_all(providers);
            while let Some(Ok(update)) = merged.next().await {
                if updates.unbounded_send(update).is_err() {
                    return;
                }
            }
        });
        (received, driver)
    }

    async fn next_update(updates: &mut mpsc::UnboundedReceiver<Update>) -> Result<Update> {
        tokio::time::timeout(Duration::from_secs(5), updates.next())
            .await?
            .ok_or_else(|| anyhow!("the provider streams ended"))
    }

    async fn wait_for_requests(endpoint: &TokenEndpoint, at_least: usize) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            while endpoint.requests() < at_least {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(())
    }

    fn pair_ids(pairs: &HashMap<String, ProtocolComponent>) -> Vec<String> {
        let mut ids: Vec<_> = pairs.keys().cloned().collect();
        ids.sort();
        ids
    }

    fn pair_id(id: u8) -> String {
        Bytes::from([id; 20]).to_string()
    }

    #[tokio::test]
    async fn bebop_outage_leaves_peers_publishing_until_bebop_rejoins() -> Result<()> {
        let endpoint = TokenEndpoint::spawn(TokenEndpointReply::Hang).await?;
        let (bebop_feed, bebop_events) = mpsc::unbounded();
        let (native_feed, native_events) = mpsc::unbounded();
        let native_events = Arc::new(std::sync::Mutex::new(Some(native_events)));
        let native = provider_updates("rfq:native", TEST_RESTART_DELAY, move || {
            ready(
                native_events
                    .lock()
                    .unwrap()
                    .take()
                    .ok_or_else(|| anyhow!("the scripted Native feed was already started")),
            )
        });
        let (mut updates, driver) = drive(vec![
            bebop_updates(bebop_tokens(&endpoint)?, bebop_events),
            native,
        ]);

        // Bebop's token request is still pending when Native publishes.
        native_feed.unbounded_send(BookFeedEvent::Published(snapshot(vec![book(
            "rfq:native",
            3,
        )])))?;
        assert_eq!(
            pair_ids(&next_update(&mut updates).await?.new_pairs),
            [pair_id(3)]
        );

        // The pending request times out, then Bebop answers 521 and a broken list.
        endpoint.set_reply(TokenEndpointReply::OriginDown);
        wait_for_requests(&endpoint, 3).await?;
        endpoint.set_reply(TokenEndpointReply::InvalidBody);
        let seen = endpoint.requests();
        wait_for_requests(&endpoint, seen + 2).await?;
        native_feed.unbounded_send(BookFeedEvent::Published(snapshot(vec![
            book("rfq:native", 3),
            book("rfq:native", 7),
        ])))?;
        assert_eq!(
            pair_ids(&next_update(&mut updates).await?.new_pairs),
            [pair_id(7)]
        );

        // The list comes back. Bebop is still absent until its feed publishes.
        endpoint.set_reply(TokenEndpointReply::BaseToken);
        bebop_feed.unbounded_send(BookFeedEvent::Published(snapshot(vec![
            book("rfq:bebop", 4),
            book("rfq:bebop", 5),
        ])))?;
        let joined = next_update(&mut updates).await?;
        assert_eq!(pair_ids(&joined.new_pairs), [pair_id(4), pair_id(5)]);
        assert!(joined.removed_pairs.is_empty());
        let requests_after_start = endpoint.requests();

        bebop_feed.unbounded_send(BookFeedEvent::Withdrawn)?;
        let withdrawn = next_update(&mut updates).await?;
        assert_eq!(pair_ids(&withdrawn.removed_pairs), [pair_id(4), pair_id(5)]);

        // Rejoining publishes the current book only. Pair 4 stays withdrawn.
        bebop_feed.unbounded_send(BookFeedEvent::Published(snapshot(vec![
            book("rfq:bebop", 5),
            book("rfq:bebop", 6),
        ])))?;
        let rejoined = next_update(&mut updates).await?;
        assert_eq!(pair_ids(&rejoined.new_pairs), [pair_id(5), pair_id(6)]);
        assert!(rejoined.removed_pairs.is_empty());

        // Native kept its own pairs through all of it and still withdraws them.
        native_feed.unbounded_send(BookFeedEvent::Withdrawn)?;
        assert_eq!(
            pair_ids(&next_update(&mut updates).await?.removed_pairs),
            [pair_id(3), pair_id(7)]
        );
        assert_eq!(endpoint.requests(), requests_after_start);
        driver.abort();
        Ok(())
    }

    #[tokio::test]
    async fn dropping_the_stream_stops_a_provider_that_is_still_retrying() -> Result<()> {
        let endpoint = TokenEndpoint::spawn(TokenEndpointReply::OriginDown).await?;
        let (_bebop_feed, bebop_events) = mpsc::unbounded();
        let (mut updates, driver) =
            drive(vec![bebop_updates(bebop_tokens(&endpoint)?, bebop_events)]);
        wait_for_requests(&endpoint, 3).await?;

        // The supervisor drops the stream when it replaces it or shuts down.
        driver.abort();
        assert!(driver.await.is_err_and(|error| error.is_cancelled()));
        let requests_when_dropped = endpoint.requests();
        tokio::time::sleep(TEST_RESTART_DELAY * 10).await;

        assert_eq!(endpoint.requests(), requests_when_dropped);
        assert!(updates.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires NATIVE_API_KEY and METRIC_API_KEY; reads live Base books"]
    async fn live_base_native_and_metric_broadcast() -> Result<()> {
        live_book_broadcast(
            Chain::Base,
            &[ProtocolKind::NativeRfq, ProtocolKind::Metric],
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires NATIVE_API_KEY and METRIC_API_KEY; reads live Ethereum books"]
    async fn live_ethereum_native_and_metric_broadcast() -> Result<()> {
        live_book_broadcast(
            Chain::Ethereum,
            &[ProtocolKind::NativeRfq, ProtocolKind::Metric],
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires HASHFLOW_USER and HASHFLOW_KEY; reads live Ethereum books"]
    async fn live_ethereum_hashflow_broadcast() -> Result<()> {
        live_book_broadcast(Chain::Ethereum, &[ProtocolKind::Hashflow]).await
    }

    #[tokio::test]
    #[ignore = "reads live public Euclid books on Ethereum"]
    async fn live_ethereum_euclid_broadcast() -> Result<()> {
        live_book_broadcast(Chain::Ethereum, &[ProtocolKind::Euclid]).await
    }

    #[tokio::test]
    #[ignore = "requires a Base RPC_URL and live on-chain books"]
    async fn live_base_pamm_broadcast() -> Result<()> {
        live_book_broadcast(
            Chain::Base,
            &[
                ProtocolKind::Baibai,
                ProtocolKind::Elfomofi,
                ProtocolKind::Hanji,
                ProtocolKind::Liquidfi,
            ],
        )
        .await
    }

    async fn live_book_broadcast(chain: Chain, protocols: &[ProtocolKind]) -> Result<()> {
        let addresses = match chain {
            Chain::Base => [
                ("0x4200000000000000000000000000000000000006", "WETH", 18),
                ("0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "USDC", 6),
                ("0xcBb7C0000aB88B473b1f5aFd9ef808440eed33Bf", "cbBTC", 8),
            ],
            Chain::Ethereum => [
                ("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2", "WETH", 18),
                ("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", "USDC", 6),
                ("0x2260fac5e5542a773aa44fbcfedf7c193bc2c599", "WBTC", 8),
            ],
            _ => bail!("unsupported test chain"),
        };
        let tokens: HashMap<_, _> = addresses
            .into_iter()
            .map(|(address, symbol, decimals)| {
                let token = Token::new(
                    &Bytes::from_str(address).unwrap(),
                    symbol,
                    decimals,
                    0,
                    &[],
                    chain,
                    100,
                );
                (token.address.clone(), token)
            })
            .collect();
        let store = Arc::new(TokenStore::new(
            tokens,
            String::new(),
            String::new(),
            chain,
            Duration::from_secs(1),
        ));
        let mut stream = build_rfq_stream(
            RfqProviderTokens::new(RfqProviderTokensConfig {
                tokens: store,
                chain,
                token_refresh_timeout: Duration::from_secs(1),
                protocols,
                bebop_url: "",
                hashflow_filename: concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../hashflow_supported_tokens.csv"
                ),
                liquorice_url: None,
                liquorice_user: "",
                liquorice_key: "",
            })?,
            chain,
            protocols,
            RFQConfig {
                rpc_url: std::env::var("RPC_URL").ok(),
                native_key: std::env::var("NATIVE_API_KEY").unwrap_or_default(),
                metric_key: std::env::var("METRIC_API_KEY").unwrap_or_default(),
                // Exercise transport even when the provider currently has little depth.
                min_tvl_usd: 0.0,
                bebop_key: String::new(),
                hashflow_user: std::env::var("HASHFLOW_USER").unwrap_or_default(),
                hashflow_key: std::env::var("HASHFLOW_KEY").unwrap_or_default(),
                liquorice_user: String::new(),
                liquorice_key: String::new(),
            },
        )
        .await?;
        let cache = BroadcasterSnapshotCache::new(
            if chain == Chain::Base { 8453 } else { 1 },
            vec![BroadcasterBackend::Rfq, BroadcasterBackend::PropAmm],
        );
        let mut seen = HashSet::new();
        tokio::time::timeout(Duration::from_secs(45), async {
            while seen.len() < protocols.len() {
                let update = stream
                    .next()
                    .await
                    .ok_or_else(|| anyhow!("RFQ feed ended"))?
                    .map_err(|error| anyhow!("RFQ feed failed: {error}"))?;
                // As in the supervisor, a liveness-only update has no wire payload.
                if crate::stream::broadcaster_update_is_empty(&update) {
                    continue;
                }
                let published = cache.apply_update(&update).await?;
                let replay: BroadcasterUpdateMessage =
                    serde_json::from_slice(&serde_json::to_vec(&published)?)?;
                seen.extend(verify_live_update(replay, &update)?);
            }
            anyhow::Ok(())
        })
        .await??;
        for protocol in protocols {
            assert!(seen.contains(protocol.as_str()), "missing {protocol}");
        }
        Ok(())
    }
    fn verify_live_update(
        replay: BroadcasterUpdateMessage,
        update: &Update,
    ) -> Result<Vec<String>> {
        let mut providers = Vec::new();
        for partition in replay.partitions {
            // All three Hanji books can be empty. In that case require a real,
            // provider-specific observation to survive the wire round-trip.
            if partition.sync_statuses.contains_key(hanji::PROTOCOL_SYSTEM) {
                assert_eq!(partition.backend, BroadcasterBackend::PropAmm);
                assert!(update.sync_states.contains_key(hanji::PROTOCOL_SYSTEM));
                providers.push(hanji::PROTOCOL_SYSTEM.to_string());
                eprintln!("Live broadcast round-trip: pamm:hanji empty book");
            }
            for entry in partition.new_pairs {
                let component = &entry.component;
                assert_eq!(
                    Some(partition.backend),
                    BroadcasterBackend::for_protocol(&component.protocol_system)
                );
                let base = &component.tokens[0];
                let quote = &component.tokens[1];
                let before = update.states[&entry.component_id].spot_price(base, quote)?;
                assert_eq!(entry.state.spot_price(base, quote)?, before);
                assert!(before.is_finite() && before > 0.0);
                providers.push(component.protocol_system.clone());
                eprintln!(
                    "Live broadcast round-trip: {} {} / {}",
                    component.protocol_system, base.symbol, quote.symbol
                );
            }
        }
        Ok(providers)
    }
}
