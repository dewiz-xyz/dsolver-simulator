use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use anyhow::{anyhow, bail};
use reqwest::Client;
use simulator_core::models::protocol::ProtocolKind;
use tracing::info;
use tycho_simulation::tycho_common::{
    models::{token::Token, Chain},
    Bytes,
};

use crate::models::rfq::bebop::BebopResponse;
use crate::models::rfq::hashflow::read_hashflow_csv;
use crate::models::rfq::liquorice::TokenLiquorice;
use crate::models::tokens::TokenStore;

pub struct RfqProviderTokensConfig<'a> {
    pub tokens: Arc<TokenStore>,
    pub chain: Chain,
    pub token_refresh_timeout: Duration,
    pub protocols: &'a [ProtocolKind],
    pub bebop_url: &'a str,
    pub hashflow_filename: &'a str,
    pub liquorice_url: Option<&'a str>,
    pub liquorice_user: &'a str,
    pub liquorice_key: &'a str,
}

/// The tokens each direct RFQ provider may quote.
///
/// Bebop and Liquorice publish their token list over HTTP. That request runs when
/// the provider's feed starts, never at process startup, so a provider that is down
/// only delays itself.
#[derive(Clone)]
pub struct RfqProviderTokens {
    tokens: Arc<TokenStore>,
    hashflow: Arc<HashMap<Bytes, Token>>,
    chain: Chain,
    client: Client,
    request_timeout: Duration,
    bebop_url: String,
    liquorice: Option<LiquoriceTokenSource>,
}

#[derive(Clone)]
struct LiquoriceTokenSource {
    url: String,
    solver: String,
    authorization: String,
}

impl RfqProviderTokens {
    /// Checks local configuration only. No provider is contacted here.
    pub fn new(config: RfqProviderTokensConfig<'_>) -> anyhow::Result<Self> {
        let hashflow = if config.protocols.contains(&ProtocolKind::Hashflow) {
            let tokens = read_hashflow_csv(config.hashflow_filename, config.chain)
                .map_err(|error| anyhow!("Failed to read hashflow CSV: {}", error))?;
            info!("all_hashflow_tokens: {:?}", tokens);
            tokens
        } else {
            HashMap::new()
        };
        let liquorice = if config.protocols.contains(&ProtocolKind::Liquorice) {
            let url = config.liquorice_url.ok_or_else(|| {
                anyhow!(
                    "Liquorice RFQ enabled for {} without liquorice_url",
                    config.chain
                )
            })?;
            Some(LiquoriceTokenSource {
                url: url.to_owned(),
                solver: config.liquorice_user.to_owned(),
                authorization: config.liquorice_key.to_owned(),
            })
        } else {
            None
        };

        Ok(Self {
            tokens: config.tokens,
            hashflow: Arc::new(hashflow),
            chain: config.chain,
            client: build_rfq_token_client(config.token_refresh_timeout)?,
            request_timeout: config.token_refresh_timeout,
            bebop_url: config.bebop_url.to_owned(),
            liquorice,
        })
    }

    /// The Tycho token set, shared by the providers without a list of their own.
    pub async fn tycho(&self) -> HashMap<Bytes, Token> {
        self.tokens.snapshot().await
    }

    /// Resolves the tokens for one feed start. An error means the provider is
    /// unavailable for this attempt; the next attempt requests the list again.
    pub async fn for_provider(&self, protocol: &str) -> anyhow::Result<HashMap<Bytes, Token>> {
        match protocol {
            "rfq:bebop" => {
                let tokens = load_bebop_tokens(
                    &self.client,
                    &self.bebop_url,
                    self.chain,
                    self.request_timeout,
                )
                .await?;
                info!(tokens = tokens.len(), "Loaded Bebop RFQ tokens");
                Ok(tokens)
            }
            "rfq:liquorice" => {
                let Some(source) = &self.liquorice else {
                    bail!(
                        "Liquorice RFQ started for {} without liquorice_url",
                        self.chain
                    );
                };
                let tokens =
                    load_liquorice_tokens(&self.client, source, self.chain, self.request_timeout)
                        .await?;
                info!(tokens = tokens.len(), "Loaded Liquorice RFQ tokens");
                Ok(tokens)
            }
            "rfq:hashflow" => Ok(self.hashflow.as_ref().clone()),
            tycho_simulation::pamm::protocols::hanji::PROTOCOL_SYSTEM => {
                // Hanji publishes the native ETH side even where the CLOB names WETH.
                let mut tokens = self.tycho().await;
                let native = self.chain.native_token();
                tokens.entry(native.address.clone()).or_insert(native);
                Ok(tokens)
            }
            "rfq:native"
            | "rfq:metric"
            | "rfq:euclid"
            | tycho_simulation::pamm::protocols::baibai::PROTOCOL_SYSTEM
            | tycho_simulation::pamm::protocols::elfomofi::PROTOCOL_SYSTEM
            | tycho_simulation::pamm::protocols::liquidfi::PROTOCOL_SYSTEM => {
                Ok(self.tycho().await)
            }
            other => bail!("Unknown RFQ protocol in chain profile: {other}"),
        }
    }
}

fn build_rfq_token_client(request_timeout: Duration) -> anyhow::Result<Client> {
    Client::builder()
        .connect_timeout(request_timeout)
        .timeout(request_timeout)
        .build()
        .map_err(|error| anyhow!("Failed to build RFQ token HTTP client: {}", error))
}

async fn load_bebop_tokens(
    client: &Client,
    bebop_url: &str,
    chain: Chain,
    request_timeout: Duration,
) -> anyhow::Result<HashMap<Bytes, Token>> {
    let response: BebopResponse =
        run_rfq_token_request("Bebop", bebop_url, request_timeout, async {
            client
                .get(bebop_url)
                .query(&[
                    ("active_only", "true"),
                    ("gasless", "false"),
                    ("expiry_type", "standard"),
                ])
                .header("accept", "application/json")
                .timeout(request_timeout)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        })
        .await?;

    response
        .tokens
        .into_values()
        .filter_map(|token| match token.to_tycho_token(chain) {
            Ok(Some(new)) => Some(Ok((new.address.clone(), new))),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<Result<_, _>>()
        .map_err(|error| anyhow!("Failed to parse Bebop token: {}", error))
}

async fn load_liquorice_tokens(
    client: &Client,
    source: &LiquoriceTokenSource,
    chain: Chain,
    request_timeout: Duration,
) -> anyhow::Result<HashMap<Bytes, Token>> {
    let chain_id = chain.id().to_string();
    let response: Vec<TokenLiquorice> =
        run_rfq_token_request("Liquorice", &source.url, request_timeout, async {
            client
                .get(&source.url)
                .query(&[("chainId", chain_id)])
                .header("accept", "application/json")
                .header("solver", &source.solver)
                .header("authorization", &source.authorization)
                .timeout(request_timeout)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        })
        .await?;

    response
        .into_iter()
        .map(|token| {
            token
                .to_tycho_token(chain)
                .map(|new| (new.address.clone(), new))
        })
        .collect::<Result<_, _>>()
        .map_err(|error| anyhow!("Failed to parse Liquorice token: {}", error))
}

async fn run_rfq_token_request<T, F>(
    provider: &str,
    url: &str,
    request_timeout: Duration,
    request: F,
) -> anyhow::Result<T>
where
    F: Future<Output = Result<T, reqwest::Error>>,
{
    tokio::pin!(request);
    tokio::select! {
        result = &mut request => {
            result.map_err(|error| rfq_token_request_error(provider, url, request_timeout, error))
        }
        () = tokio::time::sleep(request_timeout) => {
            Err(rfq_token_request_timeout(provider, url, request_timeout))
        }
    }
}

fn rfq_token_request_timeout(provider: &str, url: &str, timeout: Duration) -> anyhow::Error {
    anyhow!(
        "{} RFQ token request to {} timed out after {} ms",
        provider,
        url,
        timeout.as_millis()
    )
}

/// Keeps an upstream outage apart from a response we could not read, so the log
/// says which one took the provider out.
fn rfq_token_request_error(
    provider: &str,
    url: &str,
    timeout: Duration,
    error: reqwest::Error,
) -> anyhow::Error {
    if error.is_timeout() {
        rfq_token_request_timeout(provider, url, timeout)
    } else if let Some(status) = error.status() {
        anyhow!(
            "{provider} RFQ token request to {url} returned HTTP {}",
            status.as_u16()
        )
    } else if error.is_decode() {
        anyhow!("{provider} RFQ token request to {url} returned an invalid token list: {error}")
    } else {
        anyhow!("{provider} RFQ token request to {url} failed: {error}")
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, PoisonError,
    };

    use anyhow::Result;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
    };

    /// What the token endpoint does with the next request.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum TokenEndpointReply {
        /// Accepts the request and never answers.
        Hang,
        /// HTTP 521 with the JSON body Bebop's edge returns while its origin is down.
        OriginDown,
        /// HTTP 200 with a body that is not a token list.
        InvalidBody,
        /// HTTP 200 with a list holding one Base token.
        BaseToken,
    }

    pub(crate) const BASE_TOKEN_ADDRESS: &str = "0x4200000000000000000000000000000000000006";

    pub(crate) struct TokenEndpoint {
        pub(crate) url: String,
        reply: Arc<Mutex<TokenEndpointReply>>,
        requests: Arc<AtomicUsize>,
        server: JoinHandle<()>,
    }

    impl TokenEndpoint {
        pub(crate) async fn spawn(reply: TokenEndpointReply) -> Result<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/tokens", listener.local_addr()?);
            let reply = Arc::new(Mutex::new(reply));
            let requests = Arc::new(AtomicUsize::new(0));
            let (current, seen) = (Arc::clone(&reply), Arc::clone(&requests));
            let server = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let reply = *current.lock().unwrap_or_else(PoisonError::into_inner);
                    seen.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(answer(socket, reply));
                }
            });
            Ok(Self {
                url,
                reply,
                requests,
                server,
            })
        }

        pub(crate) fn set_reply(&self, reply: TokenEndpointReply) {
            *self.reply.lock().unwrap_or_else(PoisonError::into_inner) = reply;
        }

        pub(crate) fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
    }

    async fn answer(mut socket: TcpStream, reply: TokenEndpointReply) {
        let mut request = [0u8; 2048];
        let _ = socket.read(&mut request).await;
        let Some((status, body)) = response_for(reply) else {
            // Hold the connection open so the client sees a request that never completes.
            std::future::pending::<()>().await;
            return;
        };
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = socket.write_all(response.as_bytes()).await;
        let _ = socket.shutdown().await;
    }

    impl Drop for TokenEndpoint {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    fn response_for(reply: TokenEndpointReply) -> Option<(&'static str, String)> {
        match reply {
            TokenEndpointReply::Hang => None,
            TokenEndpointReply::OriginDown => Some((
                "521 Origin Down",
                r#"{"error":"service temporarily unavailable","status_code":521}"#.to_owned(),
            )),
            TokenEndpointReply::InvalidBody => {
                Some(("200 OK", r#"{"unexpected":"document"}"#.to_owned()))
            }
            TokenEndpointReply::BaseToken => Some((
                "200 OK",
                format!(
                    r#"{{"tokens":{{"WETH":{{"name":"Wrapped Ether","ticker":"WETH","availability":{{"isAvailable":true,"canBuy":true,"canSell":true}},"cid":"weth","tags":[],"iconUrl":"","chainInfo":[{{"chainId":8453,"contractAddress":"{BASE_TOKEN_ADDRESS}","decimals":18}}]}}}}}}"#
                ),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use anyhow::Result;

    use super::{
        test_support::{TokenEndpoint, TokenEndpointReply, BASE_TOKEN_ADDRESS},
        *,
    };

    fn provider_tokens(bebop_url: &str, request_timeout: Duration) -> Result<RfqProviderTokens> {
        RfqProviderTokens::new(RfqProviderTokensConfig {
            tokens: Arc::new(TokenStore::local_only(
                HashMap::new(),
                Chain::Base,
                request_timeout,
            )),
            chain: Chain::Base,
            token_refresh_timeout: request_timeout,
            protocols: &[ProtocolKind::Bebop],
            bebop_url,
            hashflow_filename: "",
            liquorice_url: None,
            liquorice_user: "",
            liquorice_key: "",
        })
    }

    #[tokio::test]
    async fn hanji_gets_native_eth_without_mutating_the_shared_token_set() -> Result<()> {
        let tokens = provider_tokens("", Duration::from_secs(1))?;
        let native = Chain::Base.native_token();
        let served = tokens.for_provider("pamm:hanji").await?;
        assert_eq!(served.get(&native.address), Some(&native));
        assert!(!tokens.tycho().await.contains_key(&native.address));
        Ok(())
    }

    async fn bebop_error(reply: TokenEndpointReply) -> Result<String> {
        let endpoint = TokenEndpoint::spawn(reply).await?;
        let tokens = provider_tokens(&endpoint.url, Duration::from_millis(200))?;
        let Err(error) = tokens.for_provider("rfq:bebop").await else {
            bail!("{reply:?} should leave Bebop unavailable");
        };
        Ok(error.to_string())
    }

    #[tokio::test]
    async fn bebop_token_failures_name_what_went_wrong() -> Result<()> {
        let origin_down = bebop_error(TokenEndpointReply::OriginDown).await?;
        assert!(origin_down.contains("returned HTTP 521"), "{origin_down}");

        let invalid = bebop_error(TokenEndpointReply::InvalidBody).await?;
        assert!(
            invalid.contains("returned an invalid token list"),
            "{invalid}"
        );

        let hung = bebop_error(TokenEndpointReply::Hang).await?;
        assert!(hung.contains("timed out after 200 ms"), "{hung}");
        Ok(())
    }

    #[tokio::test]
    async fn bebop_tokens_are_requested_again_after_a_failure() -> Result<()> {
        let endpoint = TokenEndpoint::spawn(TokenEndpointReply::OriginDown).await?;
        let tokens = provider_tokens(&endpoint.url, Duration::from_secs(2))?;
        assert!(tokens.for_provider("rfq:bebop").await.is_err());

        endpoint.set_reply(TokenEndpointReply::BaseToken);
        let loaded = tokens.for_provider("rfq:bebop").await?;

        assert_eq!(endpoint.requests(), 2);
        assert_eq!(loaded.len(), 1);
        assert!(loaded.contains_key(&Bytes::from_str(BASE_TOKEN_ADDRESS)?));
        Ok(())
    }
}
