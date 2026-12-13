use std::{
    collections::HashMap,
    env, fs, io,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{Method, StatusCode, header, uri::Authority},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use rfc_mcp_docker::{
    ProbeResult,
    control::{self, Command, Keys, Link, Outcome, Rejection},
};
use rfc_search::{
    Rg, Search, SearchError,
    draft::{DraftSearch, TOOLS as DRAFT_TOOLS},
};
use rfc_storage::postgres::{
    GenerationSelection, PoolClass, ReadOutcome, ServePool, observe_rights,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, CustomRequest, CustomResult,
        ListToolsResult, PaginatedRequestParams, ProtocolVersion, RequestId, ServerCapabilities,
        ServerConfig, Tool, ToolAnnotations,
    },
    service::RequestContext,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

#[path = "public/client_ip.rs"]
mod client_ip;
#[path = "public/config.rs"]
mod config;
#[path = "public/private_auth.rs"]
mod private_auth;

use client_ip::ClientIp;
use private_auth::{Authentication, ProxyTransport};

const RESOURCE_METADATA: &str = "/.well-known/oauth-protected-resource/mcp";

const RESPONSE_LIMIT: usize = 256 * 1024;
const SEARCH_TAIL_RESERVE: usize = 4096;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const RATE: f64 = 5.0;
const BURST: f64 = 10.0;
const BUCKETS: usize = 4096;
const BUCKET_TTL: Duration = Duration::from_secs(60);
const REQUESTS: usize = 16;
const CONNECTIONS: usize = 128;
static VERSIONS: [ProtocolVersion; 1] = [ProtocolVersion::V_2026_07_28];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolSchema {
    name: String,
    description: String,
    input_schema: Map<String, Value>,
    output_schema: Map<String, Value>,
}

#[derive(Clone)]
struct Mcp {
    search: Arc<Search>,
    rg: Arc<Rg>,
    tools: Arc<Vec<Tool>>,
    drafts: Option<Arc<DraftSearch>>,
}

impl Mcp {
    fn new(
        key: &[u8; 48],
        rg: Arc<Rg>,
        pool: ServePool,
        settings: config::SearchSettings,
        draft: config::DraftSettings,
    ) -> Result<Self, serde_json::Error> {
        let definitions: Vec<ToolSchema> =
            serde_json::from_str(include_str!("../schemas/tools.json"))?;
        let tools = definitions
            .into_iter()
            .filter(|tool| draft.expose || !DRAFT_TOOLS.contains(&tool.name.as_str()))
            .map(|definition| {
                Tool::new(
                    definition.name,
                    definition.description,
                    definition.input_schema,
                )
                .with_raw_output_schema(Arc::new(definition.output_schema))
                .with_annotations(
                    ToolAnnotations::new()
                        .read_only(true)
                        .destructive(false)
                        .idempotent(true)
                        .open_world(false),
                )
            })
            .collect();
        let drafts = draft.expose.then(|| {
            Arc::new(DraftSearch::new(
                key,
                pool.clone(),
                rg.clone(),
                draft.allow_sample,
            ))
        });
        Ok(Self {
            drafts,
            search: Arc::new(Search::with_exact_profile(
                key,
                pool,
                settings.exact_profile,
                !settings.disable_byte_index,
            )),
            rg,
            tools: Arc::new(tools),
        })
    }

    async fn call(
        &self,
        name: &str,
        args: Value,
        id: &RequestId,
        deadline: Instant,
    ) -> Result<Value, SearchError> {
        let fits = |value: &Value| wire_size(id, value) <= RESPONSE_LIMIT;
        match name {
            "rg" => {
                let id = id.clone();
                self.rg
                    .run(
                        &self.search,
                        arguments(args)?,
                        deadline,
                        move |value, reserve| wire_size(&id, value) <= RESPONSE_LIMIT - reserve,
                    )
                    .await
            }
            "list" => self.search.list(arguments(args)?, deadline, fits).await,
            "get" => self.search.get(arguments(args)?, deadline, fits).await,
            "table" => self.search.table(arguments(args)?, deadline, fits).await,
            "search" => {
                let page = self
                    .search
                    .run_with_budget(arguments(args)?, deadline, |page| {
                        wire_size(id, &json!(page)) <= RESPONSE_LIMIT - SEARCH_TAIL_RESERVE
                    })
                    .await?;
                Ok(json!(page))
            }
            name if DRAFT_TOOLS.contains(&name) => {
                let drafts = self.drafts.as_ref().ok_or(SearchError::CorpusNotReady)?;
                drafts.call(name, args, deadline, fits).await
            }
            _ => unreachable!("only implemented tools reach corpus dispatch"),
        }
    }
}

impl ServerHandler for Mcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::V_2026_07_28)
    }

    fn supported_protocol_versions(&self) -> std::borrow::Cow<'static, [ProtocolVersion]> {
        std::borrow::Cow::Borrowed(&VERSIONS)
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools.iter().find(|tool| tool.name == name).cloned()
    }

    async fn on_custom_request(
        &self,
        request: CustomRequest,
        _: RequestContext<RoleServer>,
    ) -> Result<CustomResult, ErrorData> {
        if matches!(
            request.method.as_ref(),
            "server/discover" | "tools/list" | "tools/call"
        ) {
            return Err(ErrorData::invalid_params(
                "Invalid MCP method parameters",
                None,
            ));
        }
        Err(ErrorData::new(
            rmcp::model::ErrorCode::METHOD_NOT_FOUND,
            "Unknown MCP method",
            None,
        ))
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        if request.and_then(|request| request.cursor).is_some() {
            return Err(ErrorData::invalid_params(
                "The tool catalog has no continuation",
                None,
            ));
        }
        let expose_drafts = if let Some(drafts) = &self.drafts {
            drafts
                .available(Instant::now() + Duration::from_secs(1))
                .await
        } else {
            false
        };
        let tools = self
            .tools
            .iter()
            .filter(|tool| expose_drafts || !DRAFT_TOOLS.contains(&tool.name.as_ref()))
            .cloned()
            .collect();
        Ok(ListToolsResult::with_all_items(tools))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if self.get_tool(&request.name).is_none() {
            return Err(ErrorData::invalid_params("Unknown tool", None));
        }
        let args = Value::Object(request.arguments.unwrap_or_default());
        let started = Instant::now();
        let budget = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<RequestBudget>())
            .cloned();
        let deadline = budget.as_ref().map_or_else(
            || started + REQUEST_TIMEOUT,
            |budget| budget.deadline - Duration::from_millis(100),
        );
        let source_url = if matches!(request.name.as_ref(), "get" | "table") {
            args.get("id")
                .and_then(Value::as_i64)
                .filter(|id| (1..=i64::from(i32::MAX)).contains(id))
                .map(|id| format!("https://www.rfc-editor.org/rfc/rfc{id}.txt"))
        } else {
            None
        };
        let resumable = args.get("cursor").is_some();
        let (output, epoch) = tokio::select! {
            () = context.ct.cancelled() => return Err(ErrorData::internal_error("Request cancelled", None)),
            result = timeout_at(deadline, observe_rights(self.call(&request.name, args, &context.id, deadline))) => {
                result.unwrap_or((Err(SearchError::Deadline), None))
            }
        };
        let result = match output {
            Ok(value) if wire_size(&context.id, &value) <= RESPONSE_LIMIT => {
                match (budget.as_ref(), epoch) {
                    (Some(budget), Some(epoch)) => {
                        *budget.rights.lock().expect("response rights") = Some(ResponseRights {
                            epoch,
                            id: context.id.clone(),
                            resumable,
                            source_url,
                        });
                        CallToolResult::structured(value)
                    }
                    _ => tool_error(SearchError::Unavailable, source_url),
                }
            }
            Ok(_) => tool_error(SearchError::ResourceLimit, source_url),
            Err(error) => tool_error(error, source_url),
        };
        if let Some(budget) = budget {
            let data = result.structured_content.as_ref();
            let code = data
                .and_then(|value| value["code"].as_str())
                .unwrap_or("ok");
            let generation = data
                .and_then(|value| value["generation_id"].as_str())
                .unwrap_or("-");
            eprintln!(
                "mcp request={} tool={} outcome={} generation={} elapsed_ms={}",
                budget.serial,
                request.name,
                code,
                generation,
                started.elapsed().as_millis()
            );
        }
        Ok(result.into())
    }
}

fn arguments<T: DeserializeOwned>(value: Value) -> Result<T, SearchError> {
    if value
        .as_object()
        .is_some_and(|args| args.values().any(Value::is_null))
    {
        return Err(SearchError::InvalidArguments);
    }
    serde_json::from_value(value).map_err(|_| SearchError::InvalidArguments)
}

fn wire_size(id: &RequestId, value: &Value) -> usize {
    let result = CallToolResult::structured(value.clone());
    serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"result":result}))
        .map_or(usize::MAX, |body| body.len())
}

fn tool_error(error: SearchError, source_url: Option<String>) -> CallToolResult {
    let mut value = json!({"code":error.code(),"message":error.to_string()});
    match error {
        SearchError::Query(error) => value["span"] = json!([error.span.start, error.span.end]),
        SearchError::AmbiguousSection(ids) => value["candidate_section_ids"] = json!(ids),
        SearchError::SourcePolicyRestricted
        | SearchError::SourceUnavailable
        | SearchError::ResourceLimit
            if source_url.is_some() =>
        {
            value["source_url"] = json!(source_url)
        }
        _ => {}
    }
    CallToolResult::structured_error(value)
}

#[derive(Clone, Copy)]
struct Peer(IpAddr);

#[derive(Clone)]
struct RequestBudget {
    serial: u64,
    deadline: Instant,
    rights: Arc<Mutex<Option<ResponseRights>>>,
}

struct ResponseRights {
    epoch: i64,
    id: RequestId,
    resumable: bool,
    source_url: Option<String>,
}

struct Bucket {
    tokens: f64,
    seen: Instant,
}

struct Admission {
    rg: Arc<Rg>,
    pool: ServePool,
    readiness: Semaphore,
    draft: config::DraftSettings,
    in_flight: Semaphore,
    sources: Mutex<HashMap<IpAddr, Bucket>>,
    client_ip: ClientIp,
    hosts: Vec<Authority>,
    origins: Vec<String>,
    authentication: Option<Authentication>,
    requests: AtomicU64,
    rejected: AtomicU64,
    responses: AtomicU64,
}

impl Admission {
    fn new(
        rg: Arc<Rg>,
        pool: ServePool,
        client_ip: ClientIp,
        hosts: Vec<Authority>,
        origins: Vec<String>,
        draft: config::DraftSettings,
        authentication: Option<Authentication>,
    ) -> Self {
        Self {
            rg,
            pool,
            readiness: Semaphore::new(2),
            draft,
            in_flight: Semaphore::new(REQUESTS),
            sources: Mutex::default(),
            client_ip,
            hosts,
            origins,
            authentication,
            requests: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            responses: AtomicU64::new(0),
        }
    }

    fn endpoint(&self, request: &Request) -> Result<(), StatusCode> {
        let mut origins = request.headers().get_all(header::ORIGIN).iter();
        if let Some(origin) = origins.next()
            && (origins.next().is_some()
                || !self
                    .origins
                    .iter()
                    .any(|allowed| origin.as_bytes() == allowed.as_bytes()))
        {
            return Err(StatusCode::FORBIDDEN);
        }
        let mut hosts = request.headers().get_all(header::HOST).iter();
        let host = hosts
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(authority)
            .ok_or(StatusCode::BAD_REQUEST)?;
        if hosts.next().is_some()
            || request
                .uri()
                .authority()
                .is_some_and(|authority| *authority != host)
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        if self.hosts.iter().any(|allowed| {
            host.host().eq_ignore_ascii_case(allowed.host())
                && (allowed.port().is_none() || allowed.port_u16() == host.port_u16())
        }) {
            return Ok(());
        }
        Err(StatusCode::FORBIDDEN)
    }

    fn take(&self, source: IpAddr, now: Instant) -> bool {
        let mut sources = self.sources.lock().expect("admission table lock");
        if !sources.contains_key(&source) && sources.len() >= BUCKETS {
            sources.retain(|_, bucket| now.duration_since(bucket.seen) < BUCKET_TTL);
            if sources.len() >= BUCKETS {
                return false;
            }
        }
        let bucket = sources.entry(source).or_insert(Bucket {
            tokens: BURST,
            seen: now,
        });
        let elapsed = now.saturating_duration_since(bucket.seen).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * RATE).min(BURST);
        bucket.seen = now;
        if bucket.tokens < 1.0 {
            return false;
        }
        bucket.tokens -= 1.0;
        true
    }

    fn overloaded(&self) -> Response {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "1")]).into_response()
    }
}

async fn admit(
    State(admission): State<Arc<Admission>>,
    mut request: Request,
    next: Next,
) -> Response {
    let serial = admission.requests.fetch_add(1, Ordering::Relaxed) + 1;
    let now = Instant::now();
    if let Err(status) = admission.endpoint(&request) {
        return status.into_response();
    }
    let peer = request
        .extensions()
        .get::<Peer>()
        .expect("listener supplies peer")
        .0;
    let mut credential = None;
    let source = if let Some(authentication) = &admission.authentication {
        let Ok(context) = authentication.context(&request) else {
            return authentication.reject();
        };
        let source = context.source(request.headers());
        credential = Some(context);
        source
    } else {
        admission.client_ip.source(peer, request.headers())
    };
    let source = match source {
        Ok(source) => source,
        Err(status) => return status.into_response(),
    };
    let Ok(_permit) = admission.in_flight.try_acquire() else {
        return admission.overloaded();
    };
    if !admission.take(source, now) {
        return admission.overloaded();
    }
    if let (Some(authentication), Some(context)) = (&admission.authentication, &credential) {
        if request.method() == Method::GET && request.uri().path() == RESOURCE_METADATA {
            return authentication.discovery();
        }
        if !authentication.authorized(context) {
            return authentication.reject();
        }
    }
    let deadline = now + REQUEST_TIMEOUT;
    let rights = Arc::new(Mutex::new(None));
    request.extensions_mut().insert(RequestBudget {
        serial,
        deadline,
        rights: rights.clone(),
    });
    let response = timeout_at(deadline, async {
        let (mut parts, body) = next.run(request).await.into_parts();
        let Ok(body) = to_bytes(body, RESPONSE_LIMIT).await else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        if let (Some(authentication), Some(context)) = (&admission.authentication, &credential)
            && !authentication.authorized(context)
        {
            return authentication.reject();
        }
        parts.headers.insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        );
        parts.headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            header::HeaderValue::from_static("nosniff"),
        );
        eprintln!(
            "mcp request={serial} status={} bytes={} elapsed_ms={}",
            parts.status.as_u16(),
            body.len(),
            now.elapsed().as_millis()
        );
        let rights = rights.lock().expect("response rights").take();
        if let Some(rights) = rights {
            rfc_storage::fixture_boundary("before_policy_response");
            let protocol = parts.headers.get("mcp-protocol-version").cloned();
            let authentication = admission.authentication.clone();
            let response = admission
                .pool
                .authorize_response(rights.epoch, deadline, move || {
                    if let (Some(authentication), Some(context)) = (&authentication, &credential)
                        && !authentication.authorized(context)
                    {
                        return authentication.reject();
                    }
                    Response::from_parts(parts, Body::from(body))
                })
                .await;
            if let Ok(Some(response)) = response {
                return response;
            }
            let error = match response {
                Ok(None) if rights.resumable => SearchError::CursorExpired,
                Ok(None) => SearchError::SourcePolicyRestricted,
                _ => SearchError::Unavailable,
            };
            let mut result = json!(tool_error(error, rights.source_url));
            result["resultType"] = json!("complete");
            let body = json!({"jsonrpc":"2.0", "id":rights.id, "result":result});
            let mut rejection = (
                [
                    (header::CACHE_CONTROL, "no-store"),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ],
                axum::Json(body),
            )
                .into_response();
            if let Some(protocol) = protocol {
                rejection
                    .headers_mut()
                    .insert("mcp-protocol-version", protocol);
            }
            rejection
        } else {
            Response::from_parts(parts, Body::from(body))
        }
    })
    .await
    .unwrap_or_else(|_| StatusCode::GATEWAY_TIMEOUT.into_response());
    admission.responses.fetch_add(1, Ordering::Relaxed);
    response
}

async fn ready(State(state): State<Arc<Admission>>) -> StatusCode {
    if !state.rg.available() {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    let Ok(_permit) = state.readiness.try_acquire() else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    let ready = state
        .pool
        .with_generation(
            PoolClass::Readiness,
            deadline,
            GenerationSelection::Active,
            async |_| Ok(ReadOutcome::Complete(())),
        )
        .await;
    if ready.is_ok() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(state): State<Arc<Admission>>) -> String {
    let mut output = format!(
        "rfc_mcp_requests_total {}\nrfc_mcp_admission_rejected_total {}\nrfc_mcp_responses_total {}\nrfc_mcp_in_flight {}\nrfc_mcp_rg_available {}\n",
        state.requests.load(Ordering::Relaxed),
        state.rejected.load(Ordering::Relaxed),
        state.responses.load(Ordering::Relaxed),
        REQUESTS - state.in_flight.available_permits(),
        u8::from(state.rg.available()),
    );
    use std::fmt::Write;
    let _ = writeln!(
        output,
        "rfc_mcp_draft_exposure_enabled {}",
        u8::from(state.draft.expose)
    );
    if !state.draft.expose {
        let _ = writeln!(output, "rfc_mcp_draft_public_ready 0");
    } else if let Ok(ready) = state
        .pool
        .draft_available(
            Instant::now() + Duration::from_millis(250),
            state.draft.allow_sample,
        )
        .await
    {
        let _ = writeln!(output, "rfc_mcp_draft_public_ready {}", u8::from(ready));
    }
    state.pool.metrics(&mut output);
    output
}

fn setting(name: &str, default: &str) -> io::Result<String> {
    match env::var(name) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok(default.into()),
        Err(_) => Err(invalid(name)),
    }
}

fn invalid(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("invalid {name}"))
}

fn authority(value: &str) -> Option<Authority> {
    if value.contains(['@', '*']) {
        return None;
    }
    let authority = value.parse::<Authority>().ok()?;
    let host = authority.host();
    if host.is_empty() || (value != host && authority.port_u16().is_none()) {
        return None;
    }
    Some(authority)
}

fn settings(name: &str) -> io::Result<Vec<String>> {
    let value = setting(name, "")?;
    if value.is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(|item| {
            let item = item.trim();
            if item.is_empty() {
                Err(invalid(name))
            } else {
                Ok(item.into())
            }
        })
        .collect()
}

pub fn check_private_ingress() -> ProbeResult {
    Authentication::load(config::private_auth_settings()?)?;
    println!("Private ingress configuration verified");
    Ok(())
}

pub fn serving_mode() -> io::Result<rfc_core::ServingMode> {
    config::load()?.0.mode()
}

pub async fn refresh_oidc_keys() -> ProbeResult {
    private_auth::refresh_oidc_keys(config::private_auth_settings()?).await?;
    println!("Private OIDC key snapshot refreshed");
    Ok(())
}

#[cfg(feature = "phase16-fixtures")]
pub async fn ingress_fixture() -> ProbeResult {
    let authentication = Authentication::load(config::private_auth_settings()?)?;
    let router = super::mcp::ingress_fixture_router(settings("RFC_MCP_HOSTS")?)
        .route(RESOURCE_METADATA, get(|| async { StatusCode::NOT_FOUND }))
        .route_layer(middleware::from_fn_with_state(
            authentication.clone(),
            async |State(auth): State<Authentication>, request: Request, next: Next| {
                let Ok(context) = auth.context(&request) else {
                    return auth.reject();
                };
                if request.method() == Method::GET && request.uri().path() == RESOURCE_METADATA {
                    return auth.discovery();
                }
                if !auth.authorized(&context) {
                    return auth.reject();
                }
                next.run(request).await
            },
        ));
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    println!("{}", listener.local_addr()?.port());
    let (_stop, stopped) = watch::channel(false);
    serve_http(listener, router, true, stopped, Some(authentication.proxy)).await?;
    Ok(())
}

pub async fn run() -> ProbeResult {
    let public_addr: SocketAddr = setting("RFC_MCP_BIND", "127.0.0.1:8780")?
        .parse()
        .map_err(|_| invalid("RFC_MCP_BIND"))?;
    let admin_addr: SocketAddr = setting("RFC_MCP_ADMIN_BIND", "127.0.0.1:8781")?
        .parse()
        .map_err(|_| invalid("RFC_MCP_ADMIN_BIND"))?;
    if !admin_addr.ip().is_loopback() {
        return Err(invalid("RFC_MCP_ADMIN_BIND (loopback required)").into());
    }
    let hosts = settings("RFC_MCP_HOSTS")?;
    let allowed = hosts
        .iter()
        .map(|host| authority(host))
        .collect::<Option<Vec<_>>>()
        .filter(|hosts| !hosts.is_empty())
        .ok_or_else(|| invalid("RFC_MCP_HOSTS"))?;
    let origins = settings("RFC_MCP_ORIGINS")?;
    for origin in &origins {
        let url = reqwest::Url::parse(origin).map_err(|_| invalid("RFC_MCP_ORIGINS"))?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || url.origin().ascii_serialization() != *origin
        {
            return Err(invalid("RFC_MCP_ORIGINS").into());
        }
    }
    let proxies = settings("RFC_MCP_TRUSTED_PROXIES")?
        .iter()
        .map(|proxy| {
            proxy
                .parse::<IpAddr>()
                .map(|ip| ip.to_canonical())
                .map_err(|_| invalid("RFC_MCP_TRUSTED_PROXIES"))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let (mut settings, pool_config) = config::load()?;
    let mode = settings.mode()?;
    if mode == rfc_core::ServingMode::Private {
        if !proxies.is_empty() {
            return Err(
                invalid("Private Serve configures proxy trust in private_auth.proxy").into(),
            );
        }
        // Reject a mismatched role or schema before binding ingress.
        rfc_storage::postgres::Reader::connect_mode(mode).await?;
    }
    if env::var_os("RFC_MIRROR_LAYOUT").is_some() || mode == rfc_core::ServingMode::Private {
        rfc_storage::blob::BlobReader::open_serve(&rfc_storage::postgres::mirror_root(), mode)?;
    }
    let authentication = settings
        .private_auth
        .take()
        .map(Authentication::load)
        .transpose()?;
    let search_settings = settings.search;
    let draft = settings.draft;
    let client_ip = ClientIp::load(proxies, settings)?;
    let notification_link = match mode {
        rfc_core::ServingMode::Public => Link::SyncServe,
        rfc_core::ServingMode::Private => Link::SyncPrivateServe,
    };
    let key_path = setting("RFC_MCP_CURSOR_KEY_FILE", "/run/secrets/rfc_cursor_key")?;
    let key: [u8; 48] = fs::read(key_path)
        .map_err(|_| invalid("RFC_MCP_CURSOR_KEY_FILE"))?
        .try_into()
        .map_err(|_| invalid("RFC_MCP_CURSOR_KEY_FILE (48 raw bytes required)"))?;
    let notification = match std::env::var("RFC_SERVE_NOTIFY_BIND") {
        Ok(bind) => {
            let keys = Keys::load(notification_link)?;
            if keys.contains(&key) {
                return Err(invalid("notification key overlaps the cursor key").into());
            }
            Some((TcpListener::bind(control::address(&bind)?).await?, keys))
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let pub_listener = TcpListener::bind(public_addr).await?;
    let admin_listener = TcpListener::bind(admin_addr).await?;
    eprintln!("RFC MCP listening on {}", pub_listener.local_addr()?);
    let key = mode.cursor_key(key);
    let pool = ServePool::for_mode(pool_config, notification.is_some(), mode)?;
    if draft.expose && pool.public_capacity() < 2 {
        return Err(invalid("Draft exposure requires at least two public database slots").into());
    }
    let rg = Arc::new(Rg::initialize().await);
    let admission = Arc::new(Admission::new(
        rg.clone(),
        pool.clone(),
        client_ip,
        allowed,
        origins.clone(),
        draft,
        authentication.clone(),
    ));
    let mut public = super::mcp::transport(
        Mcp::new(&key, rg.clone(), pool.clone(), search_settings, draft)?,
        Some(hosts),
        origins,
    );
    if authentication.is_some() {
        public = public.route(RESOURCE_METADATA, get(|| async { StatusCode::NOT_FOUND }));
    }
    let public = public.route_layer(middleware::from_fn_with_state(admission.clone(), admit));
    let admin = Router::new()
        .route("/live", get(|| async { StatusCode::OK }))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .with_state(admission);
    let (stop, stopped) = watch::channel(false);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let result = {
        let services = async {
            tokio::try_join!(
                async {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                        serve_http(
                            pub_listener,
                            public,
                            true,
                            stopped.clone(),
                            authentication.map(|auth| auth.proxy),
                        )
                        .await?,
                    )
                },
                async {
                    Ok(serve_http(admin_listener, admin, false, stopped.clone(), None).await?)
                },
                async {
                    if let Some((listener, keys)) = notification {
                        let pool = pool.clone();
                        control::serve_until(
                            listener,
                            notification_link,
                            keys,
                            stopped.clone(),
                            move |command, deadline| {
                                notify(pool.clone(), command, deadline - Duration::from_millis(100))
                            },
                        )
                        .await
                    } else {
                        Ok(())
                    }
                },
            )?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        };
        tokio::pin!(services);
        tokio::select! {
            result = &mut services => result,
            _ = async { tokio::select! { _ = terminate.recv() => (), _ = interrupt.recv() => (), } } => {
                pool.stop_warming();
                stop.send_replace(true);
                timeout(DRAIN_TIMEOUT, &mut services).await.unwrap_or(Ok(()))
            }
        }
    };
    let (_, reaped) = tokio::join!(pool.shutdown(), timeout(Duration::from_secs(2), rg.reap()));
    if reaped.is_err() {
        return Err("Serve worker shutdown deadline elapsed".into());
    }
    result
}

async fn notify(
    pool: ServePool,
    command: Command,
    deadline: Instant,
) -> Result<Outcome, Rejection> {
    let event = match command {
        Command::Generation(event) => event,
        Command::DraftGeneration(event, _) => {
            let action = if event.rollback {
                "rollback"
            } else {
                "publish"
            };
            let identity = event.digest().map_err(|_| Rejection::Conflict)?;
            return match pool
                .observe_draft_publication(
                    deadline,
                    event.publication_sequence,
                    event.generation_id,
                    &identity,
                    action,
                )
                .await
                .map_err(|_| Rejection::Unavailable)?
                .as_str()
            {
                "observed" => Ok(Outcome::Observed),
                "superseded" => Ok(Outcome::Superseded),
                _ => Err(Rejection::Conflict),
            };
        }
        Command::PrivatePublication(event, _) => {
            let digest = event.digest().map_err(|_| Rejection::Conflict)?;
            return match pool
                .observe_private_publication(
                    deadline,
                    (
                        event.corpus.as_str(),
                        event.publication_sequence,
                        event.generation_id,
                    ),
                    &digest,
                    event.action(),
                )
                .await
                .map_err(|_| Rejection::Unavailable)?
                .as_str()
            {
                "observed" => Ok(Outcome::Observed),
                "superseded" => Ok(Outcome::Superseded),
                _ => Err(Rejection::Conflict),
            };
        }
        _ => return Err(Rejection::Conflict),
    };
    let (active, sequence) = pool
        .active(deadline)
        .await
        .map_err(|_| Rejection::Unavailable)?;
    if sequence > event.publication_sequence {
        return Ok(Outcome::Superseded);
    }
    if sequence != event.publication_sequence
        || active.map(|id| id.get()) != u64::try_from(event.generation_id).ok()
    {
        return Err(Rejection::Conflict);
    }
    Ok(Outcome::Observed)
}

async fn serve_http(
    listener: TcpListener,
    router: Router,
    public: bool,
    mut stop: watch::Receiver<bool>,
    transport: Option<ProxyTransport>,
) -> io::Result<()> {
    let connections = Arc::new(Semaphore::new(CONNECTIONS));
    let mut requests = JoinSet::new();
    loop {
        let (stream, peer) = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => break,
            Some(_) = requests.join_next(), if !requests.is_empty() => continue,
            accepted = listener.accept() => accepted?,
        };
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let peer = peer.ip().to_canonical();
        let router = router.clone().layer(Extension(Peer(peer)));
        let stopping = stop.clone();
        let transport = transport.clone();
        requests.spawn(async move {
            let _permit = permit;
            match &transport {
                Some(transport @ ProxyTransport::Mtls { acceptor, .. }) => {
                    let Ok(Ok(stream)) = timeout(HEADER_TIMEOUT, acceptor.accept(stream)).await
                    else {
                        return;
                    };
                    let certificate =
                        ProxyTransport::proxy_certificate(stream.get_ref().1.peer_certificates());
                    if let Some(certificate) = certificate
                        && transport.trusts(peer, Some(certificate))
                    {
                        let router = router.layer(Extension(certificate));
                        serve_connection(stream, router, public, stopping).await;
                    }
                }
                Some(transport) if !transport.trusts(peer, None) => (),
                _ => serve_connection(stream, router, public, stopping).await,
            }
        });
    }
    drop(listener);
    while requests.join_next().await.is_some() {}
    Ok(())
}

async fn serve_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin,
    router: Router,
    public: bool,
    mut stopping: watch::Receiver<bool>,
) {
    let service = TowerToHyperService::new(router);
    let mut builder = http1::Builder::new();
    if public {
        builder
            .timer(TokioTimer::new())
            .header_read_timeout(HEADER_TIMEOUT)
            .max_buf_size(32 * 1024);
    }
    let connection = builder.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        biased;
        _ = async { let _ = stopping.wait_for(|stopped| *stopped).await; } => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        _ = &mut connection => (),
    }
}
