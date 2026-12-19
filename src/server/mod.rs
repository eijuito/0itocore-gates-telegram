use crate::contracts::{
    AllowlistEntry, InboundRoute, OutboundChannel, SaveTokenRequest, SendMessageRequest,
};
use crate::store::TelegramStore;
use crate::telegram::{flush_outbound_once, prepare_and_enqueue_send, TokenVault};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde_json::json;
use std::sync::Arc;

const INDEX_HTML: &str = include_str!("../ui/index.html");
const DOCS_MD: &str = include_str!("../../README.md");
const SKILL_MD: &str = include_str!("../../SKILL.md");

pub struct AppState {
    pub store: TelegramStore,
    pub tokens: TokenVault,
    pub http: reqwest::Client,
    pub telegram_api_base: String,
    pub nexus_url: Option<String>,
    pub service_id: String,
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(ui_handler))
        .route("/health", get(health_handler))
        .route("/docs", get(docs_handler))
        .route("/skill.md", get(skill_handler))
        // API Genérica de Envio
        .route("/api/v1/send", post(send_message_handler))
        // Gestão Declarativa (Web UI / Admin)
        .route("/api/v1/admin/token", post(save_token_handler))
        .route(
            "/api/v1/admin/channels",
            get(list_channels_handler).post(upsert_channel_handler),
        )
        .route("/api/v1/admin/channels/:channel", delete(delete_channel_handler))
        .route(
            "/api/v1/admin/allowlist",
            get(list_allowlist_handler).post(upsert_allowlist_handler),
        )
        .route(
            "/api/v1/admin/allowlist/:entity_id",
            delete(delete_allowlist_handler),
        )
        .route(
            "/api/v1/admin/routes",
            get(list_routes_handler).post(upsert_route_handler),
        )
        .route("/api/v1/admin/routes/:route_id", delete(delete_route_handler))
        .with_state(state)
}

async fn ui_handler() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn docs_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        [("Content-Type", "text/markdown; charset=utf-8")],
        DOCS_MD,
    )
}

async fn skill_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        [("Content-Type", "text/markdown; charset=utf-8")],
        SKILL_MD,
    )
}

async fn fetch_and_cache_bot_identity(state: &AppState, bot_token: &str) {
    let url = format!(
        "{}/bot{}/getMe",
        state.telegram_api_base.trim_end_matches('/'),
        bot_token
    );
    if let Ok(resp) = state
        .http
        .get(&url)
        .timeout(std::time::Duration::from_secs(4))
        .send()
        .await
    {
        if resp.status().is_success() {
            if let Ok(body) = resp.json::<serde_json::Value>().await {
                if let Some(first_name) = body.pointer("/result/first_name").and_then(|v| v.as_str()) {
                    let _ = state.store.set_kv("telegram_bot_name", first_name);
                }
                if let Some(username) = body.pointer("/result/username").and_then(|v| v.as_str()) {
                    let _ = state.store.set_kv("telegram_bot_username", username);
                }
            }
        }
    }
}

async fn health_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let token_opt = state.tokens.get_token(&state.http).await;
    let has_token = token_opt.is_some();
    if let Some(ref tok) = token_opt {
        if state.store.get_kv("telegram_bot_name").is_none() {
            fetch_and_cache_bot_identity(&state, tok).await;
        }
    }
    let bot_custom_name = state.store.get_kv("bot_custom_name");
    let telegram_bot_name = state.store.get_kv("telegram_bot_name");
    let telegram_bot_username = state.store.get_kv("telegram_bot_username");
    let effective_bot_name = bot_custom_name.clone().or_else(|| telegram_bot_name.clone());
    Json(json!({
        "status": "ok",
        "service": "0itocore-gates-telegram",
        "service_id": state.service_id,
        "version": env!("CARGO_PKG_VERSION"),
        "token_configured": has_token,
        "token_backend": state.tokens.backend_name(),
        "bot_name": effective_bot_name,
        "bot_custom_name": bot_custom_name,
        "telegram_bot_name": telegram_bot_name,
        "telegram_bot_username": telegram_bot_username,
        "pending_outbound": state.store.count_pending_outbound(),
        "nexus_url": state.nexus_url,
        "skill_url": "/skill.md",
        "docs_url": "/docs",
        "repository": "https://github.com/eijuito/0itocore-gates-telegram"
    }))
}

async fn send_message_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SendMessageRequest>,
) -> impl IntoResponse {
    match prepare_and_enqueue_send(&state.store, req) {
        Ok((queue_id, callback_keys)) => {
            // Tenta envio imediato; se offline/sem token, fica na fila durável SQLite para retry
            let mut sent_now = false;
            if let Some(tok) = state.tokens.get_token(&state.http).await {
                if let Ok(n) = flush_outbound_once(&state.store, &state.http, &state.telegram_api_base, &tok).await {
                    sent_now = n > 0;
                }
            }
            (
                StatusCode::ACCEPTED,
                Json(json!({
                    "status": if sent_now { "sent" } else { "queued" },
                    "queue_id": queue_id,
                    "callback_keys": callback_keys
                })),
            )
        }
        Err((code, msg)) => {
            let st = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (st, Json(json!({ "error": msg })))
        }
    }
}

async fn save_token_handler(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SaveTokenRequest>,
) -> impl IntoResponse {
    let tok_trimmed = req.bot_token.trim();
    if let Some(ref name) = req.bot_name {
        if let Err(e) = state.store.set_kv("bot_custom_name", name) {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e })));
        }
    }
    if tok_trimmed.is_empty() {
        // Permite salvar apenas o nome do bot se o token já estiver configurado
        if req.bot_name.is_some() && state.tokens.get_token(&state.http).await.is_some() {
            return (
                StatusCode::OK,
                Json(json!({
                    "status": "saved",
                    "backend": state.tokens.backend_name(),
                    "bot_name": state.store.get_kv("bot_custom_name").or_else(|| state.store.get_kv("telegram_bot_name"))
                })),
            );
        }
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "bot_token não pode ser vazio" })),
        );
    }
    match state.tokens.save_token(&state.http, tok_trimmed).await {
        Ok(()) => {
            fetch_and_cache_bot_identity(&state, tok_trimmed).await;
            (
                StatusCode::OK,
                Json(json!({
                    "status": "saved",
                    "backend": state.tokens.backend_name(),
                    "bot_name": state.store.get_kv("bot_custom_name").or_else(|| state.store.get_kv("telegram_bot_name")),
                    "telegram_bot_username": state.store.get_kv("telegram_bot_username")
                })),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn list_channels_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.store.list_channels() {
        Ok(channels) => (StatusCode::OK, Json(json!({ "channels": channels }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn upsert_channel_handler(
    State(state): State<Arc<AppState>>,
    Json(ch): Json<OutboundChannel>,
) -> impl IntoResponse {
    if ch.channel.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "channel obrigatório" })));
    }
    match state.store.upsert_channel(ch) {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn delete_channel_handler(
    State(state): State<Arc<AppState>>,
    Path(channel): Path<String>,
) -> impl IntoResponse {
    match state.store.delete_channel(&channel) {
        Ok(existed) => (StatusCode::OK, Json(json!({ "deleted": existed }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn list_allowlist_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.store.list_allowlist() {
        Ok(entries) => (StatusCode::OK, Json(json!({ "allowlist": entries }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn upsert_allowlist_handler(
    State(state): State<Arc<AppState>>,
    Json(entry): Json<AllowlistEntry>,
) -> impl IntoResponse {
    match state.store.upsert_allowlist(entry) {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn delete_allowlist_handler(
    State(state): State<Arc<AppState>>,
    Path(entity_id): Path<i64>,
) -> impl IntoResponse {
    match state.store.delete_allowlist(entity_id) {
        Ok(existed) => (StatusCode::OK, Json(json!({ "deleted": existed }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn list_routes_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.store.list_routes() {
        Ok(routes) => (StatusCode::OK, Json(json!({ "routes": routes }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn upsert_route_handler(
    State(state): State<Arc<AppState>>,
    Json(route): Json<InboundRoute>,
) -> impl IntoResponse {
    if route.target_service.trim().is_empty() || route.topic.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "target_service e topic são obrigatórios" })),
        );
    }
    match state.store.upsert_route(route) {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}

async fn delete_route_handler(
    State(state): State<Arc<AppState>>,
    Path(route_id): Path<String>,
) -> impl IntoResponse {
    match state.store.delete_route(&route_id) {
        Ok(existed) => (StatusCode::OK, Json(json!({ "deleted": existed }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))),
    }
}
