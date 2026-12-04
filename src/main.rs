use clap::Parser;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use telegram_gate_core::config::TelegramConfig;
use telegram_gate_core::server::{build_router, AppState};
use telegram_gate_core::store::TelegramStore;
use telegram_gate_core::telegram::{flush_outbound_once, process_telegram_update, TokenVault};

#[derive(Parser, Debug)]
#[command(name = "0itocore-gates-telegram", version)]
struct Cli {
    #[arg(long, default_value = "config.json")]
    config: PathBuf,
    #[arg(long)]
    port: Option<u16>,
    #[arg(long, default_value = "prod")]
    env: String,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();

    let mut cfg = TelegramConfig::load_or_create(&cli.config)
        .expect("Falha ao carregar config.json do 0itocore-gates-telegram");
    if let Some(p) = cli.port {
        cfg.port = p;
    }

    let db_path = cfg.resolve_db_path(&cli.config);
    let store = TelegramStore::open(&db_path)
        .expect("Falha fatal ao abrir SQLite WAL do 0itocore-gates-telegram");
    let tokens = TokenVault::new(cfg.effective_secrets_creds());
    let nexus_url = cfg.effective_nexus_url();
    let service_id = cfg.service_id();
    let instance_id = cfg.instance_id();
    let port = cfg.port;
    let api_base = cfg.telegram_api_base.clone();

    tracing::info!(
        "0itocore-gates-telegram v{} iniciado (env={}, porta={}, service_id={}, token_backend={}, nexus={:?})",
        env!("CARGO_PKG_VERSION"),
        cli.env,
        port,
        service_id,
        tokens.backend_name(),
        nexus_url
    );

    let state = Arc::new(AppState {
        store,
        tokens,
        http: reqwest::Client::new(),
        telegram_api_base: api_base,
        nexus_url: nexus_url.clone(),
        service_id: service_id.clone(),
    });

    // Worker 1: Outbound Retry Loop (envia fila local SQLite quando online)
    let out_state = state.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(3));
        loop {
            ticker.tick().await;
            if let Some(tok) = out_state.tokens.get_token(&out_state.http).await {
                let _ = flush_outbound_once(
                    &out_state.store,
                    &out_state.http,
                    &out_state.telegram_api_base,
                    &tok,
                )
                .await;
            }
        }
    });

    // Worker 2: Inbound Long Polling (getUpdates com offset persistido)
    let in_state = state.clone();
    tokio::spawn(async move {
        loop {
            let Some(tok) = in_state.tokens.get_token(&in_state.http).await else {
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            };
            let offset = in_state.store.get_polling_offset();
            let url = format!(
                "{}/bot{}/getUpdates?timeout=25&offset={}",
                in_state.telegram_api_base.trim_end_matches('/'),
                tok,
                offset
            );
            match in_state
                .http
                .get(&url)
                .timeout(Duration::from_secs(35))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    if let Ok(body) = resp.json::<serde_json::Value>().await {
                        if let Some(updates) = body.get("result").and_then(|v| v.as_array()) {
                            for upd in updates {
                                if let Some(uid) = upd.get("update_id").and_then(|v| v.as_i64()) {
                                    let _ = in_state.store.set_polling_offset(uid + 1);
                                }
                                let _ = process_telegram_update(
                                    &in_state.store,
                                    &in_state.http,
                                    &in_state.telegram_api_base,
                                    &tok,
                                    in_state.nexus_url.as_deref(),
                                    &in_state.service_id,
                                    upd,
                                )
                                .await;
                            }
                        }
                    }
                }
                _ => {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    // Worker 3: Auto-registro + presença instantânea SSE no 0itonexus
    if let Some(nex_base) = nexus_url.clone() {
        let http = state.http.clone();
        let svc_id = service_id.clone();
        let inst_meta = instance_id.clone();
        let base_url = format!("http://127.0.0.1:{}", port);
        tokio::spawn(async move {
            let reg_payload = serde_json::json!({
                "service_id": svc_id,
                "pillar": "0itocore",
                "app": "0itocore-gates-telegram",
                "instance_id": inst_meta,
                "version": env!("CARGO_PKG_VERSION"),
                "description": "Gate bidirecional declarativo para Telegram (canais lógicos, alarmes, botões, prompt_reply e roteamento)",
                "base_url": base_url,
                "health_url": format!("{}/health", base_url),
                "skill_url": format!("{}/skill.md", base_url),
                "capabilities": ["telegram.send", "telegram.alert", "telegram.buttons", "telegram.prompt_reply", "telegram.inbound"]
            });
            loop {
                let reg_url = format!("{}/api/v1/services/register", nex_base);
                if let Ok(r) = http
                    .post(&reg_url)
                    .timeout(Duration::from_secs(5))
                    .json(&reg_payload)
                    .send()
                    .await
                {
                    if r.status().is_success() {
                        let sess_url = format!("{}/api/v1/services/{}/session", nex_base, svc_id);
                        if let Ok(mut resp) = http.get(&sess_url).send().await {
                            while let Ok(Some(_)) = resp.chunk().await {}
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
    }

    let app = build_router(state);
    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("Falha ao fazer bind na porta do Telegram Gate");
    axum::serve(listener, app).await.expect("Erro no servidor HTTP");
}
