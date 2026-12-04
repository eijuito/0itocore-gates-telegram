use axum::{
    extract::Path,
    routing::{post, put},
    Json, Router,
};
use serde_json::json;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use telegram_gate_core::contracts::{
    AllowlistEntry, InboundRoute, InteractiveButton, OutboundChannel, PromptReplySpec,
    SendMessageRequest,
};
use telegram_gate_core::server::{build_router, AppState};
use telegram_gate_core::store::TelegramStore;
use telegram_gate_core::telegram::{
    flush_outbound_once, prepare_and_enqueue_send, process_telegram_update, TokenVault,
};
use uuid::Uuid;

fn temp_db(tag: &str) -> PathBuf {
    std::env::temp_dir()
        .join(format!("0ito_tg_{}_{}", tag, Uuid::new_v4()))
        .join("telegram.db")
}

#[derive(Default)]
struct MockCapture {
    tg_calls: Vec<(String, serde_json::Value)>,
    nexus_enqueues: Vec<(String, serde_json::Value)>,
    nexus_publishes: Vec<serde_json::Value>,
    secrets_saved: Vec<(String, serde_json::Value)>,
}

async fn spawn_mocks() -> (String, Arc<Mutex<MockCapture>>) {
    let cap = Arc::new(Mutex::new(MockCapture::default()));
    let c1 = cap.clone();
    let c2 = cap.clone();
    let c3 = cap.clone();
    let c4 = cap.clone();

    let app = Router::new()
        .route(
            "/botTEST_TOK/:method",
            post(move |Path(method): Path<String>, Json(body): Json<serde_json::Value>| {
                let c = c1.clone();
                async move {
                    c.lock().unwrap().tg_calls.push((method.clone(), body));
                    if method == "sendMessage" {
                        Json(json!({ "ok": true, "result": { "message_id": 777 } }))
                    } else {
                        Json(json!({ "ok": true, "result": true }))
                    }
                }
            }),
        )
        .route(
            "/api/v1/queues/:svc/enqueue",
            post(move |Path(svc): Path<String>, Json(body): Json<serde_json::Value>| {
                let c = c2.clone();
                async move {
                    c.lock().unwrap().nexus_enqueues.push((svc, body));
                    Json(json!({ "status": "enqueued", "message_id": "m1" }))
                }
            }),
        )
        .route(
            "/api/v1/publish",
            post(move |Json(body): Json<serde_json::Value>| {
                let c = c3.clone();
                async move {
                    c.lock().unwrap().nexus_publishes.push(body);
                    Json(json!({ "status": "published" }))
                }
            }),
        )
        .route(
            "/api/v1/secrets/:key",
            put(move |Path(key): Path<String>, Json(body): Json<serde_json::Value>| {
                let c = c4.clone();
                async move {
                    c.lock().unwrap().secrets_saved.push((key, body));
                    Json(json!({ "status": "ok" }))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{}", addr), cap)
}

#[tokio::test]
async fn t01_t02_send_logical_channel_buttons_and_single_use_callback() {
    let db = temp_db("t01_t02");
    let store = TelegramStore::open(&db).unwrap();
    let (mock_url, cap) = spawn_mocks().await;
    let http = reqwest::Client::new();

    // Configura canal lógico e allowlist
    store
        .upsert_channel(OutboundChannel {
            channel: "hitl.approvals".into(),
            chat_id: 12345,
            thread_id: None,
            default_silent: false,
            description: "Aprovações HITL".into(),
        })
        .unwrap();
    store
        .upsert_allowlist(AllowlistEntry {
            entity_id: 999,
            role: "owner".into(),
            label: "Eiji".into(),
        })
        .unwrap();

    // T-01: Envio declarativo com 2 botões single_use
    let (_qid, cb_keys) = prepare_and_enqueue_send(
        &store,
        SendMessageRequest {
            channel: "hitl.approvals".into(),
            text: "Aprovar transferência?".into(),
            severity: "alarm".into(),
            silent: Some(false),
            parse_mode: None,
            reply_to_message_id: None,
            buttons: vec![
                InteractiveButton {
                    label: "Aprovar".into(),
                    action_id: "approve".into(),
                    target_service: "personal-orchestrator".into(),
                    reply_topic: "hitl.reply".into(),
                    correlation_id: Some("apr-42".into()),
                    context: json!({"amount": 500}),
                    ttl_secs: 3600,
                    single_use: true,
                },
                InteractiveButton {
                    label: "Rejeitar".into(),
                    action_id: "reject".into(),
                    target_service: "personal-orchestrator".into(),
                    reply_topic: "hitl.reply".into(),
                    correlation_id: Some("apr-42".into()),
                    context: json!({}),
                    ttl_secs: 3600,
                    single_use: true,
                },
            ],
            prompt_reply: None,
        },
    )
    .unwrap();
    assert_eq!(cb_keys.len(), 2);
    assert!(cb_keys[0].len() <= 64);

    let sent = flush_outbound_once(&store, &http, &mock_url, "TEST_TOK")
        .await
        .unwrap();
    assert_eq!(sent, 1);

    // T-02: 1º clique roteia para personal-orchestrator; 2º clique é rejeitado (single_use)
    let cb_upd = json!({
        "update_id": 10,
        "callback_query": {
            "id": "cbq_1",
            "from": { "id": 999 },
            "message": { "message_id": 777, "chat": { "id": 12345 } },
            "data": cb_keys[0]
        }
    });
    let r1 = process_telegram_update(
        &store,
        &http,
        &mock_url,
        "TEST_TOK",
        Some(&mock_url),
        "personal-telegram",
        &cb_upd,
    )
    .await
    .unwrap();
    assert_eq!(r1, "callback_routed");

    let r2 = process_telegram_update(
        &store,
        &http,
        &mock_url,
        "TEST_TOK",
        Some(&mock_url),
        "personal-telegram",
        &cb_upd,
    )
    .await
    .unwrap();
    assert_eq!(r2, "callback_rejected");

    let guard = cap.lock().unwrap();
    assert_eq!(guard.nexus_enqueues.len(), 1);
    assert_eq!(guard.nexus_enqueues[0].0, "personal-orchestrator");
    assert_eq!(guard.nexus_enqueues[0].1["payload"]["action_id"], "approve");
    assert_eq!(guard.nexus_enqueues[0].1["payload"]["context"]["amount"], 500);

    let _ = std::fs::remove_dir_all(db.parent().unwrap());
}

#[tokio::test]
async fn t03_prompt_reply_correlates_user_response() {
    let db = temp_db("t03");
    let store = TelegramStore::open(&db).unwrap();
    let (mock_url, cap) = spawn_mocks().await;
    let http = reqwest::Client::new();

    store
        .upsert_channel(OutboundChannel {
            channel: "finance.prompt".into(),
            chat_id: 12345,
            thread_id: None,
            default_silent: false,
            description: String::new(),
        })
        .unwrap();
    store
        .upsert_allowlist(AllowlistEntry {
            entity_id: 999,
            role: "owner".into(),
            label: "Eiji".into(),
        })
        .unwrap();

    prepare_and_enqueue_send(
        &store,
        SendMessageRequest {
            channel: "finance.prompt".into(),
            text: "Qual o valor do limite?".into(),
            severity: "info".into(),
            silent: None,
            parse_mode: None,
            reply_to_message_id: None,
            buttons: vec![],
            prompt_reply: Some(PromptReplySpec {
                correlation_id: "cor-lim-1".into(),
                target_service: "svc-fin".into(),
                reply_topic: "finance.limit.reply".into(),
                ttl_secs: 600,
            }),
        },
    )
    .unwrap();
    flush_outbound_once(&store, &http, &mock_url, "TEST_TOK").await.unwrap();

    let reply_upd = json!({
        "update_id": 11,
        "message": {
            "message_id": 778,
            "from": { "id": 999 },
            "chat": { "id": 12345 },
            "reply_to_message": { "message_id": 777 },
            "text": "250.00"
        }
    });
    let res = process_telegram_update(
        &store,
        &http,
        &mock_url,
        "TEST_TOK",
        Some(&mock_url),
        "personal-telegram",
        &reply_upd,
    )
    .await
    .unwrap();
    assert_eq!(res, "prompt_replied");

    let guard = cap.lock().unwrap();
    assert_eq!(guard.nexus_enqueues.len(), 1);
    assert_eq!(guard.nexus_enqueues[0].0, "svc-fin");
    assert_eq!(guard.nexus_enqueues[0].1["correlation_id"], "cor-lim-1");
    assert_eq!(guard.nexus_enqueues[0].1["payload"]["text"], "250.00");

    let _ = std::fs::remove_dir_all(db.parent().unwrap());
}

#[tokio::test]
async fn t04_unauthorized_user_blocked_and_alerts_nexus() {
    let db = temp_db("t04");
    let store = TelegramStore::open(&db).unwrap();
    let (mock_url, cap) = spawn_mocks().await;
    let http = reqwest::Client::new();

    store
        .upsert_allowlist(AllowlistEntry {
            entity_id: 999,
            role: "owner".into(),
            label: "Eiji".into(),
        })
        .unwrap();

    let intruder = json!({
        "update_id": 12,
        "message": {
            "message_id": 1,
            "from": { "id": 666 },
            "chat": { "id": 666 },
            "text": "/status"
        }
    });
    let res = process_telegram_update(
        &store,
        &http,
        &mock_url,
        "TEST_TOK",
        Some(&mock_url),
        "personal-telegram",
        &intruder,
    )
    .await
    .unwrap();
    assert_eq!(res, "unauthorized");

    let guard = cap.lock().unwrap();
    assert_eq!(guard.nexus_enqueues.len(), 0);
    assert_eq!(guard.nexus_publishes.len(), 1);
    assert_eq!(guard.nexus_publishes[0]["topic"], "alert.telegram.unauthorized_access");

    let _ = std::fs::remove_dir_all(db.parent().unwrap());
}

#[tokio::test]
async fn t05_declarative_inbound_routing_commands_and_groups() {
    let db = temp_db("t05");
    let store = TelegramStore::open(&db).unwrap();
    let (mock_url, cap) = spawn_mocks().await;
    let http = reqwest::Client::new();

    store
        .upsert_allowlist(AllowlistEntry {
            entity_id: 999,
            role: "owner".into(),
            label: "Eiji".into(),
        })
        .unwrap();
    store
        .upsert_route(InboundRoute {
            route_id: "r_saldo".into(),
            match_command: Some("/saldo".into()),
            match_chat_id: None,
            match_thread_id: None,
            match_role: None,
            target_service: "svc-fin".into(),
            topic: "finance.balance".into(),
            priority: 10,
        })
        .unwrap();
    store
        .upsert_route(InboundRoute {
            route_id: "r_grp".into(),
            match_command: None,
            match_chat_id: Some(-100555),
            match_thread_id: None,
            match_role: None,
            target_service: "svc-media".into(),
            topic: "media.pauta".into(),
            priority: 20,
        })
        .unwrap();

    let upd_cmd = json!({
        "update_id": 20,
        "message": { "from": { "id": 999 }, "chat": { "id": 999 }, "text": "/saldo@meubot" }
    });
    let upd_grp = json!({
        "update_id": 21,
        "message": { "from": { "id": 999 }, "chat": { "id": -100555 }, "text": "Nova pauta semanal" }
    });

    assert_eq!(
        process_telegram_update(&store, &http, &mock_url, "TEST_TOK", Some(&mock_url), "tg", &upd_cmd)
            .await
            .unwrap(),
        "message_routed"
    );
    assert_eq!(
        process_telegram_update(&store, &http, &mock_url, "TEST_TOK", Some(&mock_url), "tg", &upd_grp)
            .await
            .unwrap(),
        "message_routed"
    );

    let guard = cap.lock().unwrap();
    assert_eq!(guard.nexus_enqueues.len(), 2);
    assert_eq!(guard.nexus_enqueues[0].0, "svc-fin");
    assert_eq!(guard.nexus_enqueues[0].1["topic"], "finance.balance");
    assert_eq!(guard.nexus_enqueues[1].0, "svc-media");
    assert_eq!(guard.nexus_enqueues[1].1["topic"], "media.pauta");

    let _ = std::fs::remove_dir_all(db.parent().unwrap());
}

#[tokio::test]
async fn t06_secrets_gate_token_storage_ui_and_skill_discovery() {
    let db = temp_db("t06");
    let store = TelegramStore::open(&db).unwrap();
    let (mock_url, cap) = spawn_mocks().await;

    let state = Arc::new(AppState {
        store,
        tokens: TokenVault::new(Some((mock_url.clone(), "scoped-sec-tok".into()))),
        http: reqwest::Client::new(),
        telegram_api_base: mock_url.clone(),
        nexus_url: Some(mock_url.clone()),
        service_id: "personal-telegram".into(),
    });
    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();
    // Salva bot token -> deve gravar no secrets-gate
    let save_r = client
        .post(format!("http://{}/api/v1/admin/token", addr))
        .json(&json!({ "bot_token": "123456:ABC_SECRET" }))
        .send()
        .await
        .unwrap();
    assert_eq!(save_r.status(), reqwest::StatusCode::OK);
    assert_eq!(cap.lock().unwrap().secrets_saved[0].0, "TELEGRAM_BOT_TOKEN");

    let h: serde_json::Value = client
        .get(format!("http://{}/health", addr))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(h["status"], "ok");
    assert_eq!(h["token_configured"], true);
    assert_eq!(h["token_backend"], "secrets-gate");
    assert_eq!(h["skill_url"], "/skill.md");

    let ui = client.get(format!("http://{}/", addr)).send().await.unwrap();
    assert_eq!(ui.status(), reqwest::StatusCode::OK);
    assert!(ui.text().await.unwrap().contains("href=\"skill.md\""));

    let skill = client.get(format!("http://{}/skill.md", addr)).send().await.unwrap();
    assert_eq!(skill.status(), reqwest::StatusCode::OK);
    assert!(skill.text().await.unwrap().contains("name: 0itocore-gates-telegram"));

    let _ = std::fs::remove_dir_all(db.parent().unwrap());
}
