use crate::contracts::{
    CallbackContextRecord, PendingPromptRecord, PromptReplySpec, SendMessageRequest,
};
use crate::store::TelegramStore;
use chrono::Utc;
use serde_json::json;
use std::time::Duration;
use tokio::sync::RwLock;
use uuid::Uuid;

const SECRET_KEY_BOT_TOKEN: &str = "TELEGRAM_BOT_TOKEN";

pub struct TokenVault {
    secrets_url: Option<String>,
    secrets_token: Option<String>,
    cached_token: RwLock<Option<String>>,
}

impl TokenVault {
    pub fn new(secrets_creds: Option<(String, String)>) -> Self {
        let (url, tok) = match secrets_creds {
            Some((u, t)) => (Some(u), Some(t)),
            None => (None, None),
        };
        Self {
            secrets_url: url,
            secrets_token: tok,
            cached_token: RwLock::new(None),
        }
    }

    pub fn backend_name(&self) -> &'static str {
        if self.secrets_url.is_some() && self.secrets_token.is_some() {
            "secrets-gate"
        } else {
            "memory-only"
        }
    }

    pub async fn get_token(&self, http: &reqwest::Client) -> Option<String> {
        if let Some(t) = self.cached_token.read().await.clone() {
            if !t.trim().is_empty() {
                return Some(t);
            }
        }
        let (Some(url), Some(tok)) = (&self.secrets_url, &self.secrets_token) else {
            return None;
        };
        let endpoint = format!("{}/api/v1/secrets/{}", url, SECRET_KEY_BOT_TOKEN);
        if let Ok(resp) = http
            .get(&endpoint)
            .header("Authorization", format!("Bearer {}", tok))
            .timeout(Duration::from_secs(5))
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(val) = resp.json::<serde_json::Value>().await {
                    if let Some(s) = val.get("value").and_then(|v| v.as_str()) {
                        if !s.trim().is_empty() {
                            *self.cached_token.write().await = Some(s.to_string());
                            return Some(s.to_string());
                        }
                    }
                }
            }
        }
        None
    }

    pub async fn save_token(&self, http: &reqwest::Client, bot_token: &str) -> Result<(), String> {
        let trimmed = bot_token.trim();
        if trimmed.is_empty() {
            return Err("bot_token não pode ser vazio".to_string());
        }
        if let (Some(url), Some(tok)) = (&self.secrets_url, &self.secrets_token) {
            let endpoint = format!("{}/api/v1/secrets/{}", url, SECRET_KEY_BOT_TOKEN);
            let resp = http
                .put(&endpoint)
                .header("Authorization", format!("Bearer {}", tok))
                .timeout(Duration::from_secs(5))
                .json(&json!({ "value": trimmed, "source": "telegram-gate-ui" }))
                .send()
                .await
                .map_err(|e| format!("Falha ao gravar token no secrets-gate: {}", e))?;
            if !resp.status().is_success() {
                return Err(format!(
                    "secrets-gate retornou HTTP {} ao salvar TELEGRAM_BOT_TOKEN",
                    resp.status()
                ));
            }
        }
        *self.cached_token.write().await = Some(trimmed.to_string());
        Ok(())
    }
}

/// Resolve canal lógico, persiste contextos de botões (<= 64 bytes) e enfileira envio durável no SQLite.
pub fn prepare_and_enqueue_send(
    store: &TelegramStore,
    req: SendMessageRequest,
) -> Result<(String, Vec<String>), (u16, String)> {
    let ch = store
        .get_channel(&req.channel)
        .map_err(|e| (500, e))?
        .ok_or_else(|| {
            (
                404,
                format!(
                    "Canal lógico '{}' não configurado no Telegram Gate (cadastre em /api/v1/admin/channels)",
                    req.channel
                ),
            )
        })?;

    let prefix = match req.severity.to_lowercase().as_str() {
        "alarm" => "🚨 [ALARME] ",
        "critical" => "🔴 [CRÍTICO] ",
        "error" => "🟠 [ERRO] ",
        "warn" | "warning" => "🟡 [ALERTA] ",
        _ => "",
    };
    let final_text = format!("{}{}", prefix, req.text);
    let silent = req.silent.unwrap_or(ch.default_silent);

    let mut tg_body = json!({
        "chat_id": ch.chat_id,
        "text": final_text,
        "disable_notification": silent
    });
    if let Some(tid) = ch.thread_id {
        tg_body["message_thread_id"] = json!(tid);
    }
    if let Some(pm) = req.parse_mode.filter(|s| !s.trim().is_empty()) {
        tg_body["parse_mode"] = json!(pm);
    }
    if let Some(rid) = req.reply_to_message_id {
        tg_body["reply_to_message_id"] = json!(rid);
    }

    let mut callback_keys = Vec::new();
    let now_ms = Utc::now().timestamp_millis();

    if !req.buttons.is_empty() {
        let mut row = Vec::new();
        for btn in req.buttons {
            let short = &Uuid::new_v4().simple().to_string()[..16];
            let cb_key = format!("cb_{}", short);
            let rec = CallbackContextRecord {
                callback_key: cb_key.clone(),
                action_id: btn.action_id,
                target_service: btn.target_service,
                reply_topic: btn.reply_topic,
                correlation_id: btn.correlation_id,
                context: btn.context,
                expires_at_ms: now_ms + (btn.ttl_secs.max(10) as i64) * 1000,
                single_use: btn.single_use,
                used: false,
            };
            store.save_callback_context(&rec).map_err(|e| (500, e))?;
            row.push(json!({
                "text": btn.label,
                "callback_data": cb_key
            }));
            callback_keys.push(cb_key);
        }
        tg_body["reply_markup"] = json!({ "inline_keyboard": [row] });
    } else if req.prompt_reply.is_some() {
        tg_body["reply_markup"] = json!({ "force_reply": true, "selective": true });
    }

    let wrapper = json!({
        "telegram_body": tg_body,
        "prompt_reply": req.prompt_reply
    });
    let queue_id = store
        .enqueue_outbound(&ch.channel, ch.chat_id, ch.thread_id, &wrapper.to_string())
        .map_err(|e| (500, e))?;

    Ok((queue_id, callback_keys))
}

/// Envia itens pendentes da fila local SQLite para a Telegram Bot API (com retry offline).
pub async fn flush_outbound_once(
    store: &TelegramStore,
    http: &reqwest::Client,
    api_base: &str,
    bot_token: &str,
) -> Result<usize, String> {
    let items = store.list_pending_outbound(20)?;
    let mut sent_count = 0;
    let endpoint = format!("{}/bot{}/sendMessage", api_base.trim_end_matches('/'), bot_token);

    for item in items {
        let parsed: serde_json::Value =
            serde_json::from_str(&item.payload_json).unwrap_or_else(|_| json!({}));
        let tg_body = parsed.get("telegram_body").cloned().unwrap_or(json!({}));
        let prompt_spec: Option<PromptReplySpec> = parsed
            .get("prompt_reply")
            .and_then(|v| serde_json::from_value(v.clone()).ok());

        match http
            .post(&endpoint)
            .timeout(Duration::from_secs(15))
            .json(&tg_body)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let body: serde_json::Value = resp.json().await.unwrap_or(json!({}));
                let sent_msg_id = body
                    .pointer("/result/message_id")
                    .and_then(|v| v.as_i64());
                if let Some(ps) = prompt_spec {
                    let rec = PendingPromptRecord {
                        prompt_id: format!("prm_{}", Uuid::now_v7().simple()),
                        chat_id: item.chat_id,
                        sent_message_id: sent_msg_id,
                        correlation_id: ps.correlation_id,
                        target_service: ps.target_service,
                        reply_topic: ps.reply_topic,
                        expires_at_ms: Utc::now().timestamp_millis() + (ps.ttl_secs.max(10) as i64) * 1000,
                        consumed: false,
                    };
                    let _ = store.save_pending_prompt(&rec);
                }
                let _ = store.mark_outbound_result(&item.id, true, None);
                sent_count += 1;
            }
            Ok(resp) => {
                let st = resp.status();
                let txt = resp.text().await.unwrap_or_default();
                let _ = store.mark_outbound_result(&item.id, false, Some(&format!("HTTP {}: {}", st, txt)));
            }
            Err(e) => {
                let _ = store.mark_outbound_result(&item.id, false, Some(&e.to_string()));
            }
        }
    }
    Ok(sent_count)
}

async fn enqueue_to_nexus(
    http: &reqwest::Client,
    nexus_url: Option<&str>,
    service_id: &str,
    target_service: &str,
    topic: &str,
    correlation_id: Option<&str>,
    payload: serde_json::Value,
) {
    let Some(base) = nexus_url.filter(|u| !u.trim().is_empty()) else {
        return;
    };
    let env = json!({
        "schema_version": "1.0",
        "kind": "event",
        "topic": topic,
        "payload_type": "0ito.telegram.inbound.v1",
        "correlation_id": correlation_id,
        "source": {
            "pillar": "0itocore",
            "app": "0itocore-gates-telegram",
            "instance_id": service_id
        },
        "target_service": target_service,
        "priority": "P1_HIGH",
        "payload": payload
    });
    let url = format!("{}/api/v1/queues/{}/enqueue", base.trim_end_matches('/'), target_service);
    let _ = http.post(&url).timeout(Duration::from_secs(5)).json(&env).send().await;
}

async fn emit_unauthorized_alert(
    http: &reqwest::Client,
    nexus_url: Option<&str>,
    user_id: Option<i64>,
    chat_id: i64,
) {
    let Some(base) = nexus_url.filter(|u| !u.trim().is_empty()) else {
        return;
    };
    let url = format!("{}/api/v1/publish", base.trim_end_matches('/'));
    let env = json!({
        "id": Uuid::new_v4(),
        "timestamp_ms": Utc::now().timestamp_millis(),
        "origin": "0itocore",
        "topic": "alert.telegram.unauthorized_access",
        "priority": "high",
        "payload": {
            "code": "telegram.unauthorized_access",
            "severity": "WARN",
            "user_id": user_id,
            "chat_id": chat_id,
            "message": format!("Tentativa de acesso Telegram não autorizada (user_id={:?}, chat_id={})", user_id, chat_id)
        }
    });
    let _ = http.post(&url).timeout(Duration::from_secs(5)).json(&env).send().await;
}

/// Processa 1 Update recebido do Telegram (callback_query ou message) com Allowlist + Roteamento Declarativo.
pub async fn process_telegram_update(
    store: &TelegramStore,
    http: &reqwest::Client,
    api_base: &str,
    bot_token: &str,
    nexus_url: Option<&str>,
    service_id: &str,
    update: &serde_json::Value,
) -> Result<&'static str, String> {
    // 1. Callback Query (clique em botão interativo)
    if let Some(cb) = update.get("callback_query") {
        let cb_id = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let user_id = cb.pointer("/from/id").and_then(|v| v.as_i64());
        let chat_id = cb.pointer("/message/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
        let msg_id = cb.pointer("/message/message_id").and_then(|v| v.as_i64());
        let data = cb.get("data").and_then(|v| v.as_str()).unwrap_or("");

        let Some(role) = store.resolve_allowed_role(user_id, chat_id) else {
            emit_unauthorized_alert(http, nexus_url, user_id, chat_id).await;
            return Ok("unauthorized");
        };

        let answer_url = format!("{}/bot{}/answerCallbackQuery", api_base.trim_end_matches('/'), bot_token);
        match store.consume_callback_context(data)? {
            Ok(ctx) => {
                let _ = http
                    .post(&answer_url)
                    .timeout(Duration::from_secs(5))
                    .json(&json!({ "callback_query_id": cb_id, "text": "Confirmado" }))
                    .send()
                    .await;

                if ctx.single_use {
                    if let Some(mid) = msg_id {
                        let edit_url = format!("{}/bot{}/editMessageReplyMarkup", api_base.trim_end_matches('/'), bot_token);
                        let _ = http
                            .post(&edit_url)
                            .timeout(Duration::from_secs(5))
                            .json(&json!({ "chat_id": chat_id, "message_id": mid, "reply_markup": { "inline_keyboard": [] } }))
                            .send()
                            .await;
                    }
                }

                enqueue_to_nexus(
                    http,
                    nexus_url,
                    service_id,
                    &ctx.target_service,
                    &ctx.reply_topic,
                    ctx.correlation_id.as_deref(),
                    json!({
                        "kind": "callback_action",
                        "action_id": ctx.action_id,
                        "correlation_id": ctx.correlation_id,
                        "context": ctx.context,
                        "user_id": user_id,
                        "chat_id": chat_id,
                        "role": role
                    }),
                )
                .await;
                return Ok("callback_routed");
            }
            Err(reason) => {
                let _ = http
                    .post(&answer_url)
                    .timeout(Duration::from_secs(5))
                    .json(&json!({ "callback_query_id": cb_id, "text": reason, "show_alert": true }))
                    .send()
                    .await;
                return Ok("callback_rejected");
            }
        }
    }

    // 2. Mensagem de texto / comando
    if let Some(msg) = update.get("message") {
        let user_id = msg.pointer("/from/id").and_then(|v| v.as_i64());
        let chat_id = msg.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
        let thread_id = msg.get("message_thread_id").and_then(|v| v.as_i64());
        let reply_to = msg.pointer("/reply_to_message/message_id").and_then(|v| v.as_i64());
        let text = msg.get("text").and_then(|v| v.as_str()).unwrap_or("").trim();

        let Some(role) = store.resolve_allowed_role(user_id, chat_id) else {
            emit_unauthorized_alert(http, nexus_url, user_id, chat_id).await;
            return Ok("unauthorized");
        };

        if text.is_empty() {
            return Ok("ignored_empty");
        }

        // 2a. Verifica se é resposta a um prompt_reply pendente
        if let Some(prompt) = store.consume_matching_prompt(chat_id, reply_to)? {
            enqueue_to_nexus(
                http,
                nexus_url,
                service_id,
                &prompt.target_service,
                &prompt.reply_topic,
                Some(&prompt.correlation_id),
                json!({
                    "kind": "prompt_reply",
                    "correlation_id": prompt.correlation_id,
                    "text": text,
                    "user_id": user_id,
                    "chat_id": chat_id,
                    "role": role
                }),
            )
            .await;
            return Ok("prompt_replied");
        }

        // 2b. Avalia tabela declarativa inbound_routes
        let first_tok = text.split_whitespace().next().unwrap_or("");
        let cmd = if first_tok.starts_with('/') {
            Some(first_tok.split('@').next().unwrap_or(first_tok).to_lowercase())
        } else {
            None
        };

        let routes = store.list_routes()?;
        for rt in routes {
            if let Some(ref req_cmd) = rt.match_command {
                if !req_cmd.trim().is_empty() && cmd.as_deref() != Some(req_cmd.trim().to_lowercase().as_str()) {
                    continue;
                }
            }
            if let Some(req_chat) = rt.match_chat_id {
                if chat_id != req_chat {
                    continue;
                }
            }
            if let Some(req_thr) = rt.match_thread_id {
                if thread_id != Some(req_thr) {
                    continue;
                }
            }
            if let Some(ref req_role) = rt.match_role {
                if !req_role.trim().is_empty() && role != req_role.trim() {
                    continue;
                }
            }

            enqueue_to_nexus(
                http,
                nexus_url,
                service_id,
                &rt.target_service,
                &rt.topic,
                None,
                json!({
                    "kind": "message",
                    "command": cmd,
                    "text": text,
                    "user_id": user_id,
                    "chat_id": chat_id,
                    "thread_id": thread_id,
                    "role": role,
                    "route_id": rt.route_id
                }),
            )
            .await;
            return Ok("message_routed");
        }
        return Ok("no_matching_route");
    }

    Ok("ignored")
}
