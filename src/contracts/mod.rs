use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundChannel {
    pub channel: String,
    pub chat_id: i64,
    #[serde(default)]
    pub thread_id: Option<i64>,
    #[serde(default)]
    pub default_silent: bool,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllowlistEntry {
    pub entity_id: i64,
    #[serde(default = "default_role")]
    pub role: String,
    #[serde(default)]
    pub label: String,
}

fn default_role() -> String {
    "owner".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundRoute {
    #[serde(default)]
    pub route_id: String,
    /// Comando opcional (ex.: "/saldo", "/status")
    #[serde(default)]
    pub match_command: Option<String>,
    /// Chat/grupo específico opcional (ex.: -100123456)
    #[serde(default)]
    pub match_chat_id: Option<i64>,
    /// Tópico de fórum opcional
    #[serde(default)]
    pub match_thread_id: Option<i64>,
    /// Perfil exigido opcional ("owner" | "family" | "readonly")
    #[serde(default)]
    pub match_role: Option<String>,
    /// Fila destino no 0itonexus
    pub target_service: String,
    /// Tópico no CanonicalEnvelope v1.0
    pub topic: String,
    #[serde(default = "default_route_priority")]
    pub priority: i32,
}

fn default_route_priority() -> i32 {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InteractiveButton {
    pub label: String,
    pub action_id: String,
    pub target_service: String,
    pub reply_topic: String,
    #[serde(default)]
    pub correlation_id: Option<String>,
    #[serde(default)]
    pub context: serde_json::Value,
    #[serde(default = "default_button_ttl")]
    pub ttl_secs: u64,
    #[serde(default = "default_true")]
    pub single_use: bool,
}

fn default_button_ttl() -> u64 {
    3600
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptReplySpec {
    pub correlation_id: String,
    pub target_service: String,
    pub reply_topic: String,
    #[serde(default = "default_button_ttl")]
    pub ttl_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendMessageRequest {
    pub channel: String,
    pub text: String,
    #[serde(default = "default_severity")]
    pub severity: String,
    #[serde(default)]
    pub silent: Option<bool>,
    #[serde(default)]
    pub parse_mode: Option<String>,
    #[serde(default)]
    pub reply_to_message_id: Option<i64>,
    #[serde(default)]
    pub buttons: Vec<InteractiveButton>,
    #[serde(default)]
    pub prompt_reply: Option<PromptReplySpec>,
}

fn default_severity() -> String {
    "info".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallbackContextRecord {
    pub callback_key: String,
    pub action_id: String,
    pub target_service: String,
    pub reply_topic: String,
    pub correlation_id: Option<String>,
    pub context: serde_json::Value,
    pub expires_at_ms: i64,
    pub single_use: bool,
    pub used: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingPromptRecord {
    pub prompt_id: String,
    pub chat_id: i64,
    pub sent_message_id: Option<i64>,
    pub correlation_id: String,
    pub target_service: String,
    pub reply_topic: String,
    pub expires_at_ms: i64,
    pub consumed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundQueueItem {
    pub id: String,
    pub channel: String,
    pub chat_id: i64,
    pub thread_id: Option<i64>,
    pub payload_json: String,
    pub status: String,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub created_at_utc: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SaveTokenRequest {
    #[serde(default)]
    pub bot_token: String,
    #[serde(default)]
    pub bot_name: Option<String>,
}
