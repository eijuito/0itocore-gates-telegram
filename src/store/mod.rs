use crate::contracts::{
    AllowlistEntry, CallbackContextRecord, InboundRoute, OutboundChannel, OutboundQueueItem,
    PendingPromptRecord,
};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone)]
pub struct TelegramStore {
    conn: Arc<Mutex<Connection>>,
}

impl TelegramStore {
    pub fn open<P: AsRef<Path>>(db_path: P) -> Result<Self, String> {
        let path = db_path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
        }
        let conn = Connection::open(path).map_err(|e| e.to_string())?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;

             CREATE TABLE IF NOT EXISTS outbound_channels (
                 channel TEXT PRIMARY KEY,
                 chat_id INTEGER NOT NULL,
                 thread_id INTEGER,
                 default_silent INTEGER NOT NULL DEFAULT 0,
                 description TEXT NOT NULL DEFAULT ''
             );

             CREATE TABLE IF NOT EXISTS allowlist (
                 entity_id INTEGER PRIMARY KEY,
                 role TEXT NOT NULL DEFAULT 'owner',
                 label TEXT NOT NULL DEFAULT ''
             );

             CREATE TABLE IF NOT EXISTS inbound_routes (
                 route_id TEXT PRIMARY KEY,
                 match_command TEXT,
                 match_chat_id INTEGER,
                 match_thread_id INTEGER,
                 match_role TEXT,
                 target_service TEXT NOT NULL,
                 topic TEXT NOT NULL,
                 priority INTEGER NOT NULL DEFAULT 100
             );

             CREATE TABLE IF NOT EXISTS callback_contexts (
                 callback_key TEXT PRIMARY KEY,
                 action_id TEXT NOT NULL,
                 target_service TEXT NOT NULL,
                 reply_topic TEXT NOT NULL,
                 correlation_id TEXT,
                 context_json TEXT NOT NULL,
                 expires_at_ms INTEGER NOT NULL,
                 single_use INTEGER NOT NULL DEFAULT 1,
                 used INTEGER NOT NULL DEFAULT 0
             );

             CREATE TABLE IF NOT EXISTS pending_prompts (
                 prompt_id TEXT PRIMARY KEY,
                 chat_id INTEGER NOT NULL,
                 sent_message_id INTEGER,
                 correlation_id TEXT NOT NULL,
                 target_service TEXT NOT NULL,
                 reply_topic TEXT NOT NULL,
                 expires_at_ms INTEGER NOT NULL,
                 consumed INTEGER NOT NULL DEFAULT 0
             );

             CREATE TABLE IF NOT EXISTS outbound_queue (
                 id TEXT PRIMARY KEY,
                 channel TEXT NOT NULL,
                 chat_id INTEGER NOT NULL,
                 thread_id INTEGER,
                 payload_json TEXT NOT NULL,
                 status TEXT NOT NULL,
                 attempts INTEGER NOT NULL DEFAULT 0,
                 last_error TEXT,
                 created_at_utc TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS kv_state (
                 k TEXT PRIMARY KEY,
                 v TEXT NOT NULL
             );",
        )
        .map_err(|e| e.to_string())?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn get_polling_offset(&self) -> i64 {
        let Ok(conn) = self.conn.lock() else { return 0 };
        conn.query_row("SELECT v FROM kv_state WHERE k = 'polling_offset'", [], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0)
    }

    pub fn set_polling_offset(&self, offset: i64) -> Result<(), String> {
        self.set_kv("polling_offset", &offset.to_string())
    }

    pub fn get_kv(&self, key: &str) -> Option<String> {
        let Ok(conn) = self.conn.lock() else { return None };
        conn.query_row("SELECT v FROM kv_state WHERE k = ?1", params![key], |r| {
            r.get::<_, String>(0)
        })
        .optional()
        .ok()
        .flatten()
        .filter(|s| !s.trim().is_empty())
    }

    pub fn set_kv(&self, key: &str, value: &str) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        if value.trim().is_empty() {
            conn.execute("DELETE FROM kv_state WHERE k = ?1", params![key])
                .map_err(|e| e.to_string())?;
        } else {
            conn.execute(
                "INSERT INTO kv_state (k, v) VALUES (?1, ?2)
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                params![key, value.trim()],
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    // ---- Channels ----
    pub fn upsert_channel(&self, ch: OutboundChannel) -> Result<OutboundChannel, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO outbound_channels (channel, chat_id, thread_id, default_silent, description)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(channel) DO UPDATE SET
               chat_id = excluded.chat_id,
               thread_id = excluded.thread_id,
               default_silent = excluded.default_silent,
               description = excluded.description",
            params![
                ch.channel,
                ch.chat_id,
                ch.thread_id,
                if ch.default_silent { 1 } else { 0 },
                ch.description
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(ch)
    }

    pub fn get_channel(&self, channel: &str) -> Result<Option<OutboundChannel>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.query_row(
            "SELECT channel, chat_id, thread_id, default_silent, description
             FROM outbound_channels WHERE channel = ?1",
            params![channel],
            |r| {
                Ok(OutboundChannel {
                    channel: r.get(0)?,
                    chat_id: r.get(1)?,
                    thread_id: r.get(2)?,
                    default_silent: r.get::<_, i64>(3)? != 0,
                    description: r.get(4)?,
                })
            },
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub fn list_channels(&self) -> Result<Vec<OutboundChannel>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let mut stmt = conn
            .prepare("SELECT channel, chat_id, thread_id, default_silent, description FROM outbound_channels ORDER BY channel ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(OutboundChannel {
                    channel: r.get(0)?,
                    chat_id: r.get(1)?,
                    thread_id: r.get(2)?,
                    default_silent: r.get::<_, i64>(3)? != 0,
                    description: r.get(4)?,
                })
            })
            .map_err(|e| e.to_string())?
            .filter_map(|r| r.ok())
            .collect();
        Ok(rows)
    }

    pub fn delete_channel(&self, channel: &str) -> Result<bool, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let n = conn
            .execute("DELETE FROM outbound_channels WHERE channel = ?1", params![channel])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    // ---- Allowlist ----
    pub fn upsert_allowlist(&self, entry: AllowlistEntry) -> Result<AllowlistEntry, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO allowlist (entity_id, role, label) VALUES (?1, ?2, ?3)
             ON CONFLICT(entity_id) DO UPDATE SET role = excluded.role, label = excluded.label",
            params![entry.entity_id, entry.role, entry.label],
        )
        .map_err(|e| e.to_string())?;
        Ok(entry)
    }

    pub fn list_allowlist(&self) -> Result<Vec<AllowlistEntry>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let mut stmt = conn
            .prepare("SELECT entity_id, role, label FROM allowlist ORDER BY entity_id ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(AllowlistEntry {
                    entity_id: r.get(0)?,
                    role: r.get(1)?,
                    label: r.get(2)?,
                })
            })
            .map_err(|e| e.to_string())?
            .filter_map(|r| r.ok())
            .collect();
        Ok(rows)
    }

    pub fn delete_allowlist(&self, entity_id: i64) -> Result<bool, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let n = conn
            .execute("DELETE FROM allowlist WHERE entity_id = ?1", params![entity_id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    pub fn resolve_allowed_role(&self, user_id: Option<i64>, chat_id: i64) -> Option<String> {
        let conn = self.conn.lock().ok()?;
        if let Some(uid) = user_id {
            if let Ok(Some(role)) = conn
                .query_row("SELECT role FROM allowlist WHERE entity_id = ?1", params![uid], |r| r.get(0))
                .optional()
            {
                return Some(role);
            }
        }
        conn.query_row("SELECT role FROM allowlist WHERE entity_id = ?1", params![chat_id], |r| r.get(0))
            .optional()
            .ok()
            .flatten()
    }

    // ---- Inbound Routes ----
    pub fn upsert_route(&self, mut route: InboundRoute) -> Result<InboundRoute, String> {
        if route.route_id.trim().is_empty() {
            route.route_id = format!("rt_{}", Uuid::now_v7().simple());
        }
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO inbound_routes
             (route_id, match_command, match_chat_id, match_thread_id, match_role, target_service, topic, priority)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(route_id) DO UPDATE SET
               match_command = excluded.match_command,
               match_chat_id = excluded.match_chat_id,
               match_thread_id = excluded.match_thread_id,
               match_role = excluded.match_role,
               target_service = excluded.target_service,
               topic = excluded.topic,
               priority = excluded.priority",
            params![
                route.route_id,
                route.match_command,
                route.match_chat_id,
                route.match_thread_id,
                route.match_role,
                route.target_service,
                route.topic,
                route.priority,
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(route)
    }

    pub fn list_routes(&self) -> Result<Vec<InboundRoute>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT route_id, match_command, match_chat_id, match_thread_id, match_role,
                        target_service, topic, priority
                 FROM inbound_routes ORDER BY priority ASC, route_id ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(InboundRoute {
                    route_id: r.get(0)?,
                    match_command: r.get(1)?,
                    match_chat_id: r.get(2)?,
                    match_thread_id: r.get(3)?,
                    match_role: r.get(4)?,
                    target_service: r.get(5)?,
                    topic: r.get(6)?,
                    priority: r.get(7)?,
                })
            })
            .map_err(|e| e.to_string())?
            .filter_map(|r| r.ok())
            .collect();
        Ok(rows)
    }

    pub fn delete_route(&self, route_id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let n = conn
            .execute("DELETE FROM inbound_routes WHERE route_id = ?1", params![route_id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    // ---- Callbacks & Prompts ----
    pub fn save_callback_context(&self, rec: &CallbackContextRecord) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO callback_contexts
             (callback_key, action_id, target_service, reply_topic, correlation_id, context_json, expires_at_ms, single_use, used)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0)",
            params![
                rec.callback_key,
                rec.action_id,
                rec.target_service,
                rec.reply_topic,
                rec.correlation_id,
                serde_json::to_string(&rec.context).unwrap_or_else(|_| "{}".into()),
                rec.expires_at_ms,
                if rec.single_use { 1 } else { 0 },
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn consume_callback_context(&self, callback_key: &str) -> Result<Result<CallbackContextRecord, String>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let rec: Option<CallbackContextRecord> = conn
            .query_row(
                "SELECT callback_key, action_id, target_service, reply_topic, correlation_id,
                        context_json, expires_at_ms, single_use, used
                 FROM callback_contexts WHERE callback_key = ?1",
                params![callback_key],
                |r| {
                    let ctx_raw: String = r.get(5)?;
                    Ok(CallbackContextRecord {
                        callback_key: r.get(0)?,
                        action_id: r.get(1)?,
                        target_service: r.get(2)?,
                        reply_topic: r.get(3)?,
                        correlation_id: r.get(4)?,
                        context: serde_json::from_str(&ctx_raw).unwrap_or(serde_json::Value::Null),
                        expires_at_ms: r.get(6)?,
                        single_use: r.get::<_, i64>(7)? != 0,
                        used: r.get::<_, i64>(8)? != 0,
                    })
                },
            )
            .optional()
            .map_err(|e| e.to_string())?;

        let Some(r) = rec else {
            return Ok(Err("Botão desconhecido ou expirado".to_string()));
        };
        if r.single_use && r.used {
            return Ok(Err("Este botão já foi utilizado".to_string()));
        }
        if Utc::now().timestamp_millis() > r.expires_at_ms {
            return Ok(Err("Este botão expirou".to_string()));
        }
        if r.single_use {
            conn.execute(
                "UPDATE callback_contexts SET used = 1 WHERE callback_key = ?1",
                params![callback_key],
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(Ok(r))
    }

    pub fn save_pending_prompt(&self, p: &PendingPromptRecord) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO pending_prompts
             (prompt_id, chat_id, sent_message_id, correlation_id, target_service, reply_topic, expires_at_ms, consumed)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
            params![
                p.prompt_id,
                p.chat_id,
                p.sent_message_id,
                p.correlation_id,
                p.target_service,
                p.reply_topic,
                p.expires_at_ms,
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn consume_matching_prompt(
        &self,
        chat_id: i64,
        reply_to_msg_id: Option<i64>,
    ) -> Result<Option<PendingPromptRecord>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let now_ms = Utc::now().timestamp_millis();

        let rec: Option<PendingPromptRecord> = if let Some(mid) = reply_to_msg_id {
            conn.query_row(
                "SELECT prompt_id, chat_id, sent_message_id, correlation_id, target_service, reply_topic, expires_at_ms, consumed
                 FROM pending_prompts
                 WHERE chat_id = ?1 AND sent_message_id = ?2 AND consumed = 0 AND expires_at_ms >= ?3
                 LIMIT 1",
                params![chat_id, mid, now_ms],
                Self::map_prompt,
            )
            .optional()
            .map_err(|e| e.to_string())?
        } else {
            conn.query_row(
                "SELECT prompt_id, chat_id, sent_message_id, correlation_id, target_service, reply_topic, expires_at_ms, consumed
                 FROM pending_prompts
                 WHERE chat_id = ?1 AND consumed = 0 AND expires_at_ms >= ?2
                 ORDER BY expires_at_ms DESC LIMIT 1",
                params![chat_id, now_ms],
                Self::map_prompt,
            )
            .optional()
            .map_err(|e| e.to_string())?
        };

        if let Some(ref p) = rec {
            conn.execute(
                "UPDATE pending_prompts SET consumed = 1 WHERE prompt_id = ?1",
                params![p.prompt_id],
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(rec)
    }

    fn map_prompt(r: &rusqlite::Row<'_>) -> rusqlite::Result<PendingPromptRecord> {
        Ok(PendingPromptRecord {
            prompt_id: r.get(0)?,
            chat_id: r.get(1)?,
            sent_message_id: r.get(2)?,
            correlation_id: r.get(3)?,
            target_service: r.get(4)?,
            reply_topic: r.get(5)?,
            expires_at_ms: r.get(6)?,
            consumed: r.get::<_, i64>(7)? != 0,
        })
    }

    // ---- Outbound Durable Queue ----
    pub fn enqueue_outbound(
        &self,
        channel: &str,
        chat_id: i64,
        thread_id: Option<i64>,
        payload_json: &str,
    ) -> Result<String, String> {
        let id = format!("out_{}", Uuid::now_v7().simple());
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        conn.execute(
            "INSERT INTO outbound_queue (id, channel, chat_id, thread_id, payload_json, status, attempts, created_at_utc)
             VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6)",
            params![id, channel, chat_id, thread_id, payload_json, now],
        )
        .map_err(|e| e.to_string())?;
        Ok(id)
    }

    pub fn list_pending_outbound(&self, limit: usize) -> Result<Vec<OutboundQueueItem>, String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        let mut stmt = conn
            .prepare(
                "SELECT id, channel, chat_id, thread_id, payload_json, status, attempts, last_error, created_at_utc
                 FROM outbound_queue WHERE status = 'pending' ORDER BY created_at_utc ASC LIMIT ?1",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![limit as i64], |r| {
                Ok(OutboundQueueItem {
                    id: r.get(0)?,
                    channel: r.get(1)?,
                    chat_id: r.get(2)?,
                    thread_id: r.get(3)?,
                    payload_json: r.get(4)?,
                    status: r.get(5)?,
                    attempts: r.get::<_, i64>(6)? as u32,
                    last_error: r.get(7)?,
                    created_at_utc: r.get(8)?,
                })
            })
            .map_err(|e| e.to_string())?
            .filter_map(|r| r.ok())
            .collect();
        Ok(rows)
    }

    pub fn mark_outbound_result(&self, id: &str, sent: bool, err: Option<&str>) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|_| "lock poisoned".to_string())?;
        if sent {
            conn.execute(
                "UPDATE outbound_queue SET status = 'sent', attempts = attempts + 1, last_error = NULL WHERE id = ?1",
                params![id],
            )
            .map_err(|e| e.to_string())?;
        } else {
            conn.execute(
                "UPDATE outbound_queue SET attempts = attempts + 1, last_error = ?1,
                 status = CASE WHEN attempts + 1 >= 10 THEN 'failed' ELSE 'pending' END
                 WHERE id = ?2",
                params![err.unwrap_or("send_failed"), id],
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub fn count_pending_outbound(&self) -> usize {
        let Ok(conn) = self.conn.lock() else { return 0 };
        conn.query_row("SELECT COUNT(*) FROM outbound_queue WHERE status = 'pending'", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap_or(0) as usize
    }
}
