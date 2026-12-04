use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

fn default_version() -> String {
    "0.1.0".to_string()
}

fn default_port() -> u16 {
    9006
}

fn default_auto_start() -> bool {
    true
}

fn default_db_path() -> String {
    "data/telegram.db".to_string()
}

fn default_api_base() -> String {
    "https://api.telegram.org".to_string()
}

fn is_default_db_path(v: &str) -> bool {
    v.trim().is_empty() || v == "data/telegram.db"
}

fn is_default_api_base(v: &str) -> bool {
    v.trim().is_empty() || v == "https://api.telegram.org"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramConfig {
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_auto_start")]
    pub auto_start: bool,
    #[serde(default = "default_db_path", skip_serializing_if = "is_default_db_path")]
    pub db_path: String,
    #[serde(default = "default_api_base", skip_serializing_if = "is_default_api_base")]
    pub telegram_api_base: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub nexus_url: String,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl Default for TelegramConfig {
    fn default() -> Self {
        Self {
            version: default_version(),
            port: default_port(),
            auto_start: default_auto_start(),
            db_path: default_db_path(),
            telegram_api_base: default_api_base(),
            nexus_url: String::new(),
            extra: serde_json::Map::new(),
        }
    }
}

impl TelegramConfig {
    pub fn effective_nexus_url(&self) -> Option<String> {
        if let Ok(u) = std::env::var("0ITO_NEXUS_URL") {
            if !u.trim().is_empty() {
                return Some(u.trim().trim_end_matches('/').to_string());
            }
        }
        let u = self.nexus_url.trim();
        if !u.is_empty() {
            return Some(u.trim_end_matches('/').to_string());
        }
        None
    }

    pub fn effective_secrets_creds(&self) -> Option<(String, String)> {
        let url = std::env::var("0ITO_SECRETS_URL").ok()?;
        let tok = std::env::var("0ITO_SECRETS_TOKEN").ok()?;
        if url.trim().is_empty() || tok.trim().is_empty() {
            return None;
        }
        Some((url.trim().trim_end_matches('/').to_string(), tok.trim().to_string()))
    }

    pub fn service_id(&self) -> String {
        self.extra
            .get("display_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                self.extra
                    .get("instance_id")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("0itocore-gates-telegram")
            .to_string()
    }

    pub fn instance_id(&self) -> String {
        self.extra
            .get("instance_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("default-telegram")
            .to_string()
    }

    pub fn resolve_db_path(&self, config_path: &Path) -> PathBuf {
        let raw = PathBuf::from(&self.db_path);
        if raw.is_absolute() {
            return raw;
        }
        match config_path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.join(raw),
            _ => raw,
        }
    }

    pub fn save_to(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
        }
        let json = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        fs::write(path, json).map_err(|e| e.to_string())
    }

    pub fn load_or_create(path: &Path) -> Result<Self, String> {
        if path.exists() {
            let raw = fs::read_to_string(path).map_err(|e| e.to_string())?;
            let mut cfg: Self = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
            if cfg.version != default_version() {
                cfg.version = default_version();
            }
            if cfg.telegram_api_base.trim().is_empty() {
                cfg.telegram_api_base = default_api_base();
            }
            Ok(cfg)
        } else {
            let cfg = Self::default();
            cfg.save_to(path)?;
            Ok(cfg)
        }
    }
}
