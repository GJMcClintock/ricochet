use std::env;

pub use ricochet_core::config::{
    hash_token, parse_encryption_key, random_encryption_key, random_token, Cipher,
};

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub bind_addr: String,
    pub encryption_key: [u8; 32],
    pub bootstrap_api_token: Option<String>,
    pub scheduler_enabled: bool,
    pub scheduler_interval_secs: u64,
    pub public_url: Option<String>,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let database_url =
            env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required".to_string())?;
        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());
        let key_raw = env::var("RICOCHET_ENCRYPTION_KEY").map_err(|_| {
            "RICOCHET_ENCRYPTION_KEY is required (run `ricochet generate-key`)".to_string()
        })?;
        let encryption_key = parse_encryption_key(&key_raw)?;
        let bootstrap_api_token = env::var("RICOCHET_API_TOKEN")
            .ok()
            .filter(|t| !t.trim().is_empty());
        if let Some(token) = &bootstrap_api_token {
            if token.len() < 16 {
                return Err("RICOCHET_API_TOKEN must be at least 16 characters".into());
            }
        }
        let scheduler_enabled = env::var("SCHEDULER_ENABLED")
            .map(|v| !matches!(v.to_ascii_lowercase().as_str(), "0" | "false" | "no"))
            .unwrap_or(true);
        let scheduler_interval_secs = env::var("SCHEDULER_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v >= 1)
            .unwrap_or(15);
        let public_url = env::var("RICOCHET_PUBLIC_URL")
            .ok()
            .filter(|s| !s.is_empty());
        Ok(Self {
            database_url,
            bind_addr,
            encryption_key,
            bootstrap_api_token,
            scheduler_enabled,
            scheduler_interval_secs,
            public_url,
        })
    }
}
