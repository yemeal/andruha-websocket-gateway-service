use std::{
    collections::HashMap,
    env::{self, VarError},
    path::PathBuf,
};

use crate::ServiceError;

pub(crate) struct Settings {
    pub host: String,
    pub port: u16,
    pub environment: String,
    pub service_name: String,
    pub version: String,
    pub dev_logs: bool,
    pub log_level: String,
    pub mute_loggers: String,
    pub websocket: Option<WebsocketSettings>,
    pub kafka: Option<KafkaSettings>,
    pub valkey_url: Option<String>,
    pub messages_base_url: Option<String>,
    pub presence: Option<PresenceSettings>,
    pub receipts_enabled: bool,
    pub attachments_enabled: bool,
}

pub(crate) struct PresenceSettings {
    pub profile_base_url: String,
    pub service_token: String,
}

pub(crate) struct WebsocketSettings {
    pub origins: String,
    pub key_paths: HashMap<String, PathBuf>,
    pub issuer: String,
}

pub(crate) enum KafkaSettings {
    Loopback(Vec<String>),
    Scram {
        servers: Vec<String>,
        username: String,
        password: String,
        mechanism: String,
        ca: Option<PathBuf>,
    },
}

impl Settings {
    pub fn from_env() -> Result<Self, ServiceError> {
        Self::for_role(true)
    }

    pub fn dispatcher() -> Result<Self, ServiceError> {
        Self::for_role(false)
    }

    fn for_role(gateway: bool) -> Result<Self, ServiceError> {
        let websocket = if gateway { websocket_settings()? } else { None };
        let kafka = kafka_settings()?;
        let valkey_url = valkey_url()?;
        let messages_base_url = if gateway {
            value("WS_MESSAGES_BASE_URL")?.filter(|url| !url.is_empty())
        } else {
            None
        };
        if gateway && kafka.is_some() && websocket.is_none() {
            return Err("Kafka requires WebSocket authentication configuration".into());
        }
        if gateway && valkey_url.is_some() && websocket.is_none() {
            return Err("WS_VALKEY_URL requires WebSocket authentication configuration".into());
        }
        if messages_base_url.is_some() && valkey_url.is_none() {
            return Err("WS_MESSAGES_BASE_URL requires WS_VALKEY_URL".into());
        }
        let presence = if gateway {
            presence_settings(messages_base_url.is_some())?
        } else {
            None
        };
        let (host, port) = listen_address()?;
        if matches!(kafka, Some(KafkaSettings::Loopback(_)))
            && !host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        {
            return Err("isolated Kafka requires a loopback HOST".into());
        }
        Ok(Self {
            host,
            port,
            environment: default("APP_ENVIRONMENT", "development")?,
            service_name: default("SERVICE_NAME", "andruha-websocket-gateway-service")?,
            version: default("APP_VERSION", env!("CARGO_PKG_VERSION"))?,
            dev_logs: flag("DEV_LOGS", true)?,
            log_level: default("LOG_LEVEL", "INFO")?,
            mute_loggers: default("MUTE_LOGGERS", "")?,
            websocket,
            kafka,
            valkey_url,
            messages_base_url,
            presence,
            receipts_enabled: gateway && flag("MESSAGING_RECEIPT_WRITES_ENABLED", false)?,
            attachments_enabled: gateway && flag("WS_MESSAGE_ATTACHMENTS_ENABLED", false)?,
        })
    }
}

fn presence_settings(has_messages: bool) -> Result<Option<PresenceSettings>, ServiceError> {
    let Some(service_token) = value("WS_PROFILE_PRESENCE_TOKEN")?.filter(|token| !token.is_empty())
    else {
        return Ok(None);
    };
    let profile_base_url = value("WS_PROFILE_BASE_URL")?
        .filter(|url| !url.is_empty())
        .ok_or("WS_PROFILE_PRESENCE_TOKEN requires WS_PROFILE_BASE_URL")?;
    if !has_messages {
        return Err("WS_PROFILE_PRESENCE_TOKEN requires WS_MESSAGES_BASE_URL".into());
    }
    Ok(Some(PresenceSettings {
        profile_base_url,
        service_token,
    }))
}

pub(crate) fn dispatcher_group() -> Result<String, ServiceError> {
    let group = default("WS_KAFKA_DISPATCHER_GROUP", "andruha-ws-events-v1")?;
    if group.trim().is_empty() {
        return Err("WS_KAFKA_DISPATCHER_GROUP cannot be empty".into());
    }
    Ok(group)
}

fn websocket_settings() -> Result<Option<WebsocketSettings>, ServiceError> {
    let origins = value("WS_ALLOWED_ORIGINS")?;
    let keys = value("JWT_PUBLIC_KEYS")?;
    Ok(match (origins, keys) {
        (None, None) => None,
        (Some(origins), Some(keys)) => Some(WebsocketSettings {
            origins,
            key_paths: serde_json::from_str(&keys)
                .map_err(|_| "JWT_PUBLIC_KEYS must map key IDs to PEM file paths")?,
            issuer: default("JWT_ISSUER", "andruha-identity-service")?,
        }),
        _ => return Err("WebSocket requires WS_ALLOWED_ORIGINS and JWT_PUBLIC_KEYS".into()),
    })
}

pub(crate) fn valkey_url() -> Result<Option<String>, ServiceError> {
    Ok(value("WS_VALKEY_URL")?.filter(|url| !url.is_empty()))
}

pub(crate) fn listen_address() -> Result<(String, u16), ServiceError> {
    let host = default("HOST", "127.0.0.1")?;
    let port = default("PORT", "8004")?
        .parse()
        .map_err(|_| "invalid PORT")?;
    if port == 0 {
        return Err("PORT must be between 1 and 65535".into());
    }
    Ok((host, port))
}

fn kafka_settings() -> Result<Option<KafkaSettings>, ServiceError> {
    let Some(servers) = value("WS_KAFKA_BOOTSTRAP_SERVERS")?.filter(|raw| !raw.trim().is_empty())
    else {
        return Ok(None);
    };
    let servers: Vec<_> = servers
        .split(',')
        .map(|address| address.trim().to_owned())
        .collect();
    if servers.iter().any(String::is_empty) {
        return Err("WS_KAFKA_BOOTSTRAP_SERVERS contains an empty address".into());
    }
    if flag("KAFKA_ALLOW_LOCAL_PLAINTEXT", false)? {
        return Ok(Some(KafkaSettings::Loopback(servers)));
    }
    let username = required("KAFKA_SASL_USERNAME")?;
    let password = required("KAFKA_SASL_PASSWORD")?;
    let mechanism = value("KAFKA_SASL_MECHANISM")?
        .filter(|raw| !raw.is_empty())
        .unwrap_or_else(|| "SCRAM-SHA-512".to_owned());
    let ca = value("KAFKA_SSL_CA_FILE")?
        .filter(|raw| !raw.is_empty())
        .map(PathBuf::from);
    Ok(Some(KafkaSettings::Scram {
        servers,
        username,
        password,
        mechanism,
        ca,
    }))
}

fn value(name: &str) -> Result<Option<String>, ServiceError> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(format!("{name} must be UTF-8").into()),
    }
}

fn default(name: &str, fallback: &str) -> Result<String, ServiceError> {
    Ok(value(name)?.unwrap_or_else(|| fallback.to_owned()))
}

fn required(name: &str) -> Result<String, ServiceError> {
    value(name)?
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{name} is required for SASL_SSL").into())
}

fn flag(name: &str, fallback: bool) -> Result<bool, ServiceError> {
    let Some(raw) = value(name)? else {
        return Ok(fallback);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(format!("{name} must be a boolean").into()),
    }
}
