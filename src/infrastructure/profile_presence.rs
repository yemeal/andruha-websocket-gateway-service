use std::{collections::HashMap, time::Duration};

use axum::{
    body::{Body, Bytes},
    http::{HeaderValue, Method, Request, StatusCode, header},
};
use chrono::{DateTime, SecondsFormat};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::internal_http::InternalHttp;
use crate::{
    ServiceError,
    application::ports::{LastSeenStore, PresenceOperation, PresenceUnavailable},
};

const PRESENCE_PATH: &str = "/internal/v1/presence";
const HTTP_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_REPLY_BYTES: usize = 32 * 1024;

pub(crate) struct ProfilePresence {
    http: InternalHttp,
    service_token: HeaderValue,
}

#[derive(Deserialize)]
struct SavedPresence {
    user_id: Uuid,
    last_seen_at: Option<String>,
}

impl ProfilePresence {
    pub fn new(base_url: &str, service_token: &str) -> Result<Self, ServiceError> {
        let http = InternalHttp::from_origin(base_url)
            .ok_or("WS_PROFILE_BASE_URL must be an HTTP origin")?;
        let mut service_token: HeaderValue = service_token
            .parse()
            .map_err(|_| "invalid WS_PROFILE_PRESENCE_TOKEN")?;
        service_token.set_sensitive(true);
        Ok(Self {
            http,
            service_token,
        })
    }

    async fn request(
        &self,
        method: Method,
        body: Value,
        expected: StatusCode,
    ) -> Result<Bytes, PresenceUnavailable> {
        let body = serde_json::to_vec(&body).map_err(|_| PresenceUnavailable)?;
        let request = Request::builder()
            .method(method)
            .uri(PRESENCE_PATH)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-service-token", self.service_token.clone())
            .body(Body::from(body))
            .map_err(|_| PresenceUnavailable)?;
        let (status, reply) = self
            .http
            .send(request, MAX_REPLY_BYTES, HTTP_TIMEOUT)
            .await
            .map_err(|_| PresenceUnavailable)?;
        if status != expected {
            return Err(PresenceUnavailable);
        }
        Ok(reply)
    }
}

impl LastSeenStore for ProfilePresence {
    fn read<'a>(&'a self, users: &'a [Uuid]) -> PresenceOperation<'a, HashMap<Uuid, Option<i64>>> {
        Box::pin(async move {
            let bytes = self
                .request(Method::POST, json!({"user_ids": users}), StatusCode::OK)
                .await?;
            let rows: Vec<SavedPresence> =
                serde_json::from_slice(&bytes).map_err(|_| PresenceUnavailable)?;
            rows.into_iter()
                .map(|row| {
                    let last_seen = row
                        .last_seen_at
                        .as_deref()
                        .map(DateTime::parse_from_rfc3339)
                        .transpose()
                        .map_err(|_| PresenceUnavailable)?;
                    Ok((row.user_id, last_seen.map(|stamp| stamp.timestamp_millis())))
                })
                .collect()
        })
    }

    fn record<'a>(&'a self, records: &'a [(Uuid, i64)]) -> PresenceOperation<'a, ()> {
        Box::pin(async move {
            let items = records.iter().map(|(user_id, last_seen)| {
                let stamp = DateTime::from_timestamp_millis(*last_seen).ok_or(PresenceUnavailable)?;
                Ok(json!({"user_id": user_id, "last_seen_at": stamp.to_rfc3339_opts(SecondsFormat::Millis, true)}))
            }).collect::<Result<Vec<_>, _>>()?;
            self.request(Method::PUT, json!({"items": items}), StatusCode::NO_CONTENT)
                .await?;
            Ok(())
        })
    }
}
