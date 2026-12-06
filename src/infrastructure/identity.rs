use std::{
    collections::HashMap,
    time::{Duration, Instant, UNIX_EPOCH},
};

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use uuid::Uuid;

use crate::{application::ports::VerifyAccessToken, domain::Session};

#[cfg(test)]
mod tests;

const AUDIENCE: &str = "andruha-websocket-gateway-service";
const ACCESS_TOKEN_TYPE: &str = "at+jwt";
const MAX_TOKEN_BYTES: usize = 8 * 1024;

pub(crate) struct JwtVerifier {
    keys: HashMap<String, DecodingKey>,
    validation: Validation,
}

#[derive(Deserialize)]
struct Claims {
    sub: Uuid,
    exp: u64,
}

impl JwtVerifier {
    pub fn new(keys: HashMap<String, DecodingKey>, issuer: &str) -> Result<Self, &'static str> {
        if keys.is_empty() || keys.keys().any(|kid| kid.trim().is_empty()) {
            return Err("JWT_PUBLIC_KEYS must contain keys with non-empty IDs");
        }
        if issuer.trim().is_empty() {
            return Err("JWT_ISSUER must not be empty");
        }
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[AUDIENCE]);
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp"]);
        validation.leeway = 0;
        validation.validate_nbf = true;
        Ok(Self { keys, validation })
    }
}

impl VerifyAccessToken for JwtVerifier {
    fn verify(&self, token: &str) -> Option<Session> {
        if token.len() > MAX_TOKEN_BYTES {
            return None;
        }
        let header = decode_header(token).ok()?;
        if header.alg != Algorithm::RS256 || header.typ.as_deref() != Some(ACCESS_TOKEN_TYPE) {
            return None;
        }
        let key = self.keys.get(header.kid.as_deref()?)?;
        let claims = decode::<Claims>(token, key, &self.validation).ok()?.claims;
        let remaining = Duration::from_secs(claims.exp).checked_sub(UNIX_EPOCH.elapsed().ok()?)?;
        if remaining.is_zero() {
            return None;
        }
        Some(Session {
            actor_id: claims.sub,
            expires_at: Instant::now().checked_add(remaining)?,
        })
    }
}
