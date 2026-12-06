use std::{
    collections::HashMap,
    sync::OnceLock,
    time::{Duration, Instant},
};

use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::JwtVerifier;
use crate::application::ports::VerifyAccessToken;

const ISSUER: &str = "andruha-identity-service";
const AUDIENCE: &str = "andruha-websocket-gateway-service";
const USER: &str = "d1863208-e21b-49af-854c-6cb2ac3dbe01";
const CURRENT: &str = "current-key";
const PREVIOUS: &str = "previous-key";

struct SigningKeys {
    signing: EncodingKey,
    verification: DecodingKey,
}

fn keys(kid: &str) -> &'static SigningKeys {
    static CURRENT_KEYS: OnceLock<SigningKeys> = OnceLock::new();
    static PREVIOUS_KEYS: OnceLock<SigningKeys> = OnceLock::new();
    let key_pair = if kid == CURRENT {
        &CURRENT_KEYS
    } else {
        &PREVIOUS_KEYS
    };
    key_pair.get_or_init(|| {
        let private = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let signing = private.to_pkcs8_pem(LineEnding::LF).unwrap();
        let verification = private
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        SigningKeys {
            signing: EncodingKey::from_rsa_pem(signing.as_bytes()).unwrap(),
            verification: DecodingKey::from_rsa_pem(verification.as_bytes()).unwrap(),
        }
    })
}

fn verifier() -> JwtVerifier {
    let keys = [CURRENT, PREVIOUS]
        .into_iter()
        .map(|kid| (kid.into(), keys(kid).verification.clone()))
        .collect();
    JwtVerifier::new(keys, ISSUER).unwrap()
}

fn access_header(kid: &str) -> Header {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(kid.into());
    header.typ = Some("at+jwt".into());
    header
}

fn claims() -> Value {
    json!({
        "iss": ISSUER,
        "sub": USER,
        "aud": ["andruha-messages-dialogues-service", AUDIENCE],
        "exp": get_current_timestamp() + 120,
    })
}

#[test]
fn accepts_rotated_identity_keys_and_creates_a_session_for_the_subject() {
    let verifier = verifier();
    let subject = Uuid::parse_str(USER).unwrap();
    for kid in [CURRENT, PREVIOUS] {
        let token = encode(&access_header(kid), &claims(), &keys(kid).signing).unwrap();
        let before = Instant::now();
        let session = verifier.verify(&token).unwrap();
        assert_eq!(session.actor_id, subject);
        assert!(session.expires_at > before);
        assert!(session.expires_at <= Instant::now() + Duration::from_secs(120));
    }
}

#[test]
fn rejects_unknown_or_absent_key_id_and_signature_for_a_different_key() {
    let verifier = verifier();
    for kid in [Some("unknown-key"), None, Some(PREVIOUS)] {
        let mut header = access_header(CURRENT);
        header.kid = kid.map(str::to_owned);
        let token = encode(&header, &claims(), &keys(CURRENT).signing).unwrap();
        assert!(verifier.verify(&token).is_none(), "kid: {kid:?}");
    }
}

#[test]
fn accepts_only_access_tokens_with_the_configured_signature_algorithm() {
    let verifier = verifier();
    let mut other_type = access_header(CURRENT);
    other_type.typ = Some("JWT".into());
    let mut other_algorithm = access_header(CURRENT);
    other_algorithm.alg = Algorithm::RS384;
    for header in [other_type, other_algorithm] {
        let token = encode(&header, &claims(), &keys(CURRENT).signing).unwrap();
        assert!(verifier.verify(&token).is_none());
    }
}

#[test]
fn denies_invalid_identity_claims_and_tokens_outside_their_validity_period() {
    let verifier = verifier();
    let header = access_header(CURRENT);
    for (field, invalid) in [
        ("iss", json!("other-issuer")),
        ("aud", json!(["andruha-messages-dialogues-service"])),
        ("sub", json!("non-uuid-subject")),
        ("exp", json!(get_current_timestamp() - 10)),
        ("nbf", json!(get_current_timestamp() + 60)),
    ] {
        let mut token_claims = claims();
        token_claims[field] = invalid;
        let token = encode(&header, &token_claims, &keys(CURRENT).signing).unwrap();
        assert!(verifier.verify(&token).is_none(), "claim: {field}");
    }
    for field in ["iss", "aud", "sub", "exp"] {
        let mut token_claims = claims();
        token_claims.as_object_mut().unwrap().remove(field);
        let token = encode(&header, &token_claims, &keys(CURRENT).signing).unwrap();
        assert!(verifier.verify(&token).is_none(), "missing claim: {field}");
    }
}

#[test]
fn rejects_an_oversized_signed_access_token() {
    let mut token_claims = claims();
    token_claims["padding"] = json!("x".repeat(8192));
    let token = encode(
        &access_header(CURRENT),
        &token_claims,
        &keys(CURRENT).signing,
    )
    .unwrap();
    assert!(verifier().verify(&token).is_none());
}

#[test]
fn refuses_to_start_without_a_configured_issuer_and_named_identity_keys() {
    let key = keys(CURRENT).verification.clone();
    assert!(JwtVerifier::new(HashMap::new(), ISSUER).is_err());
    assert!(JwtVerifier::new(HashMap::from([(" ".into(), key.clone())]), ISSUER).is_err());
    assert!(JwtVerifier::new(HashMap::from([(CURRENT.into(), key)]), " ").is_err());
}
