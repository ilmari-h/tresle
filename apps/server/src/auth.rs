use crate::{
    ServerError,
    http::error,
    state::{AppState, ProjectConnection},
};
use axum::{
    extract::FromRequestParts,
    http::{StatusCode, request::Parts},
    response::Response,
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{DecodePrivateKey, EncodePrivateKey, EncodePublicKey, spki::der::pem::LineEnding},
};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tresle_results_store::ProjectId;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Mints project tokens. Reads no project data.
    Admin,
    /// Reads and triggers the runs of one project.
    Project,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Claims {
    pub role: Role,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    pub jti: String,
    /// Unix seconds.
    pub iat: u64,
    /// Unix seconds.
    pub exp: u64,
}

/// The Ed25519 key pair that signs and checks all tokens of the server.
pub struct Keys {
    encoding: EncodingKey,
    decoding: DecodingKey,
}

impl Keys {
    /// A new key as a PKCS#8 PEM file.
    pub fn generate_pem() -> Result<String, ServerError> {
        let mut seed = [0u8; 32];
        getrandom::fill(&mut seed).map_err(|error| ServerError::Config(error.to_string()))?;
        let pem = SigningKey::from_bytes(&seed)
            .to_pkcs8_pem(LineEnding::LF)
            .map_err(|error| ServerError::Config(error.to_string()))?;
        Ok(pem.to_string())
    }

    /// `pem` is a PKCS#8 Ed25519 private key.
    pub fn from_pem(pem: &str) -> Result<Self, ServerError> {
        let invalid = |error: String| ServerError::Config(format!("invalid signing key: {error}"));
        let signing =
            SigningKey::from_pkcs8_pem(pem).map_err(|error| invalid(error.to_string()))?;
        let public = signing
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Self {
            encoding: EncodingKey::from_ed_pem(pem.as_bytes())
                .map_err(|error| invalid(error.to_string()))?,
            decoding: DecodingKey::from_ed_pem(public.as_bytes())
                .map_err(|error| invalid(error.to_string()))?,
        })
    }

    pub fn mint(
        &self,
        role: Role,
        project: Option<ProjectId>,
        ttl: Duration,
    ) -> Result<(String, Claims), ServerError> {
        let iat = unix_now();
        let claims = Claims {
            role,
            project,
            jti: nanoid::nanoid!(),
            iat,
            exp: iat + ttl.as_secs().max(1),
        };
        let token =
            jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, &self.encoding)
                .map_err(|error| ServerError::Config(format!("cannot sign the token: {error}")))?;
        Ok((token, claims))
    }

    /// Checks the signature and the expiry time.
    fn verify(&self, token: &str) -> Option<Claims> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.leeway = 0;
        validation.set_required_spec_claims(&["exp"]);
        jsonwebtoken::decode::<Claims>(token, &self.decoding, &validation)
            .ok()
            .map(|data| data.claims)
    }
}

pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

/// The checked bearer token of a request. A missing, invalid, or expired token gives 401.
pub(crate) enum Caller {
    Admin,
    Project {
        project: Arc<ProjectConnection>,
        /// Unix seconds.
        expires_at: u64,
    },
}

impl FromRequestParts<AppState> for Caller {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Response> {
        let claims = verified_claims(parts, state)?;
        if claims.role == Role::Admin {
            return Ok(Self::Admin);
        }
        let project = claims
            .project
            .as_ref()
            .and_then(|id| state.projects.get(id))
            .ok_or_else(|| unauthorized("the project of the token does not exist"))?;
        if project
            .tokens_valid_after
            .is_some_and(|after| claims.iat < after)
        {
            return Err(unauthorized(
                "the token was minted before tokens_valid_after",
            ));
        }
        Ok(Self::Project {
            project: project.clone(),
            expires_at: claims.exp,
        })
    }
}

impl Caller {
    /// The project of a project token. An admin token gives 403.
    pub fn project(&self) -> Result<&ProjectConnection, Response> {
        match self {
            Self::Project { project, .. } => Ok(project),
            Self::Admin => Err(error(
                StatusCode::FORBIDDEN,
                "an admin token cannot read or trigger runs",
            )),
        }
    }

    /// The time until a project token expires. Zero for an admin token.
    pub fn token_lifetime(&self) -> Duration {
        match self {
            Self::Admin => Duration::ZERO,
            Self::Project { expires_at, .. } => {
                Duration::from_secs(expires_at.saturating_sub(unix_now()))
            }
        }
    }

    pub fn admin(&self) -> Result<(), Response> {
        match self {
            Self::Admin => Ok(()),
            Self::Project { .. } => {
                Err(error(StatusCode::FORBIDDEN, "an admin token is necessary"))
            }
        }
    }
}

fn verified_claims(parts: &Parts, state: &AppState) -> Result<Claims, Response> {
    let token = parts
        .headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| unauthorized("a bearer token is necessary"))?;
    state
        .keys
        .verify(token.trim())
        .ok_or_else(|| unauthorized("the token is not valid or it expired"))
}

fn unauthorized(message: &str) -> Response {
    error(StatusCode::UNAUTHORIZED, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_minted_token_verifies_and_another_key_rejects_it() {
        let keys = Keys::from_pem(&Keys::generate_pem().unwrap()).unwrap();
        let other = Keys::from_pem(&Keys::generate_pem().unwrap()).unwrap();
        let project = ProjectId::try_from("billing").unwrap();
        let (token, _) = keys
            .mint(
                Role::Project,
                Some(project.clone()),
                Duration::from_secs(60),
            )
            .unwrap();
        let claims = keys.verify(&token).expect("the token verifies");
        assert_eq!(
            (claims.role, claims.project),
            (Role::Project, Some(project))
        );
        assert!(other.verify(&token).is_none());
        assert!(keys.verify(&format!("{token}x")).is_none());
    }

    #[test]
    fn an_expired_token_is_rejected() {
        let keys = Keys::from_pem(&Keys::generate_pem().unwrap()).unwrap();
        let claims = Claims {
            role: Role::Admin,
            project: None,
            jti: "x".into(),
            iat: 1,
            exp: 2,
        };
        let token =
            jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, &keys.encoding).unwrap();
        assert!(keys.verify(&token).is_none());
    }
}
