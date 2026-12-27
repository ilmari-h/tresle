use super::AppState;
use crate::{
    ServerError,
    auth::{Claims, Role},
};
use serde::Serialize;
use std::time::Duration;
use tresle_results_store::ProjectId;
use utoipa::ToSchema;

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MintedToken {
    pub token: String,
    /// RFC 3339.
    pub expires_at: String,
}

pub(crate) enum MintError {
    UnknownProject,
    Sign(ServerError),
}

impl AppState {
    /// A new project token for `project`, valid for `ttl`.
    pub(crate) fn mint_token(
        &self,
        project: ProjectId,
        ttl: Duration,
    ) -> Result<MintedToken, MintError> {
        if !self.projects.contains_key(&project) {
            return Err(MintError::UnknownProject);
        }
        let (token, Claims { exp, .. }) = self
            .keys
            .mint(Role::Project, Some(project), ttl)
            .map_err(MintError::Sign)?;
        let expires_at = chrono::DateTime::<chrono::Utc>::from_timestamp(exp as i64, 0)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_default();
        Ok(MintedToken { token, expires_at })
    }
}
