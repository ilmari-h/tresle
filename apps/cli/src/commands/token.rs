use super::{Cli, Context, Registry};
use crate::api::MintedToken;
use anyhow::Result;
use clap::Parser;
use ratatui::text::Line;
use serde_json::Value;

/// `tresle token`: its subcommands.
pub fn group() -> Registry {
    Registry::new(clap::Command::new("token").about("Tokens for the API")).command::<Create>()
}

/// Mints a project token. Needs an admin token.
#[derive(Parser)]
#[command(name = "create")]
pub struct Create {
    project: String,
    /// For example `90d` or `12h`.
    #[arg(long, default_value = "90d")]
    ttl: String,
}

impl Cli for Create {
    type Output = MintedToken;

    async fn load(&self, context: &Context) -> Result<Self::Output> {
        context.api.mint_token(&self.project, &self.ttl).await
    }

    fn json(&self, minted: &Self::Output) -> Result<Value> {
        Ok(serde_json::to_value(minted)?)
    }

    fn lines(&self, minted: &Self::Output) -> Vec<Line<'static>> {
        vec![Line::raw(minted.token.clone())]
    }

    fn note(&self, minted: &Self::Output) -> Option<String> {
        Some(format!("expires at {}", minted.expires_at))
    }
}
