mod api;
mod commands;
mod live;
mod style;
mod tui;

use api::Api;
use clap::{CommandFactory, FromArgMatches};
use commands::{
    Context, Registry, dev::Dev, run::Run, runs::Runs, tasks::Tasks, token, watch::Watch,
    workers::Workers,
};
use std::process::ExitCode;

/// Inspect the workers, tasks, and runs of a tresle server.
#[derive(clap::Parser)]
#[command(name = "tresle", version)]
struct Global {
    /// The URL of the tresle server.
    #[arg(
        long,
        global = true,
        env = "TRESLE_SERVER",
        default_value = "http://localhost:8765"
    )]
    server: String,
    /// A project token, or an admin token for `token create`.
    #[arg(long, global = true, env = "TRESLE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Print the raw API response as JSON.
    #[arg(long, global = true)]
    json: bool,
}

fn registry() -> Registry {
    Registry::new(Global::command())
        .command::<Workers>()
        .command::<Tasks>()
        .command::<Runs>()
        .command::<Run>()
        .group(token::group())
        .command::<Watch>()
        .command::<Dev>()
}

#[tokio::main]
async fn main() -> ExitCode {
    // The dependencies enable two providers, and rustls panics if it must select one itself.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let registry = registry();
    let matches = registry.clap().get_matches();
    let result = async {
        let global = Global::from_arg_matches(&matches)?;
        let context = Context {
            api: Api::new(&global.server, global.token),
            json: global.json,
        };
        registry.run(matches, context).await
    };
    match result.await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("\x1b[31merror:\x1b[0m {error:#}");
            ExitCode::FAILURE
        }
    }
}
