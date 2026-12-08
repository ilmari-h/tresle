mod api;
mod screen;
mod style;
mod tui;
mod views;
mod watch;

use anyhow::{Result, bail};
use api::{Api, RunDetail, RunStatus, RunSummary};
use clap::{Parser, Subcommand, ValueEnum};
use std::{io::IsTerminal, process::ExitCode, time::Duration};

/// Inspect the workers, tasks, and runs of a tresle server.
#[derive(Parser)]
#[command(name = "tresle", version)]
struct Cli {
    /// The URL of the tresle server.
    #[arg(
        long,
        global = true,
        env = "TRESLE_SERVER",
        default_value = "http://localhost:3000"
    )]
    server: String,
    /// A project token, or an admin token for `token create`.
    #[arg(long, global = true, env = "TRESLE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Print the raw API response as JSON.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Live workers, with their tasks and workflows.
    Workers,
    /// Task versions, with their queues and live workers.
    Tasks,
    /// Runs, newest first.
    Runs {
        #[arg(long, value_enum)]
        status: Option<StatusFilter>,
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },
    /// One run, with its steps and its result.
    Run { run_id: String },
    /// Tokens for the API.
    #[command(subcommand)]
    Token(TokenCommand),
    /// One run, updated until it ends. Exits with 1 if the run fails.
    /// With no run ID: all runs, newest first. Select a run to watch it.
    Watch {
        run_id: Option<String>,
        /// Milliseconds between two polls.
        #[arg(long, default_value_t = 1000)]
        interval: u64,
        /// The most runs that the list without a run ID shows.
        #[arg(long, default_value_t = 1000)]
        limit: usize,
    },
}

#[derive(Subcommand)]
enum TokenCommand {
    /// Mints a project token. Needs an admin token.
    Create {
        project: String,
        /// For example `90d` or `12h`.
        #[arg(long, default_value = "90d")]
        ttl: String,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum StatusFilter {
    Queued,
    Running,
    Completed,
    Failed,
}

impl StatusFilter {
    fn matches(self, status: RunStatus) -> bool {
        matches!(
            (self, status),
            (Self::Queued, RunStatus::Queued)
                | (Self::Running, RunStatus::Running)
                | (Self::Completed, RunStatus::Completed)
                | (Self::Failed, RunStatus::Failed)
        )
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("\x1b[31merror:\x1b[0m {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    let api = Api::new(&cli.server, cli.token.clone());
    match cli.command {
        Command::Workers => {
            if cli.json {
                return print_json(&api, &api::workers_path()).await;
            }
            style::print(&views::workers::lines(&api.workers().await?));
            Ok(ExitCode::SUCCESS)
        }
        Command::Tasks => {
            if cli.json {
                return print_json(&api, &api::tasks_path()).await;
            }
            style::print(&views::tasks::lines(&api.tasks().await?));
            Ok(ExitCode::SUCCESS)
        }
        Command::Runs { status, limit } => {
            let runs: Vec<RunSummary> = api
                .runs(usize::MAX)
                .await?
                .into_iter()
                .filter(|run| status.is_none_or(|s| s.matches(run.status)))
                .take(limit)
                .collect();
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&runs)?);
            } else {
                style::print(&views::runs::lines(&runs));
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Token(TokenCommand::Create { project, ttl }) => {
            let minted = api.mint_token(&project, &ttl).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&minted)?);
            } else {
                println!("{}", minted.token);
                eprintln!("expires at {}", minted.expires_at);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Run { run_id } => {
            if cli.json {
                return print_json(&api, &api::run_path(&run_id)).await;
            }
            let run = api.run(&run_id).await?;
            style::print(&views::run::lines(&run, None));
            Ok(exit_code(&run))
        }
        Command::Watch {
            run_id,
            interval,
            limit,
        } => {
            let interval = Duration::from_millis(interval.max(100));
            if let Some(run_id) = run_id {
                return watch::watch(&api, &run_id, interval, cli.json).await;
            }
            if cli.json || !std::io::stdout().is_terminal() {
                bail!(
                    "`tresle watch` needs a run ID without a terminal or with --json. Use `tresle runs` to list the runs."
                );
            }
            watch::browse(&api, interval, limit)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

pub(crate) async fn print_json(api: &Api, path: &str) -> Result<ExitCode> {
    let value = api.raw(path).await?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn exit_code(run: &RunDetail) -> ExitCode {
    if run.summary.status == RunStatus::Failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
