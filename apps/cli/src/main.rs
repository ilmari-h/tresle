mod api;
mod screen;
mod style;
mod views;

use anyhow::Result;
use api::{Api, RunDetail, RunStatus, RunSummary};
use clap::{Parser, Subcommand, ValueEnum};
use screen::Screen;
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
    Watch {
        run_id: String,
        /// Milliseconds between two polls.
        #[arg(long, default_value_t = 1000)]
        interval: u64,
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
    Running,
    Completed,
    Failed,
}

impl StatusFilter {
    fn matches(self, status: RunStatus) -> bool {
        matches!(
            (self, status),
            (Self::Running, RunStatus::Running)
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
        Command::Watch { run_id, interval } => {
            // TODO: get run updates pushed (webhooks) instead of polling the run status.
            let interval = Duration::from_millis(interval.max(100));
            let load = {
                let api = api.clone();
                let run_id = run_id.clone();
                move || {
                    let api = api.clone();
                    let run_id = run_id.clone();
                    async move { api.run(&run_id).await }
                }
            };
            // A wrong run ID fails here, before the screen opens.
            let first = load().await?;
            let run = if first.summary.status != RunStatus::Running {
                Some(first)
            } else if std::io::stdout().is_terminal() && !cli.json {
                let screen = Screen {
                    title: format!("run {run_id}"),
                    interval,
                    done: |run: &RunDetail| run.summary.status != RunStatus::Running,
                };
                screen
                    .run(load, |run, frame| views::run::lines(run, Some(frame)))
                    .await?
            } else {
                loop {
                    let run = load().await?;
                    if run.summary.status != RunStatus::Running {
                        break Some(run);
                    }
                    tokio::time::sleep(interval).await;
                }
            };
            let Some(run) = run else {
                return Ok(ExitCode::SUCCESS);
            };
            if cli.json {
                return print_json(&api, &api::run_path(&run_id)).await;
            }
            style::print(&views::run::lines(&run, None));
            Ok(exit_code(&run))
        }
    }
}

async fn print_json(api: &Api, path: &str) -> Result<ExitCode> {
    let value = api.raw(path).await?;
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(ExitCode::SUCCESS)
}

fn exit_code(run: &RunDetail) -> ExitCode {
    if run.summary.status == RunStatus::Failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
