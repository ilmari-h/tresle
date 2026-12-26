mod pane;
mod steps;
mod views;

use super::{Command, Context};
use crate::{
    api, commands, style,
    tui::{Closed, Terminal, Tui},
};
use anyhow::{Result, bail};
use clap::Parser;
use std::{io::IsTerminal, process::ExitCode, time::Duration};
pub use views::run_list::Note;
use views::{
    run_list::RunList,
    run_view::{Leave, RunView},
};

/// One run, updated until it ends. Exits with 1 if the run fails.
/// With no run ID: all runs, newest first. Select a run to watch it.
#[derive(Parser)]
#[command(name = "watch")]
pub struct Watch {
    run_id: Option<String>,
    /// Milliseconds between two polls.
    #[arg(long, default_value_t = 1000)]
    interval: u64,
    /// The most runs that the list without a run ID shows.
    #[arg(long, default_value_t = 1000)]
    limit: usize,
}

impl Command for Watch {
    async fn run(self, context: &Context) -> Result<ExitCode> {
        let interval = Duration::from_millis(self.interval.max(100));
        let terminal = std::io::stdout().is_terminal() && !context.json;
        match self.run_id {
            Some(run_id) => watch_run(context, &run_id, interval, terminal).await,
            None if terminal => {
                watch_runs(&context.api, interval, self.limit, None)?;
                Ok(ExitCode::SUCCESS)
            }
            None => bail!(
                "`tresle watch` needs a run ID without a terminal or with --json. Use `tresle runs` to list the runs."
            ),
        }
    }
}

/// The list of all runs, until the user leaves it. `note` gives a line above the list.
pub fn watch_runs(
    api: &api::Api,
    interval: Duration,
    limit: usize,
    note: Option<Note>,
) -> Result<()> {
    RunList::new(api, interval, limit, note).show(&mut Terminal::open().0)?;
    Ok(())
}

/// The run screen until the run finishes, then the run on stdout. With no terminal, it polls with
/// no screen.
async fn watch_run(
    context: &Context,
    run_id: &str,
    interval: Duration,
    terminal: bool,
) -> Result<ExitCode> {
    // TODO: get run updates pushed (webhooks) instead of polling the run status.
    // A wrong run ID fails here, before the screen opens.
    let first = context.api.run_without_outputs(run_id).await?;
    if !first.summary.status.is_finished() {
        if terminal {
            let view = RunView::new(&context.api, run_id, interval, Leave::Quit);
            if let Closed::Left(_) | Closed::Interrupted(_) = view.show(&mut Terminal::open().0)? {
                return Ok(ExitCode::SUCCESS);
            }
        } else {
            while !context
                .api
                .run_without_outputs(run_id)
                .await?
                .summary
                .status
                .is_finished()
            {
                tokio::time::sleep(interval).await;
            }
        }
    }
    if context.json {
        context.print_raw(&api::run_path(run_id)).await?;
        return Ok(ExitCode::SUCCESS);
    }
    // The final print shows the result, so it needs the outputs.
    let run = context.api.run(run_id).await?;
    style::print(&commands::run::lines(&run, None));
    Ok(run.summary.status.exit_code())
}
