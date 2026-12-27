mod pane;
mod steps;
mod views;

use super::{Command, Context};
use crate::{
    api::{self, Api},
    commands,
    live::{self, Connection, Follow, Live, Loaded},
    style,
    tui::{Closed, Terminal, Tui},
};
use anyhow::{Result, bail};
use clap::Parser;
use std::{io::IsTerminal, process::ExitCode};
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
    /// The most runs that the list without a run ID shows.
    #[arg(long, default_value_t = 1000)]
    limit: usize,
}

impl Command for Watch {
    async fn run(self, context: &Context) -> Result<ExitCode> {
        let terminal = std::io::stdout().is_terminal() && !context.json;
        match self.run_id {
            Some(run_id) => watch_run(context, &run_id, terminal).await,
            None if terminal => {
                let live = Live::start(&context.api);
                RunList::new(&context.api, &live, self.limit).show(&mut Terminal::open().0)?;
                Ok(ExitCode::SUCCESS)
            }
            None => bail!(
                "`tresle watch` needs a run ID without a terminal or with --json. Use `tresle runs` to list the runs."
            ),
        }
    }
}

/// The run screen until the run finishes, then the run on stdout. With no terminal, it waits with
/// no screen.
async fn watch_run(context: &Context, run_id: &str, terminal: bool) -> Result<ExitCode> {
    // A wrong run ID fails here, before the screen opens.
    let first = context.api.run_without_outputs(run_id).await?;
    if !first.summary.status.is_finished() {
        let live = Live::start(&context.api);
        if terminal {
            let view = RunView::new(&context.api, &live, run_id, Leave::Quit);
            if let Closed::Left(_) | Closed::Interrupted(_) = view.show(&mut Terminal::open().0)? {
                return Ok(ExitCode::SUCCESS);
            }
        } else {
            wait_until_finished(&context.api, &live, run_id).await?;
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

/// Prints a lost connection on stderr and continues. An error if the server refuses the connection.
async fn wait_until_finished(api: &Api, live: &Live, run_id: &str) -> Result<()> {
    let (api, run_id) = (api.clone(), run_id.to_owned());
    let mut follow = Follow::start(live, live::Run { api, run_id });
    loop {
        follow.changed().await?;
        match &*follow.latest() {
            Loaded::Data(run) if run.summary.status.is_finished() => return Ok(()),
            Loaded::Failed(error, _) => {
                if let Connection::Refused(_) = *live.connection().borrow() {
                    bail!("{error}");
                }
                eprintln!("{error}. Trying again.");
            }
            Loaded::Data(_) | Loaded::Waiting => {}
        }
    }
}
