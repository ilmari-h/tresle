use crate::{
    api::{Api, RunDetail},
    screen::{Closed, Screen},
    style, views,
};
use anyhow::Result;
use ratatui::DefaultTerminal;
use std::{future::Future, io::IsTerminal, process::ExitCode, time::Duration};

/// How the run screen ends.
#[derive(Clone, Copy)]
pub enum Leave {
    /// The screen closes when the run finishes. `q` quits.
    Quit,
    /// The screen stays open after the run finishes. `q` and `h` go back to the caller.
    Back,
}

/// The live view of one run in `terminal`.
pub fn screen(
    terminal: &mut DefaultTerminal,
    api: &Api,
    run_id: &str,
    interval: Duration,
    leave: Leave,
) -> Result<Closed<RunDetail>> {
    let (done, back): (fn(&RunDetail) -> bool, _) = match leave {
        Leave::Quit => (|run| run.summary.status.is_finished(), false),
        Leave::Back => (|_| false, true),
    };
    Screen {
        title: format!("run {run_id}"),
        interval,
        done,
        back,
    }
    .run(terminal, loader(api, run_id), |run, frame| {
        views::run::lines(run, Some(frame))
    })
}

/// `tresle watch <run_id>`: the run screen until the run finishes, then the run on stdout.
/// Without a terminal, or with `json`, it polls with no screen.
pub async fn watch(api: &Api, run_id: &str, interval: Duration, json: bool) -> Result<ExitCode> {
    // TODO: get run updates pushed (webhooks) instead of polling the run status.
    let load = loader(api, run_id);
    // A wrong run ID fails here, before the screen opens.
    let first = load().await?;
    let run = if first.summary.status.is_finished() {
        Some(first)
    } else if std::io::stdout().is_terminal() && !json {
        let mut terminal = crate::tui::Terminal::open();
        match screen(&mut terminal.0, api, run_id, interval, Leave::Quit)? {
            Closed::Done(run) => Some(run),
            Closed::Left(run) | Closed::Interrupted(run) => run,
        }
    } else {
        loop {
            let run = load().await?;
            if run.summary.status.is_finished() {
                break Some(run);
            }
            tokio::time::sleep(interval).await;
        }
    };
    let Some(run) = run else {
        return Ok(ExitCode::SUCCESS);
    };
    if json {
        return crate::print_json(api, &crate::api::run_path(run_id)).await;
    }
    style::print(&views::run::lines(&run, None));
    Ok(crate::exit_code(&run))
}

fn loader(
    api: &Api,
    run_id: &str,
) -> impl Fn() -> std::pin::Pin<Box<dyn Future<Output = Result<RunDetail>> + Send>> + Send + 'static
{
    let api = api.clone();
    let run_id = run_id.to_owned();
    move || {
        let api = api.clone();
        let run_id = run_id.clone();
        Box::pin(async move { api.run(&run_id).await })
    }
}
