use super::{Cli, Context};
use crate::{
    api::{RunStatus, RunSummary},
    style::{self, Column},
};
use anyhow::Result;
use clap::{Parser, ValueEnum};
use ratatui::text::{Line, Span};
use serde_json::Value;

/// Runs, newest first.
#[derive(Parser)]
#[command(name = "runs")]
pub struct Runs {
    #[arg(long, value_enum)]
    status: Option<StatusFilter>,
    #[arg(long, default_value_t = 200)]
    limit: usize,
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

impl Cli for Runs {
    type Output = Vec<RunSummary>;

    async fn load(&self, context: &Context) -> Result<Self::Output> {
        Ok(context
            .api
            .runs(usize::MAX)
            .await?
            .into_iter()
            .filter(|run| self.status.is_none_or(|status| status.matches(run.status)))
            .take(self.limit)
            .collect())
    }

    fn json(&self, runs: &Self::Output) -> Result<Value> {
        Ok(serde_json::to_value(runs)?)
    }

    fn lines(&self, runs: &Self::Output) -> Vec<Line<'static>> {
        if runs.is_empty() {
            return vec![Line::from(Span::styled("  No runs.", style::dim()))];
        }
        table(runs, None)
    }
}

/// The runs as a table, with a header line first. `frame` animates the running icons. `None`
/// gives still icons.
pub fn table(runs: &[RunSummary], frame: Option<u64>) -> Vec<Line<'static>> {
    const COLUMNS: [Column; 6] = [
        Column::left("status"),
        Column::left("run"),
        Column::left("workflow or task"),
        Column::right("steps"),
        Column::right("duration"),
        Column::left("started"),
    ];
    let dim = |text: String| Line::from(Span::styled(text, style::dim()));
    let rows = runs
        .iter()
        .map(|run| {
            let steps_style = if run.status == RunStatus::Failed {
                style::bad()
            } else {
                style::dim()
            };
            vec![
                Line::from(vec![
                    style::run_icon(run.status, frame),
                    Span::raw(" "),
                    style::run_status(run.status),
                ]),
                Line::from(Span::styled(run.run_id.clone(), style::id())),
                Line::raw(run.workflow_id.clone()),
                Line::from(Span::styled(
                    format!("{}/{}", run.completed, run.total),
                    steps_style,
                )),
                dim(style::duration(run.duration_ms())),
                dim(format!(
                    "{} ago",
                    style::duration(style::age_ms(&run.started_at) as u64)
                )),
            ]
        })
        .collect();
    style::table(&COLUMNS, rows)
}
