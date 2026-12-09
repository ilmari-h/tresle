use super::{Cli, Context};
use crate::{
    api::{self, Worker},
    style::{self, branch},
};
use anyhow::Result;
use clap::Parser;
use ratatui::text::{Line, Span};
use serde_json::Value;

/// Live workers, with their tasks and workflows.
#[derive(Parser)]
#[command(name = "workers")]
pub struct Workers {}

impl Cli for Workers {
    type Output = (Value, Vec<Worker>);

    async fn load(&self, context: &Context) -> Result<Self::Output> {
        context.api.raw_list(&api::workers_path(), "workers").await
    }

    fn json(&self, (raw, _): &Self::Output) -> Result<Value> {
        Ok(raw.clone())
    }

    fn lines(&self, (_, workers): &Self::Output) -> Vec<Line<'static>> {
        if workers.is_empty() {
            return vec![Line::from(Span::styled("  No live workers.", style::dim()))];
        }
        let mut lines = Vec::new();
        for (index, worker) in workers.iter().enumerate() {
            if index > 0 {
                lines.push(Line::default());
            }
            lines.push(header(worker));
            let items = worker.tasks.len() + worker.workflows.len();
            let rows = worker
                .tasks
                .iter()
                .map(|task| {
                    vec![
                        Line::from(vec![
                            Span::raw(task.task_id.clone()),
                            Span::styled(format!(" v{}", task.version), style::version()),
                        ]),
                        Line::from(Span::styled(
                            format!("{} slots", task.concurrency),
                            style::dim(),
                        )),
                    ]
                })
                .chain(worker.workflows.iter().map(|workflow| {
                    vec![
                        Line::from(vec![
                            Span::raw(workflow.workflow_id.clone()),
                            Span::styled(format!(" @{}", workflow.version), style::version()),
                        ]),
                        Line::from(Span::styled("workflow", style::dim())),
                    ]
                }))
                .collect();
            let columns = [style::Column::left(""), style::Column::left("")];
            // Skip the header line of the table: the branches take its place.
            for (item, row) in style::table(&columns, rows).into_iter().skip(1).enumerate() {
                let mut spans = vec![branch(&[], item + 1 == items)];
                spans.extend(row.spans.into_iter().skip(1));
                lines.push(Line::from(spans));
            }
        }
        lines
    }
}

fn header(worker: &Worker) -> Line<'static> {
    let late = style::age_ms(&worker.updated_at) > style::LATE_AFTER_MS;
    let mut facts = vec![worker.sdk.clone()];
    facts.extend(worker.host.clone());
    facts.push(format!("pid {}", worker.pid));
    facts.push(format!("up {}", style::duration(worker.uptime_ms)));
    if late {
        facts.push(format!(
            "last seen {} ago",
            style::duration(style::age_ms(&worker.updated_at) as u64)
        ));
    }
    Line::from(vec![
        Span::raw(" "),
        style::worker_icon(late),
        Span::raw(" "),
        Span::styled(worker.worker_id.clone(), style::id()),
        Span::styled(format!("  {}", facts.join(" · ")), style::dim()),
    ])
}
