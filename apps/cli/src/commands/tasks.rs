use super::{Cli, Context};
use crate::{
    api::{self, TaskQueue},
    style::{self, Column},
};
use anyhow::Result;
use clap::Parser;
use ratatui::text::{Line, Span};
use serde_json::Value;

/// Task versions, with their queues and live workers.
#[derive(Parser)]
#[command(name = "tasks")]
pub struct Tasks {}

const COLUMNS: [Column; 5] = [
    Column::left("task"),
    Column::left("version"),
    Column::right("pending"),
    Column::right("in progress"),
    Column::right("workers"),
];

impl Cli for Tasks {
    type Output = (Value, Vec<TaskQueue>);

    async fn load(&self, context: &Context) -> Result<Self::Output> {
        context.api.raw_list(&api::tasks_path(), "tasks").await
    }

    fn json(&self, (raw, _): &Self::Output) -> Result<Value> {
        Ok(raw.clone())
    }

    fn lines(&self, (_, tasks): &Self::Output) -> Vec<Line<'static>> {
        if tasks.is_empty() {
            return vec![Line::from(Span::styled("  No tasks.", style::dim()))];
        }
        let cell = |text: String, style| Line::from(Span::styled(text, style));
        let rows = tasks
            .iter()
            .map(|task| {
                vec![
                    cell(task.task_id.clone(), style::id()),
                    cell(format!("v{}", task.version), style::version()),
                    cell(task.pending.to_string(), style::dim()),
                    cell(task.in_progress.to_string(), style::dim()),
                    cell(
                        task.workers.to_string(),
                        if task.workers == 0 {
                            style::warn()
                        } else {
                            style::dim()
                        },
                    ),
                ]
            })
            .collect();
        style::table(&COLUMNS, rows)
    }
}
