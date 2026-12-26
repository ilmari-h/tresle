use super::run_view::{Leave, RunView};
use crate::{
    api::{Api, RunStatus, RunSummary},
    commands::runs,
    style,
    tui::{Closed, Flow, Handled, ListRow, Loading, Tui},
};
use anyhow::Result;
use ratatui::{
    DefaultTerminal,
    crossterm::event::{KeyCode, KeyEvent},
    style::{Modifier, Style},
    text::{Line, Span},
};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Show {
    All,
    Failed,
    Successful,
}

impl Show {
    const ALL: [Self; 3] = [Self::All, Self::Failed, Self::Successful];

    fn name(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Failed => "failed",
            Self::Successful => "successful",
        }
    }

    fn step(self, by: usize) -> Self {
        let index = Self::ALL.iter().position(|show| *show == self).unwrap_or(0);
        Self::ALL[(index + by) % Self::ALL.len()]
    }

    fn matches(self, status: RunStatus) -> bool {
        match self {
            Self::All => true,
            Self::Failed => status == RunStatus::Failed,
            Self::Successful => status == RunStatus::Completed,
        }
    }
}

/// Called for each frame.
pub type Note = Box<dyn Fn() -> Line<'static> + Send>;

/// The runs of the project, newest first, with a search and a status filter. Enter or `l` opens
/// the [`RunView`] of the selected run.
pub struct RunList {
    api: Api,
    interval: Duration,
    limit: usize,
    show: Show,
    search: String,
    /// True while the keys go into `search`.
    typing: bool,
    note: Option<Note>,
}

impl RunList {
    pub fn new(api: &Api, interval: Duration, limit: usize, note: Option<Note>) -> Self {
        Self {
            api: api.clone(),
            interval,
            limit,
            show: Show::All,
            search: String::new(),
            typing: false,
            note,
        }
    }

    fn visible(&self, runs: &[RunSummary]) -> Vec<RunSummary> {
        let search = self.search.to_lowercase();
        runs.iter()
            .filter(|run| self.show.matches(run.status))
            .filter(|run| search.is_empty() || text_of(run).contains(&search))
            .cloned()
            .collect()
    }

    fn filter_line(&self) -> Line<'static> {
        let mut spans = vec![Span::styled(" show ", style::dim())];
        for show in Show::ALL {
            let name = format!(" {} ", show.name());
            spans.push(if show == self.show {
                Span::styled(name, Style::new().add_modifier(Modifier::REVERSED))
            } else {
                Span::styled(name, style::dim())
            });
        }
        spans.push(Span::styled("   search ", style::dim()));
        if self.typing {
            spans.push(Span::raw(self.search.clone()));
            spans.push(Span::styled("▏", style::label()));
        } else if self.search.is_empty() {
            spans.push(Span::styled("press /", style::dim()));
        } else {
            spans.push(Span::raw(self.search.clone()));
        }
        Line::from(spans)
    }
}

/// The lowercase text that the search looks in.
fn text_of(run: &RunSummary) -> String {
    format!(
        "{} {} {} {}",
        run.run_id,
        run.workflow_id,
        run.project_id,
        style::run_status(run.status).content
    )
    .to_lowercase()
}

impl Tui for RunList {
    type Data = Vec<RunSummary>;
    type Key = String;

    fn title(&self, runs: Option<&Vec<RunSummary>>) -> String {
        match runs {
            Some(runs) => format!("runs  {} shown", self.visible(runs).len()),
            None => "runs".to_owned(),
        }
    }

    fn interval(&self) -> Duration {
        self.interval
    }

    fn load(&self) -> impl Fn() -> Loading<Vec<RunSummary>> + Send + 'static {
        let (api, limit) = (self.api.clone(), self.limit);
        move || {
            let api = api.clone();
            Box::pin(async move { api.runs(limit).await })
        }
    }

    fn rows(&self, runs: &Vec<RunSummary>, frame: u64) -> Vec<ListRow<String>> {
        let visible = self.visible(runs);
        let lines = runs::table(&visible, Some(frame));
        visible
            .into_iter()
            .zip(lines.into_iter().skip(1))
            .map(|(run, line)| ListRow {
                key: run.run_id,
                line,
            })
            .collect()
    }

    fn header(&self, runs: &Vec<RunSummary>) -> Vec<Line<'static>> {
        let visible = self.visible(runs);
        let column_names = runs::table(&visible, None).swap_remove(0);
        let mut lines: Vec<_> = self.note.iter().map(|note| note()).collect();
        lines.extend([self.filter_line(), Line::default(), column_names]);
        lines
    }

    fn empty(&self) -> Line<'static> {
        let text = if self.search.is_empty() && self.show == Show::All {
            "  No runs."
        } else {
            "  No runs match."
        };
        Line::from(Span::styled(text, style::dim()))
    }

    fn on_key(&mut self, key: &KeyEvent) -> Handled {
        match key.code {
            KeyCode::Tab => self.show = self.show.step(1),
            KeyCode::BackTab => self.show = self.show.step(Show::ALL.len() - 1),
            KeyCode::Up | KeyCode::Down | KeyCode::PageUp | KeyCode::PageDown => {
                return Handled::No;
            }
            KeyCode::Enter if self.typing => self.typing = false,
            KeyCode::Esc if self.typing => {
                self.typing = false;
                self.search.clear();
            }
            KeyCode::Backspace if self.typing => {
                self.search.pop();
            }
            KeyCode::Char(c) if self.typing => self.search.push(c),
            KeyCode::Char('/') => self.typing = true,
            KeyCode::Char('s') => self.show = self.show.step(1),
            KeyCode::Esc if !self.search.is_empty() => self.search.clear(),
            _ => return Handled::No,
        }
        Handled::Yes
    }

    fn hints(&self) -> Vec<&'static str> {
        vec!["enter l open", "/ search", "tab show"]
    }

    fn footer(&self) -> Option<String> {
        self.typing
            .then(|| "type to search · enter done · esc clear".to_owned())
    }

    fn open(&mut self, terminal: &mut DefaultTerminal, run_id: &String) -> Result<Flow> {
        let view = RunView::new(&self.api, run_id, self.interval, Leave::Back);
        Ok(match view.show(terminal)? {
            Closed::Interrupted(_) => Flow::Quit,
            Closed::Done(_) | Closed::Left(_) => Flow::Stay,
        })
    }
}
