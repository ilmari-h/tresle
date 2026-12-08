use super::run::{self, Leave};
use crate::{
    api::{Api, RunStatus, RunSummary},
    screen::Closed,
    style::{self, FRAME_MS},
    tui::{self, Poller, Terminal},
};
use anyhow::Result;
use ratatui::{
    Frame,
    crossterm::event::{self, Event, KeyCode, KeyEventKind},
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Cell, Paragraph, Row, Table, TableState},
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

    fn next(self) -> Self {
        let index = Self::ALL.iter().position(|show| *show == self).unwrap_or(0);
        Self::ALL[(index + 1) % Self::ALL.len()]
    }

    fn matches(self, status: RunStatus) -> bool {
        match self {
            Self::All => true,
            Self::Failed => status == RunStatus::Failed,
            Self::Successful => status == RunStatus::Completed,
        }
    }
}

struct List {
    show: Show,
    search: String,
    /// True while the keys go into `search`.
    typing: bool,
    /// The run ID of the selected row. The selection stays on this run when the list reloads.
    selected: Option<String>,
    table: TableState,
}

impl List {
    fn visible(&self, runs: &[RunSummary]) -> Vec<RunSummary> {
        let search = self.search.to_lowercase();
        runs.iter()
            .filter(|run| self.show.matches(run.status))
            .filter(|run| search.is_empty() || text_of(run).contains(&search))
            .cloned()
            .collect()
    }

    /// Selects the row of `selected`, or the row at the old position if that run is not visible.
    fn sync(&mut self, runs: &[RunSummary]) {
        let index = self
            .selected
            .as_ref()
            .and_then(|id| runs.iter().position(|run| &run.run_id == id))
            .or(self.table.selected())
            .unwrap_or(0);
        self.select(runs, index);
    }

    fn select(&mut self, runs: &[RunSummary], index: usize) {
        if runs.is_empty() {
            self.table.select(None);
            return;
        }
        let index = index.min(runs.len() - 1);
        self.table.select(Some(index));
        self.selected = Some(runs[index].run_id.clone());
    }

    fn step(&mut self, runs: &[RunSummary], by: isize) {
        let index = self.table.selected().unwrap_or(0) as isize + by;
        self.select(runs, index.max(0) as usize);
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

/// `tresle watch` with no run ID: the runs of the project, newest first. Enter or `l` opens the
/// run screen of the selected run.
pub fn browse(api: &Api, interval: Duration, limit: usize) -> Result<()> {
    let mut terminal = Terminal::open();
    let poller = Poller::start(interval, {
        let api = api.clone();
        move || {
            let api = api.clone();
            async move { api.runs(limit).await }
        }
    });
    let mut list = List {
        show: Show::All,
        search: String::new(),
        typing: false,
        selected: None,
        table: TableState::default(),
    };
    let mut frame_index: u64 = 0;
    loop {
        let (runs, status, placeholder) = {
            let loaded = poller.latest();
            let runs = loaded.data().map(|runs| list.visible(runs));
            (runs, loaded.status(), loaded.placeholder(frame_index))
        };
        let runs = runs.unwrap_or_default();
        list.sync(&runs);
        let mut height = 0;
        terminal.0.draw(|frame| {
            height = draw(frame, &mut list, &runs, &status, placeholder, frame_index);
        })?;

        if event::poll(Duration::from_millis(FRAME_MS))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            if tui::is_interrupt(&key) {
                return Ok(());
            }
            let page = height.max(1) as isize;
            match key.code {
                KeyCode::Down => list.step(&runs, 1),
                KeyCode::Up => list.step(&runs, -1),
                KeyCode::PageDown => list.step(&runs, page),
                KeyCode::PageUp => list.step(&runs, -page),
                KeyCode::Tab => list.show = list.show.next(),
                KeyCode::BackTab => list.show = list.show.next().next(),
                KeyCode::Enter if list.typing => list.typing = false,
                KeyCode::Esc if list.typing => {
                    list.typing = false;
                    list.search.clear();
                }
                KeyCode::Backspace if list.typing => {
                    list.search.pop();
                }
                KeyCode::Char(c) if list.typing => list.search.push(c),
                KeyCode::Enter | KeyCode::Right | KeyCode::Char('l') => {
                    let Some(run_id) = list.selected.clone().filter(|_| !runs.is_empty()) else {
                        continue;
                    };
                    let closed = run::screen(&mut terminal.0, api, &run_id, interval, Leave::Back)?;
                    if let Closed::Interrupted(_) = closed {
                        return Ok(());
                    }
                }
                KeyCode::Char('/') => list.typing = true,
                KeyCode::Esc if !list.search.is_empty() => list.search.clear(),
                KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                KeyCode::Char('j') => list.step(&runs, 1),
                KeyCode::Char('k') => list.step(&runs, -1),
                KeyCode::Char(' ') => list.step(&runs, page),
                KeyCode::Home | KeyCode::Char('g') => list.select(&runs, 0),
                KeyCode::End | KeyCode::Char('G') => list.select(&runs, usize::MAX),
                KeyCode::Char('s') => list.show = list.show.next(),
                _ => {}
            }
        }
        frame_index += 1;
    }
}

/// Returns the number of table rows that fit.
fn draw(
    frame: &mut Frame,
    list: &mut List,
    runs: &[RunSummary],
    status: &str,
    placeholder: Vec<Line<'static>>,
    frame_index: u64,
) -> usize {
    let footer = if list.typing {
        "type to search · enter done · esc clear"
    } else {
        "↑↓ jk move · enter l open · / search · tab show · q quit"
    };
    let title = format!("runs  {} shown", runs.len());
    let body = tui::chrome(frame, &title, status, footer);
    let [filters, _, table_area] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
    ])
    .areas(body);
    frame.render_widget(Paragraph::new(filter_line(list)), filters);

    if !placeholder.is_empty() {
        frame.render_widget(Paragraph::new(placeholder), table_area);
        return 0;
    }
    if runs.is_empty() {
        let text = if list.search.is_empty() && list.show == Show::All {
            "  No runs."
        } else {
            "  No runs match."
        };
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(text, style::dim()))),
            table_area,
        );
        return 0;
    }
    frame.render_stateful_widget(table(runs, frame_index), table_area, &mut list.table);
    table_area.height.saturating_sub(1) as usize
}

fn filter_line(list: &List) -> Line<'static> {
    let mut spans = vec![Span::styled(" show ", style::dim())];
    for show in Show::ALL {
        let name = format!(" {} ", show.name());
        spans.push(if show == list.show {
            Span::styled(name, Style::new().add_modifier(Modifier::REVERSED))
        } else {
            Span::styled(name, style::dim())
        });
    }
    spans.push(Span::styled("   search ", style::dim()));
    if list.typing {
        spans.push(Span::raw(list.search.clone()));
        spans.push(Span::styled("▏", style::label()));
    } else if list.search.is_empty() {
        spans.push(Span::styled("press /", style::dim()));
    } else {
        spans.push(Span::raw(list.search.clone()));
    }
    Line::from(spans)
}

fn table(runs: &[RunSummary], frame_index: u64) -> Table<'static> {
    let run_width = runs.iter().map(|run| run.run_id.len()).max().unwrap_or(0);
    let header = Row::new([
        "status",
        "run",
        "workflow or task",
        "steps",
        "duration",
        "started",
    ])
    .style(style::dim());
    let rows = runs.iter().map(|run| {
        let steps = format!("{}/{}", run.completed, run.total);
        Row::new(vec![
            Cell::from(Line::from(vec![
                style::run_icon(run.status, Some(frame_index)),
                Span::raw(" "),
                style::run_status(run.status),
            ])),
            Cell::from(Span::styled(run.run_id.clone(), style::id())),
            Cell::from(run.workflow_id.clone()),
            Cell::from(
                Line::from(Span::styled(
                    steps,
                    if run.status == RunStatus::Failed {
                        style::bad()
                    } else {
                        style::dim()
                    },
                ))
                .right_aligned(),
            ),
            Cell::from(
                Line::from(Span::styled(
                    style::duration(run.duration_ms()),
                    style::dim(),
                ))
                .right_aligned(),
            ),
            Cell::from(Span::styled(
                format!(
                    "{} ago",
                    style::duration(style::age_ms(&run.started_at) as u64)
                ),
                style::dim(),
            )),
        ])
    });
    Table::new(
        rows,
        [
            Constraint::Length(11),
            Constraint::Length(run_width as u16),
            Constraint::Fill(1),
            Constraint::Length(7),
            Constraint::Length(9),
            Constraint::Length(12),
        ],
    )
    .header(header)
    .column_spacing(2)
    .row_highlight_style(Style::new().bg(Color::DarkGray))
    .highlight_symbol("▶ ")
    .highlight_spacing(ratatui::widgets::HighlightSpacing::Always)
}
