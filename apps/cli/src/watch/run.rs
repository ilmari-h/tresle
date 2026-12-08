use super::steps::Steps;
use crate::{
    api::{Api, RunDetail, TaskStatus, TaskView},
    style::{self, FRAME_MS},
    tui::{self, Closed, Poller, Terminal},
    views::{
        self,
        detail::{Copy, Entry},
        run::{Item, Row},
    },
};
use anyhow::Result;
use ratatui::{
    DefaultTerminal, Frame,
    crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind},
    layout::{Constraint, Layout, Rect},
    style::{Color, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Padding, Paragraph, Wrap},
};
use std::{
    collections::HashMap,
    future::Future,
    io::IsTerminal,
    pin::Pin,
    process::ExitCode,
    time::{Duration, Instant},
};

/// How the run screen ends.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Leave {
    /// The screen closes when the run finishes. `q` quits.
    Quit,
    /// The screen stays open after the run finishes. `q` and `h` go back to the caller.
    Back,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Focus {
    Tree,
    Pane,
}

struct View {
    leave: Leave,
    /// The selected row. The selection stays on this item when the run reloads.
    selected: Item,
    index: usize,
    /// The first visible line of the tree.
    offset: usize,
    pane: bool,
    focus: Focus,
    pane_scroll: u16,
    /// The greatest useful `pane_scroll`, from the last draw.
    pane_max: u16,
    /// The number of visible tree lines, from the last draw.
    height: usize,
    /// The time of the last change of `selected`.
    selected_at: Instant,
    /// The selected line of the pane, an index in `entries`.
    entry: usize,
    /// True when the next draw scrolls the pane to the selected entry.
    jump: bool,
    /// The selectable lines of the pane, from the last draw.
    entries: Vec<Entry>,
    /// A short message for the header, and the time it showed first.
    flash: Option<(String, Instant)>,
    /// Made at the first copy. It stays open, because on Linux the copied text goes away with it.
    clipboard: Option<arboard::Clipboard>,
}

/// The time that a header message stays.
const FLASH: Duration = Duration::from_secs(2);

impl View {
    fn sync(&mut self, rows: &[Row]) {
        self.index = rows
            .iter()
            .position(|row| row.item == self.selected)
            .unwrap_or(self.index)
            .min(rows.len().saturating_sub(1));
        if let Some(row) = rows.get(self.index) {
            self.selected = row.item.clone();
        }
    }

    fn select(&mut self, rows: &[Row], index: isize) {
        let index = index.clamp(0, rows.len().saturating_sub(1) as isize) as usize;
        if let Some(row) = rows.get(index)
            && row.item != self.selected
        {
            self.selected = row.item.clone();
            self.selected_at = Instant::now();
            self.pane_scroll = 0;
            self.entry = 0;
        }
        self.index = index;
    }

    /// Moves the pane selection by `by` lines that the user can select.
    fn step_entry(&mut self, by: isize) {
        let last = self.entries.len().saturating_sub(1) as isize;
        self.entry = (self.entry as isize + by).clamp(0, last) as usize;
        self.jump = true;
    }

    fn copy(&mut self) {
        let Some(entry) = self.entries.get(self.entry) else {
            return;
        };
        let name = entry.name;
        let text = match &entry.copy {
            Copy::None => return,
            Copy::Loading => {
                self.flash(format!("the {name} is still loading"));
                return;
            }
            Copy::Text(text) => text.clone(),
        };
        let copied = match &mut self.clipboard {
            Some(clipboard) => clipboard.set_text(text),
            None => arboard::Clipboard::new().and_then(|mut clipboard| {
                let copied = clipboard.set_text(text);
                self.clipboard = Some(clipboard);
                copied
            }),
        };
        match copied {
            Ok(()) => self.flash(format!("copied the {name}")),
            Err(error) => self.flash(format!("cannot copy: {error}")),
        }
    }

    fn flash(&mut self, text: String) {
        self.flash = Some((text, Instant::now()));
    }

    fn scroll_pane(&mut self, by: isize) {
        self.pane_scroll = (self.pane_scroll as isize + by).clamp(0, self.pane_max as isize) as u16;
    }

    fn footer(&self) -> String {
        let leave = match self.leave {
            Leave::Quit => "q quit",
            Leave::Back => "h q back",
        };
        match (self.pane, self.focus) {
            (false, _) => format!("↑↓ jk move · g G top bottom · p show details · {leave}"),
            (true, Focus::Tree) => {
                format!("↑↓ jk move · l details · p hide details · {leave}")
            }
            (true, Focus::Pane) => {
                let copy = match self.entries.get(self.entry).map(|entry| &entry.copy) {
                    Some(Copy::Text(_)) => " · y copy",
                    _ => "",
                };
                format!("↑↓ jk move{copy} · space page · h tree · p hide details · q quit")
            }
        }
    }
}

/// A selected row fetches its output when the selection stays on it for this long.
const SELECT_WAIT: Duration = Duration::from_millis(150);

/// The live view of one run in `terminal`: the run tree, and a side pane with the details of the
/// selected row. The loads stop when the run finishes.
///
/// The poll does not get the outputs. The screen fetches the output of a step one time:
/// - when the screen opens, for the last step if it completed,
/// - when a poll shows that a step completed,
/// - when the selection stays on a completed row with no output.
pub fn screen(
    terminal: &mut DefaultTerminal,
    api: &Api,
    run_id: &str,
    interval: Duration,
    leave: Leave,
) -> Result<Closed<RunDetail>> {
    let poller = Poller::start(
        interval,
        |run: &RunDetail| run.summary.status.is_finished(),
        light_loader(api, run_id),
    );
    let mut steps = Steps::new(api, run_id);
    // The status of each task in the previous poll. `None` before the first poll.
    let mut previous: Option<HashMap<String, TaskStatus>> = None;
    let title = format!("run {run_id}");
    let mut view = View {
        leave,
        selected: Item::Run,
        index: 0,
        offset: 0,
        pane: true,
        focus: Focus::Tree,
        pane_scroll: 0,
        pane_max: 0,
        height: 0,
        selected_at: Instant::now(),
        entry: 0,
        jump: false,
        entries: Vec::new(),
        flash: None,
        clipboard: None,
    };
    let mut frame_index: u64 = 0;
    loop {
        let (mut latest, status, placeholder) = {
            let loaded = poller.latest();
            let status = match loaded.data() {
                Some(run) if run.summary.status.is_finished() => "finished".to_owned(),
                _ => loaded.status(),
            };
            (
                loaded.data().cloned(),
                status,
                loaded.placeholder(frame_index),
            )
        };
        if leave == Leave::Quit
            && let Some(run) = latest
                .as_ref()
                .filter(|run| run.summary.status.is_finished())
        {
            return Ok(Closed::Done(run.clone()));
        }
        steps.receive();
        if let Some(run) = &mut latest {
            prefetch(&mut steps, &mut previous, run);
            steps.fill(run);
        }
        let rows = latest
            .as_ref()
            .map(|run| views::run::rows(run, Some(frame_index)))
            .unwrap_or_default();
        view.sync(&rows);
        if view.selected_at.elapsed() >= SELECT_WAIT
            && let Some(task) = latest
                .as_ref()
                .and_then(|run| views::run::output_task(run, &view.selected))
            && task.output.is_none()
        {
            steps.fetch(&task.node_id);
        }
        let status = match &view.flash {
            Some((text, at)) if at.elapsed() < FLASH => text.clone(),
            _ => status,
        };
        terminal.draw(|frame| {
            let body = tui::chrome(frame, &title, &status, &view.footer());
            match &latest {
                Some(run) => draw(frame, body, &mut view, run, rows, frame_index),
                None => frame.render_widget(Paragraph::new(placeholder.clone()), body),
            }
        })?;

        if event::poll(Duration::from_millis(FRAME_MS))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            let rows = latest
                .as_ref()
                .map(|run| views::run::rows(run, None))
                .unwrap_or_default();
            if let Some(closed) = on_key(&mut view, &rows, key) {
                return Ok(closed(latest));
            }
        }
        frame_index += 1;
    }
}

/// Fetches the steps that completed since the previous poll. On the first poll, fetches the last
/// step if it completed.
fn prefetch(
    steps: &mut Steps,
    previous: &mut Option<HashMap<String, TaskStatus>>,
    run: &RunDetail,
) {
    let completed = |task: &&TaskView| task.status == TaskStatus::Completed;
    match previous {
        None => {
            if let Some(task) = run.tasks.last().filter(completed) {
                steps.fetch(&task.node_id);
            }
        }
        Some(statuses) => {
            for task in run.tasks.iter().filter(completed) {
                if statuses.get(&task.node_id) != Some(&TaskStatus::Completed) {
                    steps.fetch(&task.node_id);
                }
            }
        }
    }
    *previous = Some(
        run.tasks
            .iter()
            .map(|task| (task.node_id.clone(), task.status))
            .collect(),
    );
}

type Close = fn(Option<RunDetail>) -> Closed<RunDetail>;

/// `Some` when the key closes the screen.
fn on_key(view: &mut View, rows: &[Row], key: KeyEvent) -> Option<Close> {
    if tui::is_interrupt(&key) {
        return Some(Closed::Interrupted);
    }
    let page = view.height.max(1) as isize;
    let index = view.index as isize;
    match (view.focus, key.code) {
        (_, KeyCode::Char('q')) => return Some(Closed::Left),
        (_, KeyCode::Char('p')) => {
            view.pane = !view.pane;
            view.focus = Focus::Tree;
        }
        (Focus::Pane, KeyCode::Esc | KeyCode::Char('h') | KeyCode::Left) => {
            view.focus = Focus::Tree;
        }
        (Focus::Pane, KeyCode::Down | KeyCode::Char('j')) => view.step_entry(1),
        (Focus::Pane, KeyCode::Up | KeyCode::Char('k')) => view.step_entry(-1),
        (Focus::Pane, KeyCode::Char('y')) => view.copy(),
        (Focus::Pane, KeyCode::PageDown | KeyCode::Char(' ')) => view.scroll_pane(page),
        (Focus::Pane, KeyCode::PageUp) => view.scroll_pane(-page),
        (Focus::Pane, KeyCode::Home | KeyCode::Char('g')) => view.pane_scroll = 0,
        (Focus::Pane, KeyCode::End | KeyCode::Char('G')) => view.pane_scroll = view.pane_max,
        (Focus::Tree, KeyCode::Esc) => return Some(Closed::Left),
        (Focus::Tree, KeyCode::Char('h') | KeyCode::Left) if view.leave == Leave::Back => {
            return Some(Closed::Left);
        }
        (Focus::Tree, KeyCode::Char('l') | KeyCode::Right | KeyCode::Enter) => {
            view.pane = true;
            view.focus = Focus::Pane;
            view.entry = 0;
            view.jump = true;
        }
        (Focus::Tree, KeyCode::Down | KeyCode::Char('j')) => view.select(rows, index + 1),
        (Focus::Tree, KeyCode::Up | KeyCode::Char('k')) => view.select(rows, index - 1),
        (Focus::Tree, KeyCode::PageDown | KeyCode::Char(' ')) => view.select(rows, index + page),
        (Focus::Tree, KeyCode::PageUp) => view.select(rows, index - page),
        (Focus::Tree, KeyCode::Home | KeyCode::Char('g')) => view.select(rows, 0),
        (Focus::Tree, KeyCode::End | KeyCode::Char('G')) => view.select(rows, isize::MAX),
        _ => {}
    }
    None
}

fn draw(
    frame: &mut Frame,
    body: Rect,
    view: &mut View,
    run: &RunDetail,
    rows: Vec<Row>,
    frame_index: u64,
) {
    let (tree_area, pane_area) = if view.pane {
        let [tree, pane] =
            Layout::horizontal([Constraint::Fill(1), Constraint::Percentage(45)]).areas(body);
        (tree, Some(pane))
    } else {
        (body, None)
    };

    // No border on the tree. The top margin puts the first row level with the first pane line,
    // and the right margin keeps the tree off the pane border.
    let inner = Rect {
        y: tree_area.y + 1,
        height: tree_area.height.saturating_sub(1),
        width: tree_area.width.saturating_sub(1),
        ..tree_area
    };
    let selected = match view.focus {
        Focus::Tree => Style::new().bg(Color::Indexed(236)),
        Focus::Pane => Style::new().bg(Color::Indexed(234)),
    };
    let row_count = rows.len();
    let mut lines: Vec<Line<'static>> = rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            if index == view.index {
                row.line.style(selected)
            } else {
                row.line
            }
        })
        .collect();
    // With no pane, the result of the run shows below the tree.
    if pane_area.is_none() {
        lines.extend(views::run::result(run));
    }
    view.height = inner.height as usize;
    if view.index < view.offset {
        view.offset = view.index;
    } else if view.index >= view.offset + view.height {
        view.offset = view.index + 1 - view.height;
    }
    if view.index + 1 == row_count {
        // On the last row, show as much of the result as fits.
        view.offset = view.offset.max(lines.len().saturating_sub(view.height));
        view.offset = view.offset.min(view.index);
    }
    frame.render_widget(Paragraph::new(lines).scroll((view.offset as u16, 0)), inner);

    let Some(pane_area) = pane_area else {
        return;
    };
    let detail = views::detail::detail(run, &view.selected, frame_index);
    let block = panel(view.focus == Focus::Pane)
        .title(Line::from(Span::styled(
            format!(" {} ", detail.title),
            style::id(),
        )))
        .padding(Padding::horizontal(1));
    let inner = block.inner(pane_area);
    // The screen row of each line after the wrap.
    let mut rows_before = Vec::with_capacity(detail.lines.len());
    let mut wrapped = 0;
    for line in &detail.lines {
        rows_before.push(wrapped);
        wrapped += line.width().max(1).div_ceil(inner.width.max(1) as usize);
    }
    view.pane_max = wrapped.saturating_sub(inner.height as usize) as u16;
    view.entry = view.entry.min(detail.entries.len().saturating_sub(1));
    if view.jump {
        if let Some(entry) = detail.entries.get(view.entry) {
            let row = rows_before[entry.line] as u16;
            let height = inner.height.max(1);
            view.pane_scroll = match entry.copy {
                // A section heading goes to the top, so that its content shows below it.
                Copy::Loading | Copy::Text(_) => row,
                Copy::None if row < view.pane_scroll => row,
                Copy::None if row >= view.pane_scroll + height => row + 1 - height,
                Copy::None => view.pane_scroll,
            };
        }
        view.jump = false;
    }
    view.pane_scroll = view.pane_scroll.min(view.pane_max);
    let mut lines = detail.lines;
    if view.focus == Focus::Pane
        && let Some(entry) = detail.entries.get(view.entry)
    {
        let line = &mut lines[entry.line];
        *line = std::mem::take(line).style(Style::new().bg(Color::Indexed(236)));
    }
    view.entries = detail.entries;
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .scroll((view.pane_scroll, 0))
            .block(block),
        pane_area,
    );
}

/// A rounded border. It is colored when the pane has the focus.
fn panel(focused: bool) -> Block<'static> {
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(if focused {
            style::label()
        } else {
            style::dim()
        })
}

/// `tresle watch <run_id>`: the run screen until the run finishes, then the run on stdout.
/// Without a terminal, or with `json`, it polls with no screen.
pub async fn watch(api: &Api, run_id: &str, interval: Duration, json: bool) -> Result<ExitCode> {
    // TODO: get run updates pushed (webhooks) instead of polling the run status.
    let load = light_loader(api, run_id);
    // A wrong run ID fails here, before the screen opens.
    let first = load().await?;
    if !first.summary.status.is_finished() {
        if std::io::stdout().is_terminal() && !json {
            let mut terminal = Terminal::open();
            let closed = screen(&mut terminal.0, api, run_id, interval, Leave::Quit)?;
            if let Closed::Left(_) | Closed::Interrupted(_) = closed {
                return Ok(ExitCode::SUCCESS);
            }
        } else {
            while !load().await?.summary.status.is_finished() {
                tokio::time::sleep(interval).await;
            }
        }
    }
    if json {
        return crate::print_json(api, &crate::api::run_path(run_id)).await;
    }
    // The final print shows the result, so it needs the outputs.
    let run = api.run(run_id).await?;
    style::print(&views::run::lines(&run, None));
    Ok(crate::exit_code(&run))
}

type Load = Pin<Box<dyn Future<Output = Result<RunDetail>> + Send>>;

fn light_loader(api: &Api, run_id: &str) -> impl Fn() -> Load + Send + 'static {
    let api = api.clone();
    let run_id = run_id.to_owned();
    move || {
        let api = api.clone();
        let run_id = run_id.clone();
        Box::pin(async move { api.run_without_outputs(&run_id).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(statuses: &[&str]) -> RunDetail {
        let tasks: Vec<_> = statuses
            .iter()
            .enumerate()
            .map(|(step, status)| {
                json!({
                    "nodeId": format!("r:{step}"), "taskId": "t", "workflowPath": ["w"],
                    "status": status, "attempt": 1
                })
            })
            .collect();
        serde_json::from_value(json!({
            "projectId": "p", "runId": "r", "workflowId": "w", "status": "running",
            "startedAt": "2026-12-08T18:00:00.000Z", "completed": 0, "failed": 0, "total": 0,
            "tasks": tasks
        }))
        .unwrap()
    }

    fn steps() -> Steps {
        Steps::new(&Api::new("http://127.0.0.1:9", None), "r")
    }

    #[tokio::test]
    async fn the_first_poll_fetches_only_the_last_completed_step() {
        let mut steps = steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "completed"]));
        assert_eq!(steps.requested(), ["r:1"]);

        let mut steps = self::steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "running"]));
        assert!(steps.requested().is_empty());
    }

    #[tokio::test]
    async fn a_later_poll_fetches_each_step_that_completed_since_the_previous_poll() {
        let mut steps = steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "retrying"]));
        prefetch(
            &mut steps,
            &mut previous,
            &run(&["completed", "completed", "completed"]),
        );
        assert_eq!(steps.requested(), ["r:1", "r:2"]);
    }
}
