use super::{Closed, Copy, Entry, Pane, Poller, chrome, is_interrupt};
use crate::style::{self, FRAME_MS};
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
    future::Future,
    pin::Pin,
    time::{Duration, Instant},
};

/// One load of the data of a screen.
pub type Loading<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

/// One selectable row of the list. `key` keeps the selection on the same row when the data
/// reloads.
pub struct ListRow<K> {
    pub key: K,
    pub line: Line<'static>,
}

/// What the screen does after [`Tui::open`].
pub enum Flow {
    Stay,
    /// Close this screen too, as for Ctrl-C.
    Quit,
}

/// What [`Tui::on_key`] did with a key.
pub enum Handled {
    /// The screen did not use the key. The shared keys apply.
    No,
    Yes,
}

/// The selection background of the focused part.
const SELECTED: Color = Color::Indexed(236);
/// The selection background of the list while the pane has the focus.
const SELECTED_OUT_OF_FOCUS: Color = Color::Indexed(234);
/// The time that a header message stays.
const FLASH: Duration = Duration::from_secs(2);
/// [`Tui::tick`] gets `rested` true when the selection stays on one row for this long.
const REST: Duration = Duration::from_millis(150);

/// An interactive screen: a list of selectable rows, and a side pane with the details of the
/// selected row. The screen gives its data and its content. [`Tui::show`] polls the data, draws
/// the screen, and handles the shared keys:
///
/// - list: `j` `k` move, `g` `G` top and bottom, space and PgUp/PgDn page, `l` or Enter go to the
///   pane (or call [`Tui::open`] if there is no pane), `h` goes back if [`Tui::back`] is true,
/// - pane: `j` `k` move between the entries, `y` copies, `h` goes back to the list,
/// - both: `p` shows or hides the pane, `q` and Esc leave, Ctrl-C quits.
pub trait Tui: Sized {
    /// The data that one poll loads.
    type Data: Clone + Send + Sync + 'static;
    /// The identity of a row.
    type Key: Clone + PartialEq;

    fn title(&self, data: Option<&Self::Data>) -> String;

    /// The time between the end of one load and the start of the next.
    fn interval(&self) -> Duration;

    fn load(&self) -> impl Fn() -> Loading<Self::Data> + Send + 'static;

    /// The rows of the list, in display order.
    fn rows(&self, data: &Self::Data, frame: u64) -> Vec<ListRow<Self::Key>>;

    /// True when the data does not change any more. The poll then stops.
    fn last(_data: &Self::Data) -> bool {
        false
    }

    /// True when the screen closes with `data` as [`Closed::Done`].
    fn done(&self, _data: &Self::Data) -> bool {
        false
    }

    /// The header text after the title. `None` shows the load state.
    fn status(&self, _data: &Self::Data) -> Option<String> {
        None
    }

    /// Lines above the list that the user cannot select.
    fn header(&self, _data: &Self::Data) -> Vec<Line<'static>> {
        Vec::new()
    }

    /// Lines below the list while the pane is hidden.
    fn below(&self, _data: &Self::Data) -> Vec<Line<'static>> {
        Vec::new()
    }

    /// The text for a list with no rows.
    fn empty(&self) -> Line<'static> {
        Line::from(Span::styled("  Nothing to show.", style::dim()))
    }

    /// The side pane for the selected row. `None` for a screen with no pane.
    fn pane(&self, _data: &Self::Data, _key: &Self::Key, _frame: u64) -> Option<Pane> {
        None
    }

    /// Called on each frame before the draw. The screen can change its copy of the data, for
    /// example to add content that it loads itself. `rested` is true when the selection stays
    /// on one row.
    fn tick(&mut self, _data: &mut Self::Data, _selected: Option<&Self::Key>, _rested: bool) {}

    /// Called first for each key.
    fn on_key(&mut self, _key: &KeyEvent) -> Handled {
        Handled::No
    }

    /// Footer hints of the screen, for example `/ search`.
    fn hints(&self) -> Vec<&'static str> {
        Vec::new()
    }

    /// A footer in place of the shared footer, for example while the user types.
    fn footer(&self) -> Option<String> {
        None
    }

    /// True when `h` goes back to the screen that opened this one.
    fn back(&self) -> bool {
        false
    }

    /// Called for `l` and Enter on a row of a screen with no pane, for example to open a screen.
    fn open(&mut self, _terminal: &mut DefaultTerminal, _key: &Self::Key) -> Result<Flow> {
        Ok(Flow::Stay)
    }

    /// Shows the screen in `terminal` until the user leaves or [`Tui::done`] is true.
    fn show(mut self, terminal: &mut DefaultTerminal) -> Result<Closed<Self::Data>> {
        let poller = Poller::start(self.interval(), Self::last, self.load());
        let mut state = State::<Self::Key>::new();
        let mut frame_index: u64 = 0;
        loop {
            let (mut data, load_status, placeholder) = {
                let loaded = poller.latest();
                (
                    loaded.data().cloned(),
                    loaded.status(),
                    loaded.placeholder(frame_index),
                )
            };
            if let Some(data) = data.as_ref().filter(|data| self.done(data)) {
                return Ok(Closed::Done(data.clone()));
            }
            let rested = state.selected_at.elapsed() >= REST;
            if let Some(data) = &mut data {
                self.tick(data, state.selected.as_ref(), rested);
            }
            let rows = data
                .as_ref()
                .map(|data| self.rows(data, frame_index))
                .unwrap_or_default();
            state.sync(&rows);
            let pane = match (&data, &state.selected) {
                (Some(data), Some(key)) => self.pane(data, key, frame_index),
                _ => None,
            };
            state.has_pane = pane.is_some();
            if !state.has_pane {
                state.focus = Focus::List;
            }
            let status = match (&state.flash, &data) {
                (Some((text, at)), _) if at.elapsed() < FLASH => text.clone(),
                (_, Some(data)) => self.status(data).unwrap_or(load_status),
                _ => load_status,
            };
            let footer = self
                .footer()
                .unwrap_or_else(|| state.footer(&self.hints(), self.back()));
            let title = self.title(data.as_ref());
            terminal.draw(|frame| {
                let body = chrome(frame, &title, &status, &footer);
                match &data {
                    Some(data) => {
                        let header = self.header(data);
                        let below = self.below(data);
                        let empty = self.empty();
                        let list = List {
                            header,
                            rows,
                            below,
                            empty,
                        };
                        draw(frame, body, &mut state, list, pane);
                    }
                    None => frame.render_widget(Paragraph::new(placeholder.clone()), body),
                }
            })?;

            if event::poll(Duration::from_millis(FRAME_MS))?
                && let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                if is_interrupt(&key) {
                    return Ok(Closed::Interrupted(data));
                }
                if let Handled::Yes = self.on_key(&key) {
                    frame_index += 1;
                    continue;
                }
                match state.on_key(&key, self.back()) {
                    Some(Action::Leave) => return Ok(Closed::Left(data)),
                    Some(Action::Open) => {
                        if let Some(selected) = state.selected.clone()
                            && let Flow::Quit = self.open(terminal, &selected)?
                        {
                            return Ok(Closed::Interrupted(data));
                        }
                    }
                    None => {}
                }
            }
            frame_index += 1;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Focus {
    List,
    Pane,
}

enum Action {
    Leave,
    Open,
}

/// The parts of the list for one draw.
struct List<K> {
    header: Vec<Line<'static>>,
    rows: Vec<ListRow<K>>,
    below: Vec<Line<'static>>,
    empty: Line<'static>,
}

/// The state of the shared parts of a screen.
struct State<K> {
    /// The key of the selected row. The selection stays on this key when the data reloads.
    selected: Option<K>,
    index: usize,
    /// The number of rows, from the last sync.
    row_count: usize,
    /// The first visible line of the list.
    offset: usize,
    /// The number of visible list lines, from the last draw.
    height: usize,
    /// The time of the last change of `selected`.
    selected_at: Instant,
    /// True when the selected row has a pane.
    has_pane: bool,
    /// True when the user did not hide the pane.
    pane: bool,
    focus: Focus,
    pane_scroll: u16,
    /// The greatest useful `pane_scroll`, from the last draw.
    pane_max: u16,
    /// The number of visible pane lines, from the last draw.
    pane_height: u16,
    /// The selected entry of the pane, an index in `entries`.
    entry: usize,
    /// True when the next draw scrolls the pane to the selected entry.
    jump: bool,
    /// The entries of the pane, from the last draw.
    entries: Vec<Entry>,
    /// A short message for the header, and the time it showed first.
    flash: Option<(String, Instant)>,
    /// Made at the first copy. It stays open, because on Linux the copied text goes away with it.
    clipboard: Option<arboard::Clipboard>,
}

impl<K: Clone + PartialEq> State<K> {
    fn new() -> Self {
        Self {
            selected: None,
            index: 0,
            row_count: 0,
            offset: 0,
            height: 0,
            selected_at: Instant::now(),
            has_pane: false,
            pane: true,
            focus: Focus::List,
            pane_scroll: 0,
            pane_max: 0,
            pane_height: 0,
            entry: 0,
            jump: false,
            entries: Vec::new(),
            flash: None,
            clipboard: None,
        }
    }

    /// Selects the row of `selected`, or the row at the old position if that key is gone.
    fn sync(&mut self, rows: &[ListRow<K>]) {
        self.row_count = rows.len();
        let index = self
            .selected
            .as_ref()
            .and_then(|key| rows.iter().position(|row| &row.key == key))
            .unwrap_or(self.index);
        self.select(rows, index as isize);
    }

    fn select(&mut self, rows: &[ListRow<K>], index: isize) {
        let index = index.clamp(0, rows.len().saturating_sub(1) as isize) as usize;
        self.index = index;
        let Some(row) = rows.get(index) else {
            self.selected = None;
            return;
        };
        if self.selected.as_ref() != Some(&row.key) {
            self.selected = Some(row.key.clone());
            self.selected_at = Instant::now();
            self.pane_scroll = 0;
            self.entry = 0;
        }
    }

    fn step(&mut self, by: isize) {
        // `sync` runs before each draw, so the index is enough here. The next sync takes the key.
        let last = self.row_count.saturating_sub(1) as isize;
        let index = (self.index as isize + by).clamp(0, last) as usize;
        if index != self.index {
            self.index = index;
            self.selected = None;
            self.selected_at = Instant::now();
            self.pane_scroll = 0;
            self.entry = 0;
        }
    }

    fn step_entry(&mut self, by: isize) {
        let last = self.entries.len().saturating_sub(1) as isize;
        self.entry = (self.entry as isize + by).clamp(0, last) as usize;
        self.jump = true;
    }

    fn scroll_pane(&mut self, by: isize) {
        self.pane_scroll = (self.pane_scroll as isize + by).clamp(0, self.pane_max as isize) as u16;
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

    fn footer(&self, hints: &[&str], back: bool) -> String {
        let leave = if back { "h q back" } else { "q quit" };
        let mut parts: Vec<&str> = Vec::new();
        match (self.has_pane, self.pane, self.focus) {
            (true, true, Focus::Pane) => {
                parts.push("↑↓ jk move");
                if let Some(Copy::Text(_)) = self.entries.get(self.entry).map(|entry| &entry.copy) {
                    parts.push("y copy");
                }
                parts.extend(["space page", "h list", "p hide details"]);
                parts.push(if back { "q back" } else { "q quit" });
                return parts.join(" · ");
            }
            (true, true, Focus::List) => {
                parts.extend(["↑↓ jk move", "l details", "p hide details"])
            }
            (true, false, _) => parts.extend(["↑↓ jk move", "l p show details"]),
            (false, ..) => parts.push("↑↓ jk move"),
        }
        parts.extend(hints);
        parts.push(leave);
        parts.join(" · ")
    }

    fn on_key(&mut self, key: &KeyEvent, back: bool) -> Option<Action> {
        let page = self.height.max(1) as isize;
        let pane_page = self.pane_height.max(1) as isize;
        match (self.focus, key.code) {
            (_, KeyCode::Char('q')) => return Some(Action::Leave),
            (_, KeyCode::Char('p')) if self.has_pane => {
                self.pane = !self.pane;
                self.focus = Focus::List;
            }
            (Focus::Pane, KeyCode::Esc | KeyCode::Char('h') | KeyCode::Left) => {
                self.focus = Focus::List;
            }
            (Focus::Pane, KeyCode::Down | KeyCode::Char('j')) => self.step_entry(1),
            (Focus::Pane, KeyCode::Up | KeyCode::Char('k')) => self.step_entry(-1),
            (Focus::Pane, KeyCode::Char('y')) => self.copy(),
            (Focus::Pane, KeyCode::PageDown | KeyCode::Char(' ')) => self.scroll_pane(pane_page),
            (Focus::Pane, KeyCode::PageUp) => self.scroll_pane(-pane_page),
            (Focus::Pane, KeyCode::Home | KeyCode::Char('g')) => self.pane_scroll = 0,
            (Focus::Pane, KeyCode::End | KeyCode::Char('G')) => self.pane_scroll = self.pane_max,
            (Focus::List, KeyCode::Esc) => return Some(Action::Leave),
            (Focus::List, KeyCode::Char('h') | KeyCode::Left) if back => {
                return Some(Action::Leave);
            }
            (Focus::List, KeyCode::Char('l') | KeyCode::Right | KeyCode::Enter) => {
                if !self.has_pane {
                    return Some(Action::Open);
                }
                self.pane = true;
                self.focus = Focus::Pane;
                self.entry = 0;
                self.jump = true;
            }
            (Focus::List, KeyCode::Down | KeyCode::Char('j')) => self.step(1),
            (Focus::List, KeyCode::Up | KeyCode::Char('k')) => self.step(-1),
            (Focus::List, KeyCode::PageDown | KeyCode::Char(' ')) => self.step(page),
            (Focus::List, KeyCode::PageUp) => self.step(-page),
            (Focus::List, KeyCode::Home | KeyCode::Char('g')) => self.step(isize::MIN / 2),
            (Focus::List, KeyCode::End | KeyCode::Char('G')) => self.step(isize::MAX / 2),
            _ => {}
        }
        None
    }
}

fn draw<K>(frame: &mut Frame, body: Rect, state: &mut State<K>, list: List<K>, pane: Option<Pane>) {
    let pane = pane.filter(|_| state.pane);
    let (list_area, pane_area) = match pane {
        Some(_) => {
            let [list, pane] =
                Layout::horizontal([Constraint::Fill(1), Constraint::Percentage(45)]).areas(body);
            // The top margin puts the first list line level with the first pane line, and the
            // right margin keeps the list off the pane border.
            let list = Rect {
                y: list.y + 1,
                height: list.height.saturating_sub(1),
                width: list.width.saturating_sub(1),
                ..list
            };
            (list, Some(pane))
        }
        None => (body, None),
    };
    draw_list(frame, list_area, state, list, pane_area.is_none());
    if let (Some(pane), Some(area)) = (pane, pane_area) {
        draw_pane(frame, area, state, pane);
    }
}

fn draw_list<K>(
    frame: &mut Frame,
    area: Rect,
    state: &mut State<K>,
    list: List<K>,
    show_below: bool,
) {
    let header_height = (list.header.len() as u16).min(area.height);
    let [header_area, rows_area] =
        Layout::vertical([Constraint::Length(header_height), Constraint::Min(0)]).areas(area);
    frame.render_widget(Paragraph::new(list.header), header_area);
    state.height = rows_area.height as usize;
    if list.rows.is_empty() {
        frame.render_widget(Paragraph::new(list.empty), rows_area);
        return;
    }

    let selected = Style::new().bg(match state.focus {
        Focus::List => SELECTED,
        Focus::Pane => SELECTED_OUT_OF_FOCUS,
    });
    let row_count = list.rows.len();
    let mut lines: Vec<Line<'static>> = list
        .rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            if index == state.index {
                row.line.style(selected)
            } else {
                row.line
            }
        })
        .collect();
    if show_below {
        lines.extend(list.below);
    }
    if state.index < state.offset {
        state.offset = state.index;
    } else if state.index >= state.offset + state.height {
        state.offset = state.index + 1 - state.height;
    }
    if state.index + 1 == row_count {
        // On the last row, show as much of the lines below the list as fits.
        state.offset = state.offset.max(lines.len().saturating_sub(state.height));
        state.offset = state.offset.min(state.index);
    }
    frame.render_widget(
        Paragraph::new(lines).scroll((state.offset as u16, 0)),
        rows_area,
    );
}

fn draw_pane<K>(frame: &mut Frame, area: Rect, state: &mut State<K>, pane: Pane) {
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(if state.focus == Focus::Pane {
            style::label()
        } else {
            style::dim()
        })
        .title(Line::from(Span::styled(
            format!(" {} ", pane.title),
            style::id(),
        )))
        .padding(Padding::horizontal(1));
    let inner = block.inner(area);
    state.pane_height = inner.height;
    // The screen row of each line after the wrap.
    let mut rows_before = Vec::with_capacity(pane.lines.len());
    let mut wrapped = 0;
    for line in &pane.lines {
        rows_before.push(wrapped);
        wrapped += line.width().max(1).div_ceil(inner.width.max(1) as usize);
    }
    state.pane_max = wrapped.saturating_sub(inner.height as usize) as u16;
    state.entry = state.entry.min(pane.entries.len().saturating_sub(1));
    if state.jump {
        if let Some(entry) = pane.entries.get(state.entry) {
            let row = rows_before[entry.line] as u16;
            let height = inner.height.max(1);
            state.pane_scroll = match entry.copy {
                // A section heading goes to the top, so that its content shows below it.
                Copy::Loading | Copy::Text(_) => row,
                Copy::None if row < state.pane_scroll => row,
                Copy::None if row >= state.pane_scroll + height => row + 1 - height,
                Copy::None => state.pane_scroll,
            };
        }
        state.jump = false;
    }
    state.pane_scroll = state.pane_scroll.min(state.pane_max);
    let mut lines = pane.lines;
    if state.focus == Focus::Pane
        && let Some(entry) = pane.entries.get(state.entry)
    {
        let line = &mut lines[entry.line];
        *line = std::mem::take(line).style(Style::new().bg(SELECTED));
    }
    state.entries = pane.entries;
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .scroll((state.pane_scroll, 0))
            .block(block),
        area,
    );
}
