use crate::{
    style::FRAME_MS,
    tui::{self, Poller},
};
use anyhow::Result;
use ratatui::{
    DefaultTerminal,
    crossterm::event::{self, Event, KeyCode, KeyEventKind},
    text::Line,
    widgets::Paragraph,
};
use std::{future::Future, time::Duration};

/// A scrollable view of data that a poller loads again and again.
pub struct Screen<T> {
    pub title: String,
    /// Time between two loads.
    pub interval: Duration,
    /// The screen closes when this returns true for the loaded data.
    pub done: fn(&T) -> bool,
    /// True when `q` goes back to a caller screen. Then `h` also goes back.
    pub back: bool,
}

/// Why the screen closed, with the newest data.
pub enum Closed<T> {
    Done(T),
    /// The user pressed `q`, Esc, or (with `back`) `h`.
    Left(Option<T>),
    /// The user pressed Ctrl-C.
    Interrupted(Option<T>),
}

impl<T: Clone + Send + Sync + 'static> Screen<T> {
    /// Shows `render` of the newest data of `load` in `terminal` until the user leaves or `done`
    /// is true.
    pub fn run<F, Fut, R>(
        self,
        terminal: &mut DefaultTerminal,
        load: F,
        render: R,
    ) -> Result<Closed<T>>
    where
        R: Fn(&T, u64) -> Vec<Line<'static>>,
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let poller = Poller::start(self.interval, load);
        let footer = format!(
            "↑↓ jk scroll · space pgup page · g G top bottom · {}",
            if self.back { "q h back" } else { "q quit" }
        );
        let mut scroll: u16 = 0;
        let mut frame_index: u64 = 0;
        loop {
            let (lines, status, latest) = {
                let loaded = poller.latest();
                let lines = match loaded.data() {
                    Some(data) => render(data, frame_index),
                    None => loaded.placeholder(frame_index),
                };
                (lines, loaded.status(), loaded.data().cloned())
            };
            if let Some(data) = latest.as_ref().filter(|data| (self.done)(data)) {
                return Ok(Closed::Done(data.clone()));
            }
            let height = terminal.size()?.height.saturating_sub(2);
            let max_scroll = (lines.len() as u16).saturating_sub(height);
            scroll = scroll.min(max_scroll);
            terminal.draw(|frame| {
                let body = tui::chrome(frame, &self.title, &status, &footer);
                frame.render_widget(Paragraph::new(lines).scroll((scroll, 0)), body);
            })?;

            if event::poll(Duration::from_millis(FRAME_MS))?
                && let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                if tui::is_interrupt(&key) {
                    return Ok(Closed::Interrupted(latest));
                }
                let page = height.max(1);
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return Ok(Closed::Left(latest)),
                    KeyCode::Left | KeyCode::Char('h') if self.back => {
                        return Ok(Closed::Left(latest));
                    }
                    KeyCode::Down | KeyCode::Char('j') => scroll = (scroll + 1).min(max_scroll),
                    KeyCode::Up | KeyCode::Char('k') => scroll = scroll.saturating_sub(1),
                    KeyCode::PageDown | KeyCode::Char(' ') => {
                        scroll = (scroll + page).min(max_scroll)
                    }
                    KeyCode::PageUp => scroll = scroll.saturating_sub(page),
                    KeyCode::Home | KeyCode::Char('g') => scroll = 0,
                    KeyCode::End | KeyCode::Char('G') => scroll = max_scroll,
                    _ => {}
                }
            }
            frame_index += 1;
        }
    }
}
