use crate::style::{self, FRAME_MS};
use anyhow::Result;
use ratatui::{
    Frame,
    crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    layout::{Constraint, Layout},
    text::{Line, Span},
    widgets::Paragraph,
};
use std::{future::Future, time::Duration};
use tokio::sync::watch;

pub struct Screen<T> {
    pub title: String,
    /// Time between two loads.
    pub interval: Duration,
    /// The screen closes when this returns true for the loaded data.
    pub done: fn(&T) -> bool,
}

enum Loaded<T> {
    Waiting,
    Data(T, i64),
    Failed(String, Option<(T, i64)>),
}

impl<T: Clone + Send + Sync + 'static> Screen<T> {
    /// Shows `render` of the newest data of `load` in the full terminal until the user quits or
    /// `done` is true. Returns the newest data.
    pub async fn run<F, Fut, R>(self, load: F, render: R) -> Result<Option<T>>
    where
        R: Fn(&T, u64) -> Vec<Line<'static>>,
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let (sender, mut receiver) = watch::channel(Loaded::<T>::Waiting);
        let interval = self.interval;
        let loader = tokio::spawn(async move {
            loop {
                let loaded = match load().await {
                    Ok(data) => Loaded::Data(data, style::now_ms()),
                    Err(error) => {
                        let previous = match &*sender.borrow() {
                            Loaded::Data(data, at) => Some((data.clone(), *at)),
                            Loaded::Failed(_, previous) => previous.clone(),
                            Loaded::Waiting => None,
                        };
                        Loaded::Failed(format!("{error:#}"), previous)
                    }
                };
                if sender.send(loaded).is_err() {
                    return;
                }
                tokio::time::sleep(interval).await;
            }
        });

        let mut terminal = ratatui::init();
        let mut scroll: u16 = 0;
        let mut frame_index: u64 = 0;
        let result = loop {
            let (lines, status, finished) = match &*receiver.borrow_and_update() {
                Loaded::Waiting => (
                    vec![Line::from(vec![
                        Span::raw(" "),
                        style::spin(frame_index),
                        Span::styled(" loading", style::dim()),
                    ])],
                    String::new(),
                    None,
                ),
                Loaded::Data(data, at) => (
                    render(data, frame_index),
                    format!(
                        "updated {} ago",
                        style::duration((style::now_ms() - at) as u64)
                    ),
                    (self.done)(data).then(|| data.clone()),
                ),
                Loaded::Failed(error, previous) => (
                    match previous {
                        Some((data, _)) => render(data, frame_index),
                        None => vec![Line::from(vec![
                            Span::raw(" "),
                            style::spin(frame_index),
                            Span::styled(format!(" {error}"), style::bad()),
                        ])],
                    },
                    "retrying".to_owned(),
                    None,
                ),
            };
            let height = terminal.size()?.height.saturating_sub(2);
            let max_scroll = (lines.len() as u16).saturating_sub(height);
            scroll = scroll.min(max_scroll);
            terminal.draw(|frame| draw(frame, &self.title, &status, lines, scroll))?;
            if let Some(data) = finished {
                break Ok(Some(data));
            }

            if event::poll(Duration::from_millis(FRAME_MS))?
                && let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                let page = height.max(1);
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => break Ok(latest(&receiver)),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        break Ok(latest(&receiver));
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
        };
        ratatui::restore();
        loader.abort();
        result
    }
}

fn latest<T: Clone>(receiver: &watch::Receiver<Loaded<T>>) -> Option<T> {
    match &*receiver.borrow() {
        Loaded::Data(data, _) => Some(data.clone()),
        Loaded::Failed(_, previous) => previous.as_ref().map(|(data, _)| data.clone()),
        Loaded::Waiting => None,
    }
}

fn draw(frame: &mut Frame, title: &str, status: &str, lines: Vec<Line<'static>>, scroll: u16) {
    let [header, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(
                " tresle ",
                style::label().add_modifier(ratatui::style::Modifier::BOLD),
            ),
            Span::styled(title.to_owned(), style::id()),
            Span::styled(format!("  {status}"), style::dim()),
        ])),
        header,
    );
    frame.render_widget(Paragraph::new(lines).scroll((scroll, 0)), body);
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(
            " ↑↓ jk scroll · space pgup page · g G top bottom · q quit",
            style::dim(),
        ))),
        footer,
    );
}
