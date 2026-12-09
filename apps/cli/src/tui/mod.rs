//! The parts of the interactive screens. A screen implements [`Tui`]: it gives its data, its
//! rows, and its pane, and [`Tui::show`] does the rest.

mod pane;
mod screen;

pub use pane::{Copy, Entry, Pane};
pub use screen::{Flow, Handled, ListRow, Loading, Tui};

use crate::style;
use anyhow::Result;
use ratatui::{
    DefaultTerminal, Frame,
    crossterm::event::{KeyCode, KeyEvent, KeyModifiers},
    layout::{Constraint, Layout, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::Paragraph,
};
use std::{future::Future, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

/// The full terminal. Drop restores the terminal, also after an error.
pub struct Terminal(pub DefaultTerminal);

impl Terminal {
    pub fn open() -> Self {
        Self(ratatui::init())
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

/// The second field of `Data` is the load time in Unix milliseconds.
pub enum Loaded<T> {
    Waiting,
    Data(T, i64),
    Failed(String, Option<(T, i64)>),
}

impl<T> Loaded<T> {
    /// The newest data, also after a failed load.
    pub fn data(&self) -> Option<&T> {
        match self {
            Self::Data(data, _) | Self::Failed(_, Some((data, _))) => Some(data),
            Self::Failed(_, None) | Self::Waiting => None,
        }
    }

    pub fn status(&self) -> String {
        match self {
            Self::Waiting => String::new(),
            Self::Data(_, at) => format!(
                "updated {} ago",
                style::duration((style::now_ms() - at).max(0) as u64)
            ),
            Self::Failed(..) => "retrying".to_owned(),
        }
    }

    /// The lines to show when there is no data. Empty when there is data.
    pub fn placeholder(&self, frame: u64) -> Vec<Line<'static>> {
        let text = match self {
            Self::Waiting => Span::styled(" loading", style::dim()),
            Self::Failed(error, None) => Span::styled(format!(" {error}"), style::bad()),
            Self::Data(..) | Self::Failed(_, Some(_)) => return Vec::new(),
        };
        vec![Line::from(vec![Span::raw(" "), style::spin(frame), text])]
    }
}

/// Calls `load` again and again in a background task. Drop stops the task.
pub struct Poller<T> {
    receiver: watch::Receiver<Loaded<T>>,
    task: JoinHandle<()>,
}

impl<T: Clone + Send + Sync + 'static> Poller<T> {
    /// `interval` is the time between the end of one load and the start of the next. The loads
    /// stop after the first data for which `until` is true.
    pub fn start<F, Fut>(interval: Duration, until: fn(&T) -> bool, load: F) -> Self
    where
        F: Fn() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let (sender, receiver) = watch::channel(Loaded::<T>::Waiting);
        let task = tokio::spawn(async move {
            loop {
                let mut last = false;
                let loaded = match load().await {
                    Ok(data) => {
                        last = until(&data);
                        Loaded::Data(data, style::now_ms())
                    }
                    Err(error) => {
                        let previous = match &*sender.borrow() {
                            Loaded::Data(data, at) => Some((data.clone(), *at)),
                            Loaded::Failed(_, previous) => previous.clone(),
                            Loaded::Waiting => None,
                        };
                        Loaded::Failed(format!("{error:#}"), previous)
                    }
                };
                if sender.send(loaded).is_err() || last {
                    return;
                }
                tokio::time::sleep(interval).await;
            }
        });
        Self { receiver, task }
    }

    /// Hold the guard only for a short time: the background task waits for it.
    pub fn latest(&self) -> watch::Ref<'_, Loaded<T>> {
        self.receiver.borrow()
    }
}

impl<T> Drop for Poller<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Why a screen closed, with the newest data.
pub enum Closed<T> {
    /// The data became final.
    Done(T),
    /// The user pressed `q`, Esc, or `h`.
    Left(Option<T>),
    /// The user pressed Ctrl-C.
    Interrupted(Option<T>),
}

/// Ctrl-C. The terminal is in raw mode, so Ctrl-C comes as a key and not as a signal.
pub fn is_interrupt(key: &KeyEvent) -> bool {
    key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL)
}

/// Draws the header and the footer. Returns the area between them.
pub fn chrome(frame: &mut Frame, title: &str, status: &str, footer: &str) -> Rect {
    let [header, body, bottom] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(" tresle ", style::label().add_modifier(Modifier::BOLD)),
            Span::styled(title.to_owned(), style::id()),
            Span::styled(format!("  {status}"), style::dim()),
        ])),
        header,
    );
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(format!(" {footer}"), style::dim()))),
        bottom,
    );
    body
}
