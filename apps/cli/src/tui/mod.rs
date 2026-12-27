//! The parts of the interactive screens. A screen implements [`Tui`]: it gives its data, its
//! rows, and its pane, and [`Tui::show`] does the rest.

mod pane;
mod screen;

pub use pane::{Copy, Entry, Pane};
pub use screen::{Flow, Handled, ListRow, Tui};

use crate::{live::Loaded, style};
use ratatui::{
    DefaultTerminal, Frame,
    crossterm::event::{KeyCode, KeyEvent, KeyModifiers},
    layout::{Constraint, Layout, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::Paragraph,
};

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

/// The header text for the load state.
fn status<T>(loaded: &Loaded<T>) -> &'static str {
    match loaded {
        Loaded::Waiting | Loaded::Data(_) => "",
        Loaded::Failed(..) => "retrying",
    }
}

/// The lines to show when there is no data. Empty when there is data.
fn placeholder<T>(loaded: &Loaded<T>, frame: u64) -> Vec<Line<'static>> {
    let text = match loaded {
        Loaded::Waiting => Span::styled(" loading", style::dim()),
        Loaded::Failed(error, None) => Span::styled(format!(" {error}"), style::bad()),
        Loaded::Data(_) | Loaded::Failed(_, Some(_)) => return Vec::new(),
    };
    vec![Line::from(vec![Span::raw(" "), style::spin(frame), text])]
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
