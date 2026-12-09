use crate::style;
use ratatui::text::{Line, Span};
use serde_json::Value;

/// The width of the fact names, in columns.
const NAME_WIDTH: usize = 10;

/// The content of the side pane. A screen fills it with the builder methods. The user can select
/// each fact and each section heading.
#[derive(Default)]
pub struct Pane {
    pub title: String,
    pub lines: Vec<Line<'static>>,
    /// The lines that the user can select, in line order.
    pub entries: Vec<Entry>,
}

pub struct Entry {
    /// The index in `lines`.
    pub line: usize,
    pub name: &'static str,
    pub copy: Copy,
}

/// What the copy key does on an entry.
pub enum Copy {
    /// Nothing: a fact has no copy text.
    None,
    /// The content is not loaded yet.
    Loading,
    Text(String),
}

impl Pane {
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            ..Self::default()
        }
    }

    /// A selectable `name  value` line.
    pub fn fact(&mut self, name: &'static str, value: Vec<Span<'static>>) {
        let mut spans = vec![Span::styled(format!("{name:NAME_WIDTH$}"), style::dim())];
        spans.extend(value);
        self.entries.push(Entry {
            line: self.lines.len(),
            name,
            copy: Copy::None,
        });
        self.lines.push(Line::from(spans));
    }

    /// A blank line, then a selectable heading. The lines of the section come after it.
    pub fn section(&mut self, name: &'static str, copy: Copy, heading: Vec<Span<'static>>) {
        self.lines.push(Line::default());
        self.entries.push(Entry {
            line: self.lines.len(),
            name,
            copy,
        });
        self.lines.push(Line::from(heading));
    }

    /// A line that the user cannot select.
    pub fn line(&mut self, line: Line<'static>) {
        self.lines.push(line);
    }

    /// A section with `value` as pretty JSON. Nothing for `None`.
    pub fn json(&mut self, name: &'static str, value: Option<&Value>) {
        let Some(value) = value else {
            return;
        };
        let text = serde_json::to_string_pretty(value).unwrap_or_default();
        self.section(
            name,
            Copy::Text(text.clone()),
            vec![Span::styled(name, style::label())],
        );
        self.lines.extend(text.lines().map(json_line));
    }

    /// A section heading with a spinner, for content that is not loaded yet.
    pub fn loading(&mut self, name: &'static str, frame: u64) {
        self.section(
            name,
            Copy::Loading,
            vec![
                Span::styled(format!("{name}  "), style::label()),
                style::spin(frame),
                Span::styled(" loading", style::dim()),
            ],
        );
    }
}

/// Shows the key of a `"key": value` line in a different color.
fn json_line(line: &str) -> Line<'static> {
    let trimmed = line.trim_start();
    let indent = &line[..line.len() - trimmed.len()];
    if trimmed.starts_with('"')
        && let Some(end) = key_end(trimmed)
    {
        return Line::from(vec![
            Span::raw(indent.to_owned()),
            Span::styled(trimmed[..end].to_owned(), style::version()),
            Span::raw(trimmed[end..].to_owned()),
        ]);
    }
    Line::raw(line.to_owned())
}

/// The byte position after the closing quote of a leading JSON key, if a `:` follows it.
fn key_end(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, char) in text.char_indices().skip(1) {
        match char {
            '\\' if !escaped => escaped = true,
            '"' if !escaped => {
                return text[index + 1..].starts_with(':').then_some(index + 1);
            }
            _ => escaped = false,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_key_ends_at_its_closing_quote() {
        assert_eq!(key_end(r#""a\"b": 1"#), Some(6));
        assert_eq!(key_end(r#""text","#), None);
    }

    #[test]
    fn facts_and_sections_are_entries_in_line_order() {
        let mut pane = Pane::new("t");
        pane.fact("status", vec![Span::raw("ok")]);
        pane.json("input", Some(&json!({ "a": 1 })));
        pane.loading("output", 0);
        let entries: Vec<_> = pane
            .entries
            .iter()
            .map(|entry| {
                let copy = match &entry.copy {
                    Copy::None => "none",
                    Copy::Loading => "loading",
                    Copy::Text(text) => text,
                };
                (entry.line, entry.name, copy)
            })
            .collect();
        assert_eq!(
            entries,
            [
                (0, "status", "none"),
                (2, "input", "{\n  \"a\": 1\n}"),
                (7, "output", "loading")
            ]
        );
    }
}
