use std::{
    fmt::{self, Write as _},
    io::{IsTerminal, Write as _},
    sync::Arc,
};
use tracing::{
    Dispatch, Event, Level, Subscriber,
    field::{Field, Visit},
    span,
    subscriber::NoSubscriber,
};
use tracing_subscriber::{
    Layer, Registry,
    filter::Targets,
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
};

/// Scope of a line that has no span.
const ROOT_SCOPE: &str = "tresle";

pub(crate) struct Line<'a> {
    pub level: Level,
    /// `task-id:run-id`, plus one segment for each nested span.
    pub scope: &'a str,
    pub message: &'a str,
}

pub(crate) type LineSink = Arc<dyn Fn(Line<'_>) + Send + Sync>;

/// A span's full scope, built once when the span opens.
struct Scope(String);

struct ScopeLayer {
    sink: LineSink,
}

impl<S> Layer<S> for ScopeLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut own = SpanFields::default();
        attrs.record(&mut own);
        // A span with no fields adds its name.
        let own = if own.0.is_empty() {
            span.name().to_owned()
        } else {
            own.0
        };
        let parent = span
            .parent()
            .and_then(|parent| parent.extensions().get::<Scope>().map(|s| s.0.clone()));
        let scope = match parent {
            Some(parent) => format!("{parent}:{own}"),
            None => own,
        };
        span.extensions_mut().insert(Scope(scope));
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut message = EventMessage::default();
        event.record(&mut message);
        let span = ctx.event_span(event);
        let extensions = span.as_ref().map(|span| span.extensions());
        let scope = extensions
            .as_ref()
            .and_then(|extensions| extensions.get::<Scope>())
            .map_or(ROOT_SCOPE, |scope| scope.0.as_str());
        (self.sink)(Line {
            level: *event.metadata().level(),
            scope,
            message: &message.0,
        });
    }
}

#[derive(Default)]
struct SpanFields(String);

impl SpanFields {
    fn push(&mut self, value: fmt::Arguments<'_>) {
        if !self.0.is_empty() {
            self.0.push(':');
        }
        let _ = self.0.write_fmt(value);
    }
}

impl Visit for SpanFields {
    fn record_str(&mut self, _: &Field, value: &str) {
        self.push(format_args!("{value}"));
    }
    fn record_debug(&mut self, _: &Field, value: &dyn fmt::Debug) {
        self.push(format_args!("{value:?}"));
    }
}

/// The `message` field, then each other field as ` key=value`.
#[derive(Default)]
struct EventMessage(String);

impl Visit for EventMessage {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_debug(field, &format_args!("{value}"));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = if field.name() == "message" {
            write!(self.0, "{value:?}")
        } else {
            write!(self.0, " {}={value:?}", field.name())
        };
    }
}

/// `RUST_LOG` uses the `Targets` syntax, for example `info,tresle_worker=debug`. Default `info`.
pub(crate) fn dispatch(sink: LineSink) -> Dispatch {
    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|value| value.parse::<Targets>().ok())
        .unwrap_or_else(|| Targets::new().with_default(Level::INFO));
    Dispatch::new(Registry::default().with(ScopeLayer { sink }.with_filter(filter)))
}

/// The caller's subscriber if it has one, else stderr lines like
/// `2026-11-17T10:42:03.120Z [INFO] my-task:run-id message`.
pub(crate) fn default_dispatch() -> Dispatch {
    let current = tracing::dispatcher::get_default(Dispatch::clone);
    if current.is::<NoSubscriber>() {
        dispatch(stderr_sink())
    } else {
        current
    }
}

fn stderr_sink() -> LineSink {
    let color = use_color();
    Arc::new(move |line| {
        let level = line.level.as_str();
        let at: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
        let at = at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut stderr = std::io::stderr().lock();
        let _ = if color {
            writeln!(
                stderr,
                "{at} {}[{level}]\x1b[0m {} {}",
                level_style(line.level),
                line.scope,
                line.message
            )
        } else {
            writeln!(stderr, "{at} [{level}] {} {}", line.scope, line.message)
        };
    })
}

/// Same ANSI codes as `consoleLogger` in `src/logger.ts`.
fn level_style(level: Level) -> &'static str {
    match level {
        Level::ERROR => "\x1b[1m\x1b[31m",
        Level::WARN => "\x1b[33m",
        Level::INFO => "\x1b[32m",
        Level::DEBUG => "\x1b[34m",
        Level::TRACE => "\x1b[36m",
    }
}

fn use_color() -> bool {
    let force = std::env::var("CLICOLOR_FORCE").or_else(|_| std::env::var("FORCE_COLOR"));
    if let Ok(force) = force
        && !matches!(force.as_str(), "" | "0" | "false")
    {
        return true;
    }
    if std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty()) {
        return false;
    }
    std::io::stderr().is_terminal()
}
