//! The subcommands of `tresle`. Each command is a clap struct that implements [`Command`]: a
//! command that prints one time implements [`Cli`], and an interactive command shows
//! [`crate::tui::Tui`] screens.

pub mod dev;
pub mod run;
pub mod runs;
pub mod tasks;
pub mod token;
pub mod watch;
pub mod workers;

use crate::{api::Api, style};
use anyhow::{Result, anyhow};
use clap::{ArgMatches, Parser};
use ratatui::text::Line;
use serde_json::Value;
use std::{future::Future, pin::Pin, process::ExitCode};

/// What each command gets.
pub struct Context {
    pub api: Api,
    /// `--json`: print the raw API response.
    pub json: bool,
}

impl Context {
    /// Prints the response of `GET path` as pretty JSON.
    pub async fn print_raw(&self, path: &str) -> Result<()> {
        let value = self.api.raw(path).await?;
        println!("{}", serde_json::to_string_pretty(&value)?);
        Ok(())
    }
}

/// A subcommand. The struct holds the arguments of the command.
pub trait Command: Parser {
    async fn run(self, context: &Context) -> Result<ExitCode>;
}

/// A command that loads its output one time and prints it: as JSON with `--json`, else as
/// colored lines.
pub trait Cli: Parser {
    type Output;

    /// Gets the output from the server.
    async fn load(&self, context: &Context) -> Result<Self::Output>;

    /// The value that `--json` prints.
    fn json(&self, output: &Self::Output) -> Result<Value>;

    /// The lines that print without `--json`.
    fn lines(&self, output: &Self::Output) -> Vec<Line<'static>>;

    /// An extra line for stderr, so that stdout holds only the lines.
    fn note(&self, _output: &Self::Output) -> Option<String> {
        None
    }

    /// The exit code after the print.
    fn exit_code(&self, _output: &Self::Output) -> ExitCode {
        ExitCode::SUCCESS
    }
}

impl<T: Cli> Command for T {
    async fn run(self, context: &Context) -> Result<ExitCode> {
        let output = self.load(context).await?;
        if context.json {
            println!("{}", serde_json::to_string_pretty(&self.json(&output)?)?);
        } else {
            style::print(&self.lines(&output));
            if let Some(note) = self.note(&output) {
                eprintln!("{note}");
            }
        }
        Ok(self.exit_code(&output))
    }
}

type Running = Pin<Box<dyn Future<Output = Result<ExitCode>>>>;

enum Entry {
    Command(fn(ArgMatches, Context) -> Running),
    Group(Vec<(String, Entry)>),
}

/// The commands of a clap command, found by their names.
pub struct Registry {
    clap: clap::Command,
    entries: Vec<(String, Entry)>,
}

impl Registry {
    pub fn new(clap: clap::Command) -> Self {
        Self {
            clap: clap.subcommand_required(true).arg_required_else_help(true),
            entries: Vec::new(),
        }
    }

    /// Adds `T` with the name and the help of its clap struct.
    pub fn command<T: Command + 'static>(mut self) -> Self {
        let command = T::command();
        self.entries
            .push((command.get_name().to_owned(), Entry::Command(run::<T>)));
        self.clap = self.clap.subcommand(command);
        self
    }

    /// Adds a command that has its own subcommands.
    pub fn group(mut self, group: Registry) -> Self {
        let name = group.clap.get_name().to_owned();
        self.entries.push((name, Entry::Group(group.entries)));
        self.clap = self.clap.subcommand(group.clap);
        self
    }

    pub fn clap(&self) -> clap::Command {
        self.clap.clone()
    }

    /// Runs the command that `matches` names.
    pub fn run(&self, matches: ArgMatches, context: Context) -> Running {
        dispatch(&self.entries, matches, context)
    }
}

fn dispatch(entries: &[(String, Entry)], mut matches: ArgMatches, context: Context) -> Running {
    let Some((name, matches)) = matches.remove_subcommand() else {
        return Box::pin(async { Err(anyhow!("no command")) });
    };
    match entries.iter().find(|(entry, _)| *entry == name) {
        Some((_, Entry::Command(run))) => run(matches, context),
        Some((_, Entry::Group(entries))) => dispatch(entries, matches, context),
        None => Box::pin(async move { Err(anyhow!("unknown command \"{name}\"")) }),
    }
}

fn run<T: Command + 'static>(matches: ArgMatches, context: Context) -> Running {
    Box::pin(async move {
        let command = T::from_arg_matches(&matches)?;
        command.run(&context).await
    })
}
