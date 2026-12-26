use anyhow::Result;
use rustyline::{DefaultEditor, error::ReadlineError};

/// An editable line under `question`. `None` if the user cancels.
pub fn edit(question: &str, initial: &str) -> Result<Option<String>> {
    println!("{question} Enter creates it, Ctrl-C cancels.\n");
    match DefaultEditor::new()?.readline_with_initial("> ", (initial, "")) {
        Ok(text) => Ok(Some(text)),
        Err(ReadlineError::Interrupted | ReadlineError::Eof) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
