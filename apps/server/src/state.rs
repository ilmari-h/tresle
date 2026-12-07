pub(crate) mod project;
mod tokens;

pub(crate) use project::Project;
pub(crate) use tokens::MintError;

use crate::auth::Keys;
use std::{collections::HashMap, sync::Arc};
use tresle_results_store::ProjectId;

/// The state that every route handler gets.
#[derive(Clone)]
pub(crate) struct AppState {
    pub projects: Projects,
    pub keys: Arc<Keys>,
}

#[derive(Clone)]
pub(crate) struct Projects(Arc<HashMap<ProjectId, Arc<Project>>>);

impl Projects {
    pub(crate) fn new(projects: impl IntoIterator<Item = Project>) -> Self {
        Self(Arc::new(
            projects
                .into_iter()
                .map(|project| (project.id.clone(), Arc::new(project)))
                .collect(),
        ))
    }
}

impl std::ops::Deref for Projects {
    type Target = HashMap<ProjectId, Arc<Project>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
