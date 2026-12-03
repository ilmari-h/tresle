use super::{ResolveExecution, TaskExecution};
use crate::{
    ProjectId, RunId, TaskId, WorkflowId, WorkflowVersion, protocol::RunTaskNode,
    workflow_registry::WorkflowDefinition,
};

#[derive(Clone, Debug)]
pub(super) struct RunPlan {
    pub project: ProjectId,
    pub run_id: RunId,
    pub workflow_id: WorkflowId,
    pub version: WorkflowVersion,
    pub nodes: Vec<RunTaskNode>,
}

impl RunPlan {
    pub fn build(project: ProjectId, run_id: RunId, definition: &WorkflowDefinition) -> Self {
        let nodes = definition
            .steps
            .iter()
            .enumerate()
            .map(|(step, item)| RunTaskNode {
                node_id: format!("{run_id}:{step}"),
                step: step as u32,
                task_id: item.task_id.clone(),
                task_version: item.task_version,
                workflow_version: Some(definition.version.clone()),
                parent_workflow_id: item.workflow_path.last().cloned(),
                workflow_path: item.workflow_path.clone(),
                parent_node_id: (step > 0).then(|| format!("{run_id}:{}", step - 1)),
            })
            .collect();
        Self {
            project,
            run_id,
            workflow_id: definition.workflow_id.clone(),
            version: definition.version.clone(),
            nodes,
        }
    }

    /// The execution of `step`, if that step runs this task version.
    pub fn into_execution(
        self,
        step: u32,
        task_id: &TaskId,
        task_version: u32,
    ) -> ResolveExecution {
        let Some(node) = self.nodes.get(step as usize) else {
            return ResolveExecution::Invalid(format!(
                "workflow step {step} is not in the run plan"
            ));
        };
        if &node.task_id != task_id || node.task_version != task_version {
            return ResolveExecution::Invalid(format!(
                "workflow step {step} runs task \"{}\" version {}, not task \"{task_id}\" version {task_version}",
                node.task_id, node.task_version
            ));
        }
        ResolveExecution::Ready(TaskExecution::Workflow { plan: self, step })
    }
}
