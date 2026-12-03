# Workflow versioning

Status: design notes. Not implemented. Open question at the end.

## Baseline: task versions

Task versioning is implemented.

- Each task has a `version`: an integer from 1.
- Task messages use the subject `tresle.task.<task-id>.<version>`.
- Each task version has its own consumer `task_<task-id>_v<version>`.
- A worker registers one version of each task. Only a worker that registers that version of the task runs its messages.
- The run plan stores `taskVersion` for each node. The worker publishes the next step with the version in the plan, not the version of its own registration.

So after a run starts, the plan pins its shape and its task versions.

## The problem: the workflow start

The client publishes the start message to the first task subject with the header `Tresle-Workflow-Start: <wf-id>`. The worker that gets the message writes the plan from its own definition of `<wf-id>`.

1. **A deploy mixes definitions.** Old and new workers share `task_<first>_v1`. If a deploy changes a later step, each run gets the shape of the worker that gets its start message. The client cannot select the shape.
2. **A missing workflow uses up deliveries.** A worker that registers the first task but not the workflow sends a nak. Each nak counts against `max_deliver`, which is `retry.max_attempts` of the first task (default 5). After that, the reaper fails the run, and no task runs.

## Goal

Give each workflow definition an identity that changes when:

1. the order of the tasks changes, or
2. the version of a task in the workflow changes.

## Implicit fingerprint or explicit version

A tresle workflow is only data: an ordered list of `(task_id, task_version, workflow_path)`. A hash of that list covers the full definition.

| | Implicit fingerprint | Explicit `version` |
|---|---|---|
| A change without a new version | Not possible. Each change gives a new hash. | Possible. Two shapes with one version mix with no error. |
| What it covers | The full definition, because a workflow has no code. | Only the changes that the user remembers. |
| Raw NATS trigger | The caller gets the hash from the SDK or the worker log. | The caller types a number. |
| Which version is newer | Not visible. | Visible. v3 is newer than v2. |
| Rust and TS parity | Both SDKs must calculate the same hash. A shared fixture tests it. | No risk. |

Decision: use the implicit fingerprint for routing. Add an optional explicit label only for display, if necessary.

Fingerprint: `sha256(canonical JSON of the ordered steps)`, first 12 hex characters. The value is safe in a subject token.

### Prior art

- **Conductor:** an explicit integer version for each definition. Each run keeps a snapshot of its definition. Users edit definitions in a registry.
- **Temporal:** pins each run to a Worker Deployment Version (deployment name and Build ID). The deploy sets the identity, not the user.
- **Inngest:** for a change that is not compatible, use a new function ID. Keep the old function until its runs end.

In these systems a workflow can contain code, so a hash of the definition cannot cover all changes. In tresle it can.

## Constraint

Workers consume only task subjects. The start message goes to the first task consumer on purpose, so that the start uses the concurrency of the first task. Keep this design.

## Rejected options

- **A separate subject `tresle.workflow.<wf-id>.<fingerprint>`.** Workers must consume a subject that is not a task subject. The start then does not use the concurrency of the first task.
- **The fingerprint in a header only.** A worker with a different definition must send a nak. This makes problem 2 worse.

## Option A: the fingerprint in the first task subject

The worker owns the definition.

1. The client publishes the start message to `tresle.task.<first>.<version>.<wf-id>.<fingerprint>`.
2. A worker that registers the workflow and its first task creates a second consumer `task_<first>_v<version>_<wf-id>_<fingerprint>`.
3. The two filters do not overlap, because the new subject has more tokens. The WorkQueue stream accepts both consumers.
4. The two consumers share the concurrency slots of the first task. With `concurrency: 10`, the worker processes at most 10 messages from both consumers together.
5. The worker writes the plan from its own definition, as today.

Results:

- Only a worker with the exact definition gets the start message. No worker sends a nak, so problem 2 goes away.
- The worker still owns the definition. `the_worker_ignores_an_unregistered_client_workflow_plan` still passes.

Cost:

- One more consumer for each registered workflow.
- The pull loops of the first task share one pool of slots.
- `parse_task_subject` and the reaper must accept the longer subject.

## Option B: the client writes the plan

The client owns the definition.

1. The client writes the plan to `tresle.plan.<run-id>` with `expected_last_subject_sequence(0)`. The plan contains the task versions and the fingerprint.
2. The client publishes the start message to `tresle.task.<first>.<version>`, as today.
3. The worker reads the plan. It does not need a workflow registration for this.

Results:

- No new subject and no new consumer. The start uses the first task consumer and its concurrency, as today.
- Both problems go away. The client selects the shape. No worker sends a nak for a missing workflow.

Cost:

- This reverses a current rule. Today the worker ignores a plan from the client, and `the_worker_ignores_an_unregistered_client_workflow_plan` tests it.
- The client needs write access to `TRESLE_PLANS`.
- Raw NATS callers must write a plan before the start message. A fallback to the worker definition when no plan exists brings back problem 1 for them.

## Recommendation

- **Option A** if the worker must own the definition. It changes the trust model the least.
- **Option B** if the client can define the chain of tasks. Each task still validates its input, and a client can already trigger any task. Then B is the simpler protocol.

## Open question

Must the worker continue to ignore a plan from the client? The answer selects option A or option B.

## Sources

- [Conductor: versioning workflows](https://docs.conductor-oss.org/devguide/how-tos/Workflows/versioning-workflows.html)
- [Orkes: workflow version behavior on execution](https://orkes.io/content/developer-guides/workflow-version-behavior-on-execution)
- [Temporal: Worker Versioning](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning)
- [Inngest: Versioning and function evolution](https://www.inngest.com/docs/learn/versioning)
