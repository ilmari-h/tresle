import { useMemo } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  Handle,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
} from "@xyflow/react";
import type { RunDetail, RunStatus, TaskView } from "../../src/types.ts";
import { CheckIcon, Elapsed, Status, TaskBar, duration } from "./status.tsx";

export function FlowChart({
  run,
  onSelect,
}: {
  run: RunDetail;
  onSelect: (task: TaskView) => void;
}) {
  const { nodes, edges } = useMemo(() => layout(run), [run]);

  return (
    <div className="min-w-0 flex-1 bg-[#111]">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        nodesDraggable={false}
        nodesConnectable={false}
        onNodeClick={(_, n) => {
          if (n.type === "task") onSelect(n.data.task as TaskView);
        }}
        colorMode="dark"
      >
        <Controls showInteractive={false} />
        <Background
          variant={BackgroundVariant.Dots}
          bgColor="#111111"
          color="rgba(255,255,255,.16)"
          gap={18}
          size={1}
        />
      </ReactFlow>
    </div>
  );
}
function TaskNode({ data }: NodeProps) {
  const task = data.task as TaskView;
  return (
    <div className="w-[180px] rounded-md border border-[#343434] bg-[#1b1b1b] px-3 py-2 shadow-lg">
      {data.hasIncoming === true && (
        <Handle
          type="target"
          position={Position.Left}
          className="!h-1.5 !w-1.5 !border-0 !bg-[#7aa2f7]"
        />
      )}
      <div className="truncate text-xs font-semibold">{task.taskId}</div>
      {task.status === "running" ? (
        <div className="mt-2 flex items-center gap-2">
          <TaskBar done={false} />
          <Elapsed start={task.startedAt} />
        </div>
      ) : task.status === "completed" ? (
        <div className="mt-2 flex items-center gap-2">
          <TaskBar done />
          <CheckIcon />
          <span className="mono text-[10px] text-[var(--muted)]">
            {duration(task.startedAt, task.finishedAt)}
          </span>
        </div>
      ) : (
        <div className="mt-2 flex items-center justify-between">
          <Status value={task.status} />
          <span className="mono text-[10px] text-[var(--muted)]">
            {duration(task.startedAt, task.finishedAt)}
          </span>
        </div>
      )}
      {data.hasOutgoing === true && (
        <Handle
          type="source"
          position={Position.Right}
          className="!h-1.5 !w-1.5 !border-0 !bg-[#7aa2f7]"
        />
      )}
    </div>
  );
}
function WorkflowNode({ data }: NodeProps) {
  return (
    <div className="h-full w-full overflow-hidden rounded-lg border border-dashed border-[#3a3a3a]">
      <div className="flex h-8 items-center justify-between gap-3 border-b border-[#2e2e2e] bg-[#161616] px-3">
        <span className="truncate text-xs font-semibold text-[var(--text)]">
          {String(data.label)}
        </span>
        <Status value={data.status as RunStatus} checkWhenCompleted />
      </div>
    </div>
  );
}

const nodeTypes = {
  task: TaskNode,
  workflow: WorkflowNode,
};

function layout(run: RunDetail): { nodes: Node[]; edges: Edge[] } {
  const lanes = new Map<string, { path: string[]; tasks: TaskView[] }>();
  for (const task of run.tasks) {
    const path = task.workflowPath.length ? task.workflowPath : [run.workflowId];
    const key = path.join("/");
    const lane = lanes.get(key) ?? { path, tasks: [] };
    lane.tasks.push(task);
    lanes.set(key, lane);
  }
  if (!lanes.size) lanes.set(run.workflowId, { path: [run.workflowId], tasks: [] });

  const workflowStatus = new Map(
    run.workflows.map((workflow) => [workflow.path.join("/"), workflow.status]),
  );
  const ordered = [...lanes.entries()].sort((a, b) => {
    const firstA = a[1].tasks.length ? Math.min(...a[1].tasks.map(stepOf)) : 0;
    const firstB = b[1].tasks.length ? Math.min(...b[1].tasks.map(stepOf)) : 0;
    return firstA - firstB || a[1].path.length - b[1].path.length;
  });

  // Nodes that are the source of an edge. A dot shows only where an edge connects.
  const parentIds = new Set(run.tasks.map((task) => task.parentNodeId));

  // Absolute x of each task node. A group starts one column to the right of the task before it.
  const taskX = new Map<string, number>();

  const nodes: Node[] = [];
  ordered.forEach(([key, lane], row) => {
    const width = Math.max(240, lane.tasks.length * COLUMN_WIDTH + GROUP_PADDING);
    const groupId = `workflow:${key}`;
    const before = lane.tasks[0]?.parentNodeId;
    const groupX = before ? (taskX.get(before) ?? 0) - GROUP_PADDING + COLUMN_WIDTH : 0;
    lane.tasks.forEach((task, index) => {
      taskX.set(task.nodeId, groupX + index * COLUMN_WIDTH + GROUP_PADDING);
    });

    nodes.push({
      id: groupId,
      type: "workflow",
      position: { x: groupX, y: row * 160 },
      style: { width, height: 128 },
      data: {
        label: lane.path.at(-1),
        status: workflowStatus.get(key) ?? "running",
      },
    });
    lane.tasks.forEach((task, index) => {
      nodes.push({
        id: task.nodeId,
        type: "task",
        parentId: groupId,
        extent: "parent",
        // Position is relative to the group. Only the tasks of this workflow take a column.
        position: { x: index * COLUMN_WIDTH + GROUP_PADDING, y: 48 },
        data: {
          task,
          hasIncoming: task.parentNodeId !== undefined,
          hasOutgoing: parentIds.has(task.nodeId),
        },
      });
    });
  });

  const edges: Edge[] = run.tasks
    .filter((task) => task.parentNodeId)
    .map((task) => ({
      id: `${task.parentNodeId}->${task.nodeId}`,
      source: task.parentNodeId!,
      target: task.nodeId,
      animated: task.status === "running" || task.status === "retrying",
    }));
  return { nodes, edges };
}

/** Horizontal space for one task node, in px. */
const COLUMN_WIDTH = 220;
/** Space between the group border and its first task, in px. */
const GROUP_PADDING = 20;

function stepOf(task: TaskView): number {
  return Number(task.nodeId.split(":").at(-1));
}
