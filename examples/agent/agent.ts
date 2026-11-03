import { task, workflow } from "@tresle/tasks";
import { z } from "zod";

const incident = z.object({
  observatory: z.string(),
  target: z.string(),
  frameCount: z.number().int().positive(),
  urgency: z.enum(["routine", "priority", "critical"]),
});

const wait = async (ms: number, signal: AbortSignal) => {
  await Bun.sleep(ms);
  signal.throwIfAborted();
};

export const receiveTelemetry = task({
  id: "space-receive-telemetry",
  input: incident,
  timeoutMs: 4_000,
  run: async (input, ctx) => {
    ctx.info(`📡 <telemetry> Receiving ${input.frameCount} frames from ${input.observatory}.`);
    await wait(2_400, ctx.signal);
    return {
      ...input,
      packetId: `pkt-${ctx.runId.slice(-8)}`,
      receivedAt: new Date().toISOString(),
    };
  },
});

const packet = incident.extend({ packetId: z.string(), receivedAt: z.string() });
export const verifyPacket = task({
  id: "space-verify-packet",
  input: packet,
  timeoutMs: 4_000,
  run: async (input, ctx) => {
    ctx.info(`🛡️ <flight-computer> Verifying checksums for ${input.packetId}.`);
    await wait(1_800, ctx.signal);
    return { ...input, checksum: "sha256:9e107d9d", droppedFrames: 0 };
  },
});

const verified = packet.extend({ checksum: z.string(), droppedFrames: z.number() });
export const allocateGpu = task({
  id: "space-allocate-gpu",
  input: verified,
  timeoutMs: 5_000,
  run: async (input, ctx) => {
    ctx.info(`🎛️ <scheduler> Reserving a GPU cluster for ${input.frameCount} raw frames.`);
    await wait(2_500, ctx.signal);
    return { ...input, gpuPool: "eu-central-h100-02", allocation: "4× H100 80GB" };
  },
});

const allocated = verified.extend({ gpuPool: z.string(), allocation: z.string() });
export const processFrames = task({
  id: "space-process-frames",
  input: allocated,
  timeoutMs: 10_000,
  run: async (input, ctx) => {
    ctx.info(`🔥 <gpu-pipeline> Calibrating and stacking frames on ${input.allocation}.`);
    await wait(4_500, ctx.signal);
    ctx.info("✨ <gpu-pipeline> Removing cosmic rays and extracting transient candidates.");
    await wait(3_000, ctx.signal);
    return {
      ...input,
      artifact: `s3://mock-observatory/${input.packetId}/stacked.fits`,
      candidates: [
        { id: "T-01", confidence: 0.97, magnitude: 18.4 },
        { id: "T-02", confidence: 0.42, magnitude: 21.7 },
      ],
    };
  },
});

const candidate = z.object({ id: z.string(), confidence: z.number(), magnitude: z.number() });
const processed = allocated.extend({ artifact: z.string(), candidates: z.array(candidate) });
export const crossMatchCatalogs = task({
  id: "space-cross-match",
  input: processed,
  timeoutMs: 5_000,
  run: async (input, ctx) => {
    ctx.info(
      `🤖 <catalog-agent> Cross-matching ${input.candidates.length} candidates with sky surveys.`,
    );
    await wait(3_000, ctx.signal);
    return { ...input, knownObjects: ["T-02: variable star V404"], novelCandidate: "T-01" };
  },
});

const matched = processed.extend({ knownObjects: z.array(z.string()), novelCandidate: z.string() });
export const classifyEvent = task({
  id: "space-classify-event",
  input: matched,
  timeoutMs: 6_000,
  run: async (input, ctx) => {
    ctx.info(`🔭 <science-agent> Building hypotheses for ${input.novelCandidate}.`);
    await wait(3_500, ctx.signal);
    return {
      ...input,
      classification: "probable kilonova",
      probability: 0.91,
      rationale: ["rapid optical rise", "no catalog match", "color profile matches merger ejecta"],
    };
  },
});

const classified = matched.extend({
  classification: z.string(),
  probability: z.number(),
  rationale: z.array(z.string()),
});
const option = z.object({ telescope: z.string(), window: z.string(), score: z.number() });
export const simulateFollowUp = task({
  id: "space-simulate-follow-up",
  input: classified,
  timeoutMs: 7_000,
  run: async (input, ctx) => {
    ctx.info("🧮 <mission-simulator> Testing plans against weather and orbital constraints.");
    await wait(4_000, ctx.signal);
    return {
      ...input,
      options: [
        { telescope: "North Array", window: "T+4m", score: 0.94 },
        { telescope: "Orbital UV", window: "T+11m", score: 0.88 },
      ],
    };
  },
});

const simulated = classified.extend({ options: z.array(option) });
export const authorizeResponse = task({
  id: "space-authorize-response",
  input: simulated,
  timeoutMs: 5_000,
  run: async (input, ctx) => {
    ctx.info(
      `🚨 <duty-agent> Reviewing ${input.options.length} plans under ${input.urgency} policy.`,
    );
    await wait(2_500, ctx.signal);
    return {
      ...input,
      authorized: true,
      selected: input.options[0]!,
      approval: "AUTO-POLICY-KILONOVA-7",
    };
  },
});

const authorized = simulated.extend({
  authorized: z.boolean(),
  selected: option,
  approval: z.string(),
});
export const scheduleObservatory = task({
  id: "space-schedule-observatory",
  input: authorized,
  timeoutMs: 5_000,
  run: async (input, ctx) => {
    ctx.info(
      `🛰️ <observatory-control> Scheduling ${input.selected.telescope} at ${input.selected.window}.`,
    );
    await wait(2_800, ctx.signal);
    return { ...input, commandId: `cmd-${ctx.runId.slice(-6)}`, slewAccepted: true };
  },
});

export const broadcastAlert = task({
  id: "space-broadcast-alert",
  input: authorized.extend({ commandId: z.string(), slewAccepted: z.boolean() }),
  timeoutMs: 4_000,
  run: async (input, ctx) => {
    ctx.info("🌍 <alert-network> Publishing a machine-readable transient notice.");
    await wait(1_800, ctx.signal);
    console.log(
      `\n🌌 INCIDENT REPORT\n  Target: ${input.target}\n  Finding: ${input.classification} (${Math.round(input.probability * 100)}%)\n  Follow-up: ${input.selected.telescope} ${input.selected.window}\n  Artifact: ${input.artifact}\n`,
    );
    ctx.info(`✅ <orchestrator> Response complete: ${input.commandId}`);
    return {
      incident: input.packetId,
      command: input.commandId,
      status: "follow-up scheduled" as const,
    };
  },
});

export const telemetryIntake = workflow({
  id: "telemetry-intake",
  run: receiveTelemetry.then(verifyPacket),
});
export const gpuReductionPipeline = workflow({
  id: "gpu-reduction-pipeline",
  run: telemetryIntake.then(allocateGpu).then(processFrames),
});
export const scienceAnalysisAgent = workflow({
  id: "science-analysis-agent",
  run: gpuReductionPipeline.then(crossMatchCatalogs).then(classifyEvent),
});
export const missionDecisionAgent = workflow({
  id: "mission-decision-agent",
  run: scienceAnalysisAgent.then(simulateFollowUp).then(authorizeResponse),
});
export const briefingAgent = workflow({
  id: "deep-space-response",
  run: missionDecisionAgent.then(scheduleObservatory).then(broadcastAlert),
});

export const agentTasks = [
  receiveTelemetry,
  verifyPacket,
  allocateGpu,
  processFrames,
  crossMatchCatalogs,
  classifyEvent,
  simulateFollowUp,
  authorizeResponse,
  scheduleObservatory,
  broadcastAlert,
] as const;
