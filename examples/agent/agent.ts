import { task, workflow } from "@tresle/tasks";
import { z } from "zod";

const requestSchema = z.object({
  topic: z.string(),
  audience: z.string(),
});

export const planBrief = task({
  id: "agent-plan-brief",
  input: requestSchema,
  timeoutMs: 2_000,
  run: async ({ topic, audience }, ctx) => {
    ctx.info(`🤖 <planner> Building a research plan for "${topic}".`);
    await Bun.sleep(150);
    ctx.signal.throwIfAborted();
    return {
      topic,
      audience,
      questions: [`What changed in ${topic}?`, `Why does ${topic} matter to ${audience}?`],
    };
  },
});

export const gatherEvidence = task({
  id: "agent-gather-evidence",
  input: z.object({
    topic: z.string(),
    audience: z.string(),
    questions: z.array(z.string()),
  }),
  timeoutMs: 4_000,
  run: async ({ topic, audience, questions }, ctx) => {
    ctx.info(`🤖 <researcher> Investigating ${questions.length} questions.`);
    await Bun.sleep(250);
    ctx.signal.throwIfAborted();
    return {
      topic,
      audience,
      evidence: questions.map((question, index) => ({
        claim: `${question} Simulated finding ${index + 1}.`,
        source: `https://example.com/research/${index + 1}`,
      })),
    };
  },
});

export const draftBrief = task({
  id: "agent-draft-brief",
  input: z.object({
    topic: z.string(),
    audience: z.string(),
    evidence: z.array(z.object({ claim: z.string(), source: z.string() })),
  }),
  timeoutMs: 3_000,
  run: async ({ topic, audience, evidence }, ctx) => {
    ctx.info(`🤖 <writer> Drafting a briefing for ${audience}.`);
    await Bun.sleep(200);
    ctx.signal.throwIfAborted();
    return {
      topic,
      draft: `Briefing: ${topic}\n\n${evidence.map(({ claim }) => `- ${claim}`).join("\n")}`,
      citations: evidence.map(({ source }) => source),
    };
  },
});

export const reviewBrief = task({
  id: "agent-review-brief",
  input: z.object({
    topic: z.string(),
    draft: z.string(),
    citations: z.array(z.string()),
  }),
  timeoutMs: 2_000,
  run: async ({ topic, draft, citations }, ctx) => {
    ctx.info("🤖 <critic> Checking clarity and source coverage.");
    await Bun.sleep(150);
    ctx.signal.throwIfAborted();
    return {
      topic,
      draft,
      citations,
      notes: ["Add a clear recommendation.", "Keep the source list."],
    };
  },
});

export const reviseBrief = task({
  id: "agent-revise-brief",
  input: z.object({
    topic: z.string(),
    draft: z.string(),
    citations: z.array(z.string()),
    notes: z.array(z.string()),
  }),
  timeoutMs: 3_000,
  run: async ({ topic, draft, citations, notes }, ctx) => {
    ctx.info(`🤖 <editor> Applying ${notes.length} review notes.`);
    await Bun.sleep(200);
    ctx.signal.throwIfAborted();
    return {
      topic,
      final: `${draft}\n\nRecommendation: Review the evidence before making a decision.`,
      citations,
    };
  },
});

export const publishBrief = task({
  id: "agent-publish-brief",
  input: z.object({
    topic: z.string(),
    final: z.string(),
    citations: z.array(z.string()),
  }),
  timeoutMs: 1_000,
  run: ({ topic, final, citations }, ctx) => {
    ctx.info(`🤖 <publisher> Briefing ready: ${topic}`);
    console.log(`\n📄 ${final}`);
    console.log(`\n🔗 Sources\n${citations.map((source) => `- ${source}`).join("\n")}`);
    return { published: true, topic };
  },
});

export const planningAgent = workflow({ id: "planning-agent", run: planBrief });
export const researchAgent = workflow({ id: "research-agent", run: planningAgent.then(gatherEvidence) });
export const draftingAgent = workflow({ id: "drafting-agent", run: researchAgent.then(draftBrief) });
export const reviewAgent = workflow({ id: "review-agent", run: draftingAgent.then(reviewBrief) });
export const briefingAgent = workflow({
  id: "briefing-agent",
  run: reviewAgent.then(reviseBrief).then(publishBrief),
});

export const agentTasks = [planBrief, gatherEvidence, draftBrief, reviewBrief, reviseBrief, publishBrief] as const;
