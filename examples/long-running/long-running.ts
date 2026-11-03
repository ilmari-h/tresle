import { task, workflow } from "@tresle/tasks";
import { z } from "zod";

const RENDER_SECONDS = 40;

const topic = z.object({ topic: z.string() });

/** Waits `ms` milliseconds and stops early if the task is aborted. */
async function work(ms: number, signal: AbortSignal): Promise<void> {
  await Bun.sleep(ms);
  signal.throwIfAborted();
}

// scrape-sources: a child workflow of ideate

/** Downloads each URL. */
export const fetchPages = task({
  id: "fetch-pages",
  input: topic.extend({ urls: z.array(z.string()) }),
  run: async (input, ctx) => {
    await work(3_000, ctx.signal);
    return { topic: input.topic, pages: input.urls.map((url) => ({ url, bytes: 48_000 })) };
  },
});

/** Pulls the main text out of each downloaded page. */
export const extractText = task({
  id: "extract-text",
  input: topic.extend({ pages: z.array(z.object({ url: z.string(), bytes: z.number() })) }),
  run: async (input, ctx) => {
    await work(3_000, ctx.signal);
    return {
      topic: input.topic,
      snippets: input.pages.map(({ url }) => `${input.topic} shot reference from ${url}`),
    };
  },
});

export const scrapeSources = workflow({
  id: "scrape-sources",
  run: fetchPages.then(extractText),
});

// render-pipeline: a child workflow of ideate

/** Builds the scene for the idea. */
export const prepareScene = task({
  id: "prepare-scene",
  input: z.object({ scene: z.string() }),
  run: async (input, ctx) => {
    await work(1_500, ctx.signal);
    return { scene: input.scene, frames: RENDER_SECONDS * 24 };
  },
});

/** Renders the scene for `RENDER_SECONDS` and logs progress every 5 seconds. */
export const renderScene = task({
  id: "render-scene",
  input: z.object({ scene: z.string(), frames: z.number() }),
  run: async (input, ctx) => {
    for (let second = 1; second <= RENDER_SECONDS; second++) {
      await work(1_000, ctx.signal);
      if (second % 5 === 0) ctx.info(`rendered ${second}/${RENDER_SECONDS}s of ${input.scene}`);
    }
    return { scene: input.scene, file: `/renders/${input.scene}.mp4` };
  },
});

/** Uploads the rendered file and returns its public URL. */
export const publishRender = task({
  id: "publish-render",
  input: z.object({ scene: z.string(), file: z.string() }),
  run: async (input, ctx) => {
    await work(1_000, ctx.signal);
    return { url: `https://cdn.example.com${input.file}` };
  },
});

export const renderPipeline = workflow({
  id: "render-pipeline",
  run: prepareScene.then(renderScene).then(publishRender),
});

// ideate: the root workflow

/** Searches the web for the topic and returns the URLs to scrape. */
export const searchWeb = task({
  id: "search-web",
  input: topic,
  run: async (input, ctx) => {
    await work(2_500, ctx.signal);
    return {
      topic: input.topic,
      urls: ["https://example.com/a", "https://example.com/b", "https://example.com/c"],
    };
  },
});

/** Ranks the scraped snippets and keeps the best ones. */
export const rankSources = task({
  id: "rank-sources",
  input: topic.extend({ snippets: z.array(z.string()) }),
  run: async (input, ctx) => {
    await work(2_500, ctx.signal);
    return { topic: input.topic, findings: input.snippets.slice(0, 2) };
  },
});

/** Turns the findings into one scene idea for the render pipeline. */
export const composeIdea = task({
  id: "compose-idea",
  input: topic.extend({ findings: z.array(z.string()) }),
  run: async (input, ctx) => {
    await work(2_500, ctx.signal);
    ctx.info(`idea from ${input.findings.length} findings`);
    return { scene: input.topic.toLowerCase().replaceAll(" ", "-") };
  },
});

export const ideate = workflow({
  id: "ideate",
  run: searchWeb.then(scrapeSources).then(rankSources).then(composeIdea).then(renderPipeline),
});

export const allTasks = [
  fetchPages,
  extractText,
  prepareScene,
  renderScene,
  publishRender,
  searchWeb,
  rankSources,
  composeIdea,
];
