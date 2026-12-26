import { afterAll, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { findRegistrations } from "@tresle/worker/dev";

const dir = await mkdtemp(join(tmpdir(), "tresle-dev-"));
afterAll(() => rm(dir, { recursive: true }));

const tasks = Bun.resolveSync("@tresle/tasks", import.meta.dir);
const zod = Bun.resolveSync("zod", import.meta.dir);

async function file(name: string, body: string): Promise<string> {
  const path = join(dir, name);
  const imports = `import { task, workflow } from ${JSON.stringify(tasks)};\nimport { z } from ${JSON.stringify(zod)};\n`;
  await writeFile(path, imports + body);
  return path;
}

const define = (id: string) => `task({ id: "${id}", version: 1, input: z.any(), run: () => 1 })`;

test("finds exported tasks and workflows, and ignores other exports", async () => {
  const a = await file(
    "a.ts",
    `export const one = ${define("one")};
     export const flow = workflow({ id: "flow", run: one.then(${define("two")}) });
     export const chain = one.then(one);
     export const other = { kind: "task" };
     export const nothing = null;
     export default ${define("three")};`,
  );
  const found = await findRegistrations([a]);
  expect(found.map((item) => (item.task ?? item.workflow).id).sort()).toEqual([
    "flow",
    "one",
    "three",
  ]);
});

test("registers a re-exported task one time", async () => {
  const b = await file("b.ts", `export const shared = ${define("shared")};`);
  const index = await file("index.ts", `export * from "./b.ts";`);
  expect(await findRegistrations([b, index])).toHaveLength(1);
});

test("names the two files that define the same ID", async () => {
  const c = await file("c.ts", `export const same = ${define("same")};`);
  const d = await file("d.ts", `export const same = ${define("same")};`);
  expect(findRegistrations([c, d])).rejects.toThrow(
    /task "same" is defined two times.*c\.ts.*d\.ts/,
  );
});
