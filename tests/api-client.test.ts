// The TS client in API mode against a real tresle-server. Set TRESLE_SERVER_BIN to a built
// tresle-server binary to run it.
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { nuid } from "@nats-io/transport-node";
import { createClient, task, type Client } from "@tresle/tasks";
import { unsafeSkipCheckIn } from "@tresle/worker/internal";
import { Worker, type RunningWorker } from "@tresle/worker";
import { z } from "zod";

const bin = process.env.TRESLE_SERVER_BIN;
const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const uid = () => nuid.next().slice(-10).toLowerCase();
const project = `api-${uid()}`;

const testWorker = (...args: ConstructorParameters<typeof Worker>) =>
  unsafeSkipCheckIn(new Worker(...args));

const double = task({
  id: `double-${uid()}`,
  version: 1,
  input: z.object({ n: z.number() }),
  run: ({ n }) => n * 2,
});

const once = task({
  id: `once-${uid()}`,
  version: 1,
  input: z.object({ orderId: z.string() }),
  idempotency: { ttl: 60_000, key: (input) => input.orderId },
  run: ({ orderId }) => orderId,
});

let dir: string;
let url: string;
let adminToken: string;
let projectToken: string;
let server: ReturnType<typeof Bun.spawn> | undefined;
let worker: RunningWorker | undefined;
let client: Client;

function run(args: string[]): string {
  const proc = Bun.spawnSync([bin!, ...args], { stderr: "pipe" });
  if (proc.exitCode !== 0) {
    throw new Error(`tresle-server ${args.join(" ")} failed: ${proc.stderr.toString()}`);
  }
  return proc.stdout.toString().trim();
}

async function freePort(): Promise<number> {
  const probe = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response() });
  const port = probe.port!;
  await probe.stop(true);
  return port;
}

async function waitForServer(timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (server?.exitCode !== null) throw new Error(`tresle-server exited with ${server?.exitCode}`);
    try {
      await fetch(url);
      return;
    } catch {
      await Bun.sleep(50);
    }
  }
  throw new Error(`tresle-server did not answer on ${url} after ${timeoutMs}ms`);
}

function fakeToken(claims: object): string {
  const encode = (value: object) => Buffer.from(JSON.stringify(value)).toString("base64url");
  return `${encode({ alg: "EdDSA", typ: "JWT" })}.${encode(claims)}.${encode({ sig: "x" })}`;
}

beforeAll(async () => {
  if (!bin) return;
  dir = await mkdtemp(join(tmpdir(), "tresle-api-"));
  const port = await freePort();
  url = `http://127.0.0.1:${port}`;
  run(["keygen", "--out", join(dir, "server.key")]);
  const config = join(dir, "server.toml");
  await Bun.write(
    config,
    [
      `listen = "127.0.0.1:${port}"`,
      `signing_key = ${JSON.stringify(join(dir, "server.key"))}`,
      `[[projects]]`,
      `id = "${project}"`,
      `[projects.connection]`,
      `servers = [${JSON.stringify(servers)}]`,
      ``,
    ].join("\n"),
  );
  adminToken = run(["admin-token", "--config", config]);
  server = Bun.spawn([bin, config], { stdout: "inherit", stderr: "inherit" });
  await waitForServer();

  const res = await fetch(`${url}/api/tokens`, {
    method: "POST",
    headers: { authorization: `Bearer ${adminToken}`, "content-type": "application/json" },
    body: JSON.stringify({ project, ttl: "1h" }),
  });
  if (!res.ok) throw new Error(`POST /api/tokens: ${res.status} ${await res.text()}`);
  projectToken = ((await res.json()) as { token: string; expiresAt: string }).token;

  worker = await testWorker({}, [
    { project, connection: { servers }, tasks: [{ task: double }, { task: once }] },
  ]).start();
  client = await createClient({ api: { url, token: projectToken } });
});

afterAll(async () => {
  await client?.close();
  await worker?.stop();
  server?.kill();
  await server?.exited;
  if (dir) await rm(dir, { recursive: true, force: true });
});

describe("API client", () => {
  test.skipIf(!bin)("the project comes from the token", () => {
    expect(client.project).toBe(project);
  });

  test.skipIf(!bin)("a triggered task completes and its history is readable", async () => {
    const { runId, enqueued } = await client.trigger(double, { n: 21 });
    expect(enqueued).toBe(true);
    const deadline = Date.now() + 10_000;
    let record = await client.getHistory(runId, 0);
    while (!record && Date.now() < deadline) {
      await Bun.sleep(50);
      record = await client.getHistory(runId, 0);
    }
    expect(record).toMatchObject({ status: "completed", output: 42 });
  });

  test.skipIf(!bin)("an unknown run has no history", async () => {
    expect(await client.getHistory(`missing${uid()}`, 0)).toBeUndefined();
  });

  test.skipIf(!bin)("the same idempotency key returns the same run", async () => {
    const orderId = uid();
    const first = await client.trigger(once, { orderId });
    const second = await client.trigger(once, { orderId });
    expect(first.enqueued).toBe(true);
    expect(second).toEqual({ runId: first.runId, enqueued: false });
  });

  test.skipIf(!bin)("a token with a bad signature gets 401", async () => {
    const forged = await createClient({
      api: { url, token: fakeToken({ role: "project", project, exp: 4_000_000_000 }) },
    });
    await expect(forged.trigger(double, { n: 1 })).rejects.toThrow(/401/);
  });

  test.skipIf(!bin)("an admin token cannot create a client", async () => {
    await expect(createClient({ api: { url, token: adminToken } })).rejects.toThrow(
      /project token/,
    );
  });
});

describe("API client config", () => {
  test("a token without a project claim throws", async () => {
    const api = { url: "http://127.0.0.1:1", token: fakeToken({ role: "project" }) };
    await expect(createClient({ api })).rejects.toThrow(/no "project" claim/);
  });

  test("a token that is not a JWT throws", async () => {
    await expect(createClient({ api: { url: "http://127.0.0.1:1", token: "x" } })).rejects.toThrow(
      /not a valid JWT/,
    );
  });

  test("a config with both api and NATS fields is a type error", () => {
    const check = () =>
      // @ts-expect-error api and project are exclusive
      createClient({ api: { url: "", token: "" }, project: "p" });
    const noConnection = (c: Client) =>
      // @ts-expect-error only a NATS client has a connection
      c.connection;
    expect(typeof check).toBe("function");
    expect(typeof noConnection).toBe("function");
  });
});
