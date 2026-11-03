import { expect, test } from "bun:test";
import { sleep, toDelayFn } from "./backoff.ts";

test("default backoff doubles from 500ms and caps at 30s", () => {
  const delay = toDelayFn();
  expect([1, 2, 3, 4, 7, 8, 20].map(delay)).toEqual([
    500, 1000, 2000, 4000, 30_000, 30_000, 30_000,
  ]);
});

test("exponential options", () => {
  const delay = toDelayFn({ initialMs: 100, factor: 3, maxMs: 1000 });
  expect([1, 2, 3, 4].map(delay)).toEqual([100, 300, 900, 1000]);
});

test("a fixed schedule repeats its last entry", () => {
  const delay = toDelayFn([100, 1000, 5000]);
  expect([1, 2, 3, 4, 50].map(delay)).toEqual([100, 1000, 5000, 5000, 5000]);
});

test("a function is used as is", () => {
  expect(toDelayFn((n) => n * 7)(3)).toBe(21);
});

test("invalid options throw", () => {
  expect(() => toDelayFn([])).toThrow(/at least one entry/);
  expect(() => toDelayFn([100, -1])).toThrow(/>= 0/);
  expect(() => toDelayFn({ initialMs: 0 })).toThrow(/initialMs/);
  expect(() => toDelayFn({ factor: 0.5 })).toThrow(/factor/);
  expect(() => toDelayFn({ initialMs: 1000, maxMs: 10 })).toThrow(/maxMs/);
});

test("sleep resolves at once when the signal aborts", async () => {
  const ctrl = new AbortController();
  const started = performance.now();
  const p = sleep(10_000, ctrl.signal);
  ctrl.abort();
  await p;
  expect(performance.now() - started).toBeLessThan(100);
});
