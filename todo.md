- [ ] tresle server to ensure creation of nats streams?
- [ ] see Claude session 'findings' and fix
- [ ] Double check how idempotency function implemented across Rust/TS
- [ ] tresle-worker and tresle-tasks into separate crates and update landing page etc
- [ ] Rust 
    - `Task` exportable or functions exportable that contain also the version
    - split to task and worker crates
- [ ] `tresle watch` without run id
    - TUI that shows list of task runs/workflows, can select to show 1

- Landing page example, is this correct, why register workflow?

```
// regular-worker.ts: the general worker fleet
await new Worker({}, [{
  project: "media",
  connection: { servers: "nats://nats:4222" },
  tasks: [
    { workflow: ingestVideo },
    { task: probe, concurrency: 16 },
    { task: thumbnails, concurrency: 8 },
    { task: upload, concurrency: 8 },
    { task: notify },
  ],
}]).start();
```