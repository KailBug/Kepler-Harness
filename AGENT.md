# AGENT.md — Kepler-Harness Development Guide

This document is intended for AI coding agents and developers working in this repository. It outlines the architecture, module boundaries, core invariants, and engineering standards of **Kepler-Harness**.

---

## 1. Project Positioning & Core Philosophy

**Kepler-Harness** is the **Agent Harness kernel (executor kernel)** within the Kepler ecosystem, built on [`@deepseek-ai/cordis`](https://github.com/cordisjs/cordis): **the entire Agent is a plugin tree**, where all capabilities are assembled via `Service` dependency injection, lifecycle scopes (Fiber), and event / Waterfall interception pipelines.

The same kernel (`@kepler/agent-spine`, with zero kernel code changes) supports two execution modes by composing peripheral plugins:

1. **Standalone Mode**: `@kepler/agent-spine` + `@kepler/llm-deepseek` + `@kepler/webserver` (paired with the `@kepler/web` frontend), running in a single process to provide local REST + SSE APIs and a Web chat UI.
2. **Managed Worker Mode**: `@kepler/agent-spine` + `@kepler/llm-deepseek` + `@kepler/session-remote` + `@kepler/worker`, operating as a stateless Worker connected to the `keplerd` control plane over ConnectRPC to actively pull tasks, maintain lease heartbeats, and write-ahead persist events remotely.

---

## 2. Repository Structure & Module Responsibilities

This project uses **npm Workspaces** (`packages/*`, `apps/*`) with ESM enabled repository-wide (`"type": "module"`).

### Core Kernel Packages (`packages/`)

| Package | Cordis Service / Entry | Responsibilities |
| :--- | :--- | :--- |
| `@kepler/agent-spine` | Plugin composition entry | Mounts the five core services (`llm`, `sessions`, `tools`, `systemPrompt`, `agentLoop`) in one step; cleans up automatically with its scope on dispose. |
| `@kepler/protocol` | `.` / `./connect` | **Default entry (`.`)**: Pure TypeScript types for user-plane protocol `v0` shared by frontend and backend (zero runtime code).<br>**Sub-entry (`./connect`)**: Re-exports `src/gen/kepler/v1/*_pb.js` (generated Protobuf + ConnectRPC code), imported only by Managed Worker packages. |
| `@kepler/system-prompt` | `ctx.systemPrompt` | Dynamic system prompt service. Plugins contribute fragments via `section({ id, order, render })`, and `build()` concatenates them in ascending `order`. |
| `@kepler/llm` | `ctx.llm` | Abstract streaming model runtime. Manages the `LlmAdapter` registry and wraps streaming calls in `waterfall('llm/stream')` for logging, retries, or rewriting. |
| `@kepler/tools` | `ctx.tools` | Tool registry and three-stage execution pipeline: `tools/pre-execute` (supports interception or `requireApproval` suspension) → `tools/execute` → `tools/post-execute`. |
| `@kepler/session` | `ctx.sessions` | Append-Only Event Log session store. Serially assigns monotonically increasing `seq` numbers, runs `waterfall('session/persist')` for Write-Ahead persistence, supports `restore()` history recovery, and projects model context via `deriveMessages()`. |
| `@kepler/agent-loop` | `ctx.agentLoop` | Core reasoning and tool execution loop. Split into `submit()` (appends a user message and starts a new Turn) and idempotent, re-entrant `resume()` (supports crash checkpoint recovery, continuation after HITL approval, retry on failure, `maxSteps` cutoff, and `AbortSignal` cancellation). |

### Adapter & Execution Mode Extension Packages (`packages/`)

| Package | Cordis Service / Entry | Responsibilities |
| :--- | :--- | :--- |
| `@kepler/llm-deepseek` | Plugin (injects `llm`) | DeepSeek Chat Completions streaming adapter. Built on native `fetch` to handle UTF-8 / SSE parsing across network chunks and fragmented `tool_calls` reassembly; automatically sets `thinking: { type: 'disabled' }` when tools are provided. |
| `@kepler/webserver` | Plugin (injects `agentLoop`, `sessions`) | Lightweight HTTP routing, static SPA serving, and SSE event streaming service built solely on `node:http`, semantically aligned with the Kepler user-plane protocol. |
| `@kepler/session-remote` | `ctx.remoteSession` | Managed-mode remote persistence service. Listens to the `session/persist` waterfall and calls `WorkerService.AppendEvents` with `leaseId` and `epoch`; includes lossless bidirectional codecs between local `SessionEvent` and Protobuf (`src/codec.ts`). |
| `@kepler/worker` | `ctx.worker` | Managed-mode stateless Worker loop: `registerWorker` → periodic `heartbeat` → `acquireTask` long polling → `sessions.restore` → periodic `renewLease` → `agentLoop.resume` → report `completeTask` / `suspendTask` / `failTask`. |

### Applications & Tests (`apps/` & Root)

- `apps/web` (`@kepler/web`):
  - `src/`: React 19 + Vite SPA that subscribes to session streams via `EventSource` (`useSessionStream.ts`) and projects messages and tool approval cards via `buildTimeline()`.
  - `server/main.ts`: Standalone mode server entry point.
- `apps/worker` (`@kepler/worker-app`):
  - `src/main.ts`: Managed mode headless Worker entry point.
- `test-cordis.mjs`: Full-repository unit and integration test suite based on `node:test`.

---

## 3. Common Commands & Environment Variables

### Runtime Requirements

- **Node.js >= 23.6 (Node 24+ recommended)**: Backend code and `packages/*` run `.ts` source files directly using Node.js **native TypeScript Type Stripping**, requiring no backend compilation or build step.

### Command Quick Reference

```bash
# Run unit and integration tests (skips real external API calls by default)
npm test

# Run real DeepSeek API streaming chat test (requires DEEPSEEK_API_KEY in root .env)
npm run test:deepseek

# Build frontend static bundle (outputs to apps/web/dist)
npm run build:web

# Start standalone mode server (defaults to http://127.0.0.1:3000, serving API and apps/web/dist)
npm start

# Start frontend Vite dev server (http://localhost:5173, /api auto-proxied to 127.0.0.1:${PORT ?? 3000})
npm run dev:web

# Start managed mode headless Worker (connects to keplerd)
npm run start:worker
```

### Environment Variables (Root `.env`)

> `.env` is ignored by `.gitignore`. Never hardcode real secrets in source code or commit them to version control.

| Variable | Scope | Default | Description |
| :--- | :--- | :--- | :--- |
| `DEEPSEEK_API_KEY` | Global / Tests | None (required to enable model) | DeepSeek API key |
| `DEEPSEEK_BASE_URL` | Global | `https://api.deepseek.com` | Model API base URL |
| `DEEPSEEK_MODEL` | Global | `deepseek-flash` | Default inference model name |
| `PORT` / `HOST` | `@kepler/web` | `3000` / `127.0.0.1` | Standalone mode HTTP listening port and host |
| `KEPLER_URL` | `@kepler/worker-app` | `http://127.0.0.1:8080` | `keplerd` ConnectRPC service URL |
| `KEPLER_WORKER_ID` | `@kepler/worker-app` | `harness-<hostname>-<pid>` | Unique Worker instance identifier |
| `KEPLER_CAPABILITIES` | `@kepler/worker-app` | `default` | Comma-separated list of Worker capability tags |

---

## 4. Core Architectural Invariants (Must Read Before Modifying Code)

1. **Append-Only Event Log as the Single Source of Truth (Event Sourcing)**
   - Complete session history is stored exclusively in `Session.log` (event types: `user`, `assistant`, `tool-result`, `approval-requested`, `approval-resolved`, `turn-ended`).
   - Message lists sent to the LLM must be derived via `session.deriveMessages()` (approval and `turn-ended` control events do not enter model context); frontend UI state must be derived from the event stream via `buildTimeline()`. **Never maintain parallel session context state outside the event log.**

2. **Strict Write-Ahead Persistence Ordering**
   - `session.append()` serially assigns monotonically increasing `seq` values through a Promise chain. **It must first succeed through `ctx.waterfall('session/persist', ...)`** before writing to the in-memory `session.log` and broadcasting `session/event`.
   - In `AgentLoop`, an `assistant` event containing `toolCalls` **must be `append`ed successfully first** before executing any tool. If persistence fails (e.g., disk full or lease expired), side-effecting tool calls must never be triggered.

3. **Idempotent and Resumable `AgentLoop.resume()`**
   - Never assume a Turn always completes within a single in-memory invocation. `resume(session)` must support resuming from any persisted event boundary:
     - Process crashed after `assistant(toolCalls)` was persisted: upon recovery, run only the tool calls that do not yet have a `tool-result`, **without re-invoking the initial LLM call**.
     - Tool triggered HITL approval suspension (`approval-requested` + `turn-ended(suspended)` persisted): once an external `approval-resolved` event is appended, calling `resume()` continues execution or writes a rejection result.
     - `turn-ended(failed)` allows retrying via `resume()`; other terminal states (`completed` / `max-steps` / `cancelled`) must return idempotently when `resume()` is called.

4. **Lease Epoch Isolation (Fencing Token)**
   - In managed mode, all remote writes (`appendEvents`, `renewLease`, `completeTask`, `suspendTask`, `failTask`) carry `leaseId` and `epoch: bigint`.
   - Once the server returns a `ConnectError` with status `Code.FailedPrecondition` (indicating the lease has been taken over by a newer Worker with a higher epoch), the current Worker must immediately abort its local `AbortController` and **exit silently**, strictly refraining from executing further tools or calling `failTask` to pollute the new lease state.

5. **CQRS Separation of Commands and SSE Event Streams**
   - User-plane write endpoints (`POST /api/sessions/:id/{messages,approvals/:toolCallId,resume,cancel}`) return `202 Accepted` asynchronously without blocking until model completion.
   - State progression is pushed uniformly via `GET /api/sessions/:id/events` SSE: persisted event frames (`event`) carry `id: <seq>`, supporting lossless replay on reconnect via `?since=<seq>` and browser `Last-Event-ID` (ensure history replay and subscription registration occur in the same synchronous block to avoid dropped frames); `delta` and `status` are ephemeral frames without `id` and are not replayed.

6. **Cordis Plugin Scopes & Clean Teardown**
   - All registrations (`llm.registerAdapter`, `tools.register`, `systemPrompt.section`, timers, HTTP servers, background polling loops) must be bound to `ctx.effect(() => cleanup)`, ensuring `app.fiber.dispose()` thoroughly tears down all resources, connections, and child services and supports re-mounting.

---

## 5. Coding Standards & Extension Guide

### TypeScript & Module Import Constraints (Important)

- **No non-erasable TypeScript syntax**: Because Node.js runs `.ts` files directly via native type stripping, hand-written source code **must not use** `enum` (use string literal union types instead), constructor parameter properties (such as `constructor(private x: number)` — use explicit class field declarations instead), or `namespace` declarations with runtime output.
- **Explicit file extensions**:
  - Relative imports of `.ts` source files within a package **must include the `.ts` extension** (e.g., `import { Router } from './http.ts'`).
  - Imports of generated files under `packages/protocol/src/gen/` must use the `.js` extension.
- **Do not manually edit generated code**: `packages/protocol/src/gen/kepler/v1/*` is generated by `buf.gen.ts.yaml` in the main Kepler repository; when syncing protocol changes, replace the generated artifacts wholesale rather than hand-editing.
- **Type imports & module augmentation**: Always use `import type` for type-only references; to pull in a package's `declare module '@deepseek-ai/cordis'` service/event type augmentations without a runtime import, use `import type {} from '@kepler/xxx'`.

### Code Style & Dependency Principles

- **Formatting**: 4-space indentation (see `.editorconfig`), no semicolons, single-quoted strings, UTF-8 encoding.
- **Minimal dependencies**: Prefer Node.js built-in modules and Web standard APIs (`fetch`, `ReadableStream`, `TextDecoder`, `AbortController`, `crypto.randomUUID`, `node:http`, `node:test`, `node:assert/strict`); avoid introducing third-party runtime libraries unless necessary.
- **Cordis event naming**: Use `<domain>/<action>` naming by domain (e.g., `session/persist`, `session/event`, `llm/stream`, `tools/pre-execute`, `agent/text-delta`).

### Common Extension Patterns

- **Adding a new LLM provider**: Create a `@kepler/llm-<provider>` package implementing the `LlmAdapter` interface, and call `ctx.effect(() => ctx.llm.registerAdapter('<provider>', adapter))` in `apply(ctx, config)`.
- **Registering a new tool or security policy**: Call `ctx.effect(() => ctx.tools.register({ name, description, parameters, requireApproval?, execute }))`; mount global interception, auditing, or dynamic approval policies on `ctx.on('tools/pre-execute', (exec, next) => ...)`.
- **Extending the system prompt**: Call `ctx.effect(() => ctx.systemPrompt.section({ id, order, render }))`.
- **Evolving the session event protocol**: Update `@kepler/protocol/src/protocol.ts`, regenerate `packages/protocol/src/gen/`, add matching `toProtoEvent` / `fromProtoEvent` branches in `@kepler/session-remote/src/codec.ts`, and add Protobuf round-trip tests in `test-cordis.mjs` along with rendering branches in frontend `timeline.ts`.

### Testing & Commit Conventions

- After modifying or adding features, run `npm test` to verify `test-cordis.mjs`; use `t.after(() => app.fiber.dispose())` to clean up contexts in new tests, and mock external network requests with `t.mock.method(globalThis, 'fetch', ...)`.
- Follow Conventional Commits for Git commit messages (e.g., `feat(agent-loop): ...`, `fix(webserver): ...`, `build(protocol): ...`).
