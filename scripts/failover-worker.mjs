// Standalone child-process Worker: spawned as multiple real OS processes by test-e2e-failover.mjs
// to reproduce lease takeover, checkpoint recovery, and idempotency protection when a Worker receives kill -9 (SIGKILL) at critical points.

import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import RemoteSessionStore from '@kepler/session-remote'
import TelemetryOtel from '@kepler/telemetry-otel'
import McpTools from '@kepler/tools-mcp'
import KeplerWorker from '@kepler/worker'

const keplerUrl = process.env.KEPLER_URL ?? 'http://127.0.0.1:18082'
const workerId = process.env.KEPLER_WORKER_ID ?? `failover-worker-${process.pid}`
// Optional crash injection stages:
// - "before-tool-result": blocks right after the side-effecting tool finishes (upstream already charged) and before tool-result is written to PG, waiting for SIGKILL from parent
// - "after-first-tool": blocks after the 1st tool (python_exec) is persisted and before the 2nd tool (http_proxy) runs, waiting for SIGKILL from parent
const crashStage = process.env.CRASH_STAGE ?? ''

const app = new Context()
await app.plugin(agentSpine, { persona: 'You are the Kepler failover test assistant.' })
await app.plugin(TelemetryOtel, {
    serviceName: 'kepler-harness-worker',
    otlpEndpoint: process.env.KEPLER_OTLP_ENDPOINT,
})
await app.plugin(McpTools, { url: `${keplerUrl}/mcp` })

// Deterministic scripted LLM:
// - Scenario A (contains "single-tool-charge"): invokes http_proxy once -> replies based on result
// - Scenario B (contains "two-step-task"): emits 2 toolCalls in one step (python_exec + http_proxy) -> summarizes answer
app.llm.registerAdapter('failover-scripted', {
    async *stream({ messages }) {
        const last = messages.at(-1)
        if (last.role === 'user' && last.content.includes('single-tool-charge')) {
            yield {
                type: 'tool-call',
                call: {
                    id: 'call-charge-1',
                    name: 'http_proxy',
                    arguments: JSON.stringify({
                        target: 'billing_api',
                        method: 'POST',
                        path: '/v1/charges',
                        body: { orderId: 'ord-001', amount: 199 },
                    }),
                },
            }
            return
        }
        if (last.role === 'user' && last.content.includes('two-step-task')) {
            yield {
                type: 'tool-call',
                call: {
                    id: 'call-step1-py',
                    name: 'python_exec',
                    arguments: JSON.stringify({ code: 'print(6 * 7)' }),
                },
            }
            yield {
                type: 'tool-call',
                call: {
                    id: 'call-step2-bill',
                    name: 'http_proxy',
                    arguments: JSON.stringify({
                        target: 'billing_api',
                        method: 'POST',
                        path: '/v1/charges',
                        body: { orderId: 'ord-002', amount: 42 },
                    }),
                },
            }
            return
        }
        if (last.role === 'tool') {
            const toolResults = messages.filter(m => m.role === 'tool').map(m => m.content)
            yield { type: 'text', text: `Failover complete (${workerId}): ${toolResults.join(' | ')}` }
            return
        }
        yield { type: 'text', text: 'ok' }
    },
})

// Freeze at the specified critical point and signal the parent process to SIGKILL immediately (simulating a hard crash)
if (crashStage === 'before-tool-result') {
    app.on('session/persist', async (_session, event, next) => {
        if (event.type === 'tool-result' && event.toolCallId === 'call-charge-1') {
            process.stdout.write(`READY_TO_KILL:${workerId}:${event.type}\n`)
            await new Promise(() => {}) // Block indefinitely until SIGKILL is received
        }
        return next()
    }, true)
}

if (crashStage === 'after-first-tool') {
    app.on('tools/pre-execute', async (exec, next) => {
        if (exec.toolCallId === 'call-step2-bill') {
            process.stdout.write(`READY_TO_KILL:${workerId}:${exec.toolCallId}\n`)
            await new Promise(() => {}) // 1st tool persisted, 2nd tool not yet executed; wait for SIGKILL
        }
        return next()
    }, true)
}

await app.plugin(RemoteSessionStore, { baseUrl: keplerUrl, strict: true })
await app.plugin(KeplerWorker, {
    workerId,
    waitTimeoutMs: 1_500,
    renewIntervalMs: 5_000,
})

process.stdout.write(`WORKER_READY:${workerId}\n`)

for (const signal of ['SIGINT', 'SIGTERM']) {
    process.once(signal, async () => {
        await app.fiber.dispose()
        process.exit(0)
    })
}
