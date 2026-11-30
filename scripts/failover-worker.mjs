// 独立子进程 Worker：供 test-e2e-failover.mjs 拉起多个真实 OS 进程，
// 精确复现 Worker 在不同临界点遭遇 kill -9 (SIGKILL) 后的租约接管、断点恢复与幂等防重入。

import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import RemoteSessionStore from '@kepler/session-remote'
import TelemetryOtel from '@kepler/telemetry-otel'
import McpTools from '@kepler/tools-mcp'
import KeplerWorker from '@kepler/worker'

const keplerUrl = process.env.KEPLER_URL ?? 'http://127.0.0.1:18082'
const workerId = process.env.KEPLER_WORKER_ID ?? `failover-worker-${process.pid}`
// 可选注入崩溃窗口：
// - "before-tool-result"：外部副作用工具刚执行完（上游已扣费），在 tool-result 写回 PG 前卡住，等待父进程 SIGKILL
// - "after-first-tool"：第 1 个工具（python_exec）落盘后、第 2 个工具（http_proxy）执行前卡住，等待父进程 SIGKILL
const crashStage = process.env.CRASH_STAGE ?? ''

const app = new Context()
await app.plugin(agentSpine, { persona: '你是 Kepler 容灾测试助手。' })
await app.plugin(TelemetryOtel, {
    serviceName: 'kepler-harness-worker',
    otlpEndpoint: process.env.KEPLER_OTLP_ENDPOINT,
})
await app.plugin(McpTools, { url: `${keplerUrl}/mcp` })

// 确定性剧本 LLM：
// - 场景 A（含 "单工具扣费"）：调用 1 次 http_proxy -> 根据结果回答
// - 场景 B（含 "两步任务"）：先在单步内同时发出 2 个 toolCalls（python_exec + http_proxy）-> 汇总回答
app.llm.registerAdapter('failover-scripted', {
    async *stream({ messages }) {
        const last = messages.at(-1)
        if (last.role === 'user' && last.content.includes('单工具扣费')) {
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
        if (last.role === 'user' && last.content.includes('两步任务')) {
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
            yield { type: 'text', text: `接管完成（${workerId}）：${toolResults.join(' | ')}` }
            return
        }
        yield { type: 'text', text: 'ok' }
    },
})

// 在指定临界点冻结，通知父进程立即 SIGKILL（模拟真实进程强杀）
if (crashStage === 'before-tool-result') {
    app.on('session/persist', async (_session, event, next) => {
        if (event.type === 'tool-result' && event.toolCallId === 'call-charge-1') {
            process.stdout.write(`READY_TO_KILL:${workerId}:${event.type}\n`)
            await new Promise(() => {}) // 永久阻塞直到收到 SIGKILL
        }
        return next()
    }, true)
}

if (crashStage === 'after-first-tool') {
    app.on('tools/pre-execute', async (exec, next) => {
        if (exec.toolCallId === 'call-step2-bill') {
            process.stdout.write(`READY_TO_KILL:${workerId}:${exec.toolCallId}\n`)
            await new Promise(() => {}) // 第 1 个工具已落盘，第 2 个工具尚未执行，等待 SIGKILL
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
