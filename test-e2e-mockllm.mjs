// M2-W2-S5 cross-repo end-to-end acceptance test:
// Real Go kepler-mockllm binary (loading deploy/mockllm scenarios and fault injection) + TS Kepler-Harness @kepler/llm-openai generic adapter.
// Covers:
//   1. Multi-step tool-calling scenario (mock-two-step-tools: python_exec -> http_proxy -> summarized final answer, both streaming and non-streaming modes) and multi-turn conversation (mock-multi-turn)
//   2. HTTP 429 fault injection (X-Mock-Fault: 429, Times: 2, Retry-After) backoff retry completing multi-step tasks, while verifying /metrics fault counters
//   3. Malformed JSON (malformed_json) and truncated tool arguments (truncate_tool_args) faults intercepting bad args, avoiding side-effecting tools, failing gracefully or recovering on retry
//   4. TelemetryOtel W3C traceparent cross-process propagation to kepler-mockllm

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { describe, it } from 'node:test'
import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import * as openai from '@kepler/llm-openai'
import TelemetryOtel from '@kepler/telemetry-otel'
import { InMemorySpanExporter } from '@opentelemetry/sdk-trace-base'

const MOCKLLM_BIN = process.env.KEPLER_MOCKLLM_BIN
    ?? resolve('..', 'Kepler', 'bin', process.platform === 'win32' ? 'kepler-mockllm.exe' : 'kepler-mockllm')
const SCENARIOS_DIR = process.env.KEPLER_MOCKLLM_SCENARIOS
    ?? resolve('..', 'Kepler', 'deploy', 'mockllm')
const MOCKLLM_ADDR = process.env.KEPLER_MOCKLLM_E2E_ADDR ?? '127.0.0.1:18089'
const BASE_URL = `http://${MOCKLLM_ADDR}`

async function waitHealthy(url, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
        try {
            const res = await fetch(`${url}/healthz`)
            if (res.ok) return
        } catch {
            // Wait for kepler-mockllm to start
        }
        await new Promise(r => setTimeout(r, 80))
    }
    throw new Error(`kepler-mockllm at ${url} did not become healthy within ${timeoutMs}ms`)
}

async function createMockAgent(t, config) {
    const app = new Context()
    t.after(() => app.fiber.dispose())
    await app.plugin(agentSpine, {
        persona: 'You are the Kepler cross-repo integration assistant.',
        agent: { provider: config.provider ?? 'mock' },
    })
    await app.plugin(openai, {
        provider: config.provider ?? 'mock',
        label: 'MockLLM',
        baseURL: `${BASE_URL}/v1`,
        ...config,
    })
    return app
}

function registerTwoStepTools(app) {
    const calls = []
    app.tools.register({
        name: 'python_exec',
        description: 'Execute Python code inside a sandbox',
        parameters: {
            type: 'object',
            properties: { code: { type: 'string' } },
            required: ['code'],
        },
        execute: args => {
            calls.push({ name: 'python_exec', args })
            assert.equal(args.code, 'print(2 + 3)')
            return '5'
        },
    })
    app.tools.register({
        name: 'http_proxy',
        description: 'Send HTTP requests through a credential-isolated proxy',
        parameters: {
            type: 'object',
            properties: {
                target: { type: 'string' },
                method: { type: 'string' },
                path: { type: 'string' },
                body: { type: 'object' },
            },
            required: ['target', 'method', 'path'],
        },
        execute: args => {
            calls.push({ name: 'http_proxy', args })
            assert.equal(args.target, 'demo')
            assert.equal(args.method, 'POST')
            assert.equal(args.path, '/charge')
            assert.deepEqual(args.body, { amount: 5 })
            return `charged:${args.body.amount}`
        },
    })
    return calls
}

describe('Kepler M2-W2-S5 cross-repo Mock LLM + generic OpenAI adapter E2E', () => {
    it('completes multi-step tool calls, 429 backoff retries, and graceful failure/recovery on malformed JSON and truncated args', async t => {
        assert.ok(existsSync(MOCKLLM_BIN), `kepler-mockllm binary not found: ${MOCKLLM_BIN}`)
        assert.ok(existsSync(SCENARIOS_DIR), `scenarios directory not found: ${SCENARIOS_DIR}`)

        const proc = spawn(MOCKLLM_BIN, [
            '-addr', MOCKLLM_ADDR,
            '-scenarios', SCENARIOS_DIR,
            '-seed', '42',
            '-chunk-delay', '0ms',
        ], {
            stdio: ['ignore', 'pipe', 'pipe'],
        })
        let stderr = ''
        proc.stderr.on('data', chunk => { stderr += chunk.toString() })
        t.after(() => {
            if (!proc.killed) proc.kill()
        })
        await waitHealthy(BASE_URL)

        // Verify model list automatically registered all scenario models
        const modelsRes = await fetch(`${BASE_URL}/v1/models`)
        assert.equal(modelsRes.status, 200)
        const modelsJson = await modelsRes.json()
        const modelIds = modelsJson.data.map(m => m.id)
        assert.ok(modelIds.includes('mock-two-step-tools'), `expected mock-two-step-tools in ${modelIds}`)
        assert.ok(modelIds.includes('mock-multi-turn'), `expected mock-multi-turn in ${modelIds}`)

        // Scenario 1A: streaming SSE runs two-step tool scenario (python_exec -> http_proxy -> summarized answer)
        const streamApp = await createMockAgent(t, { model: 'mock-two-step-tools' })
        const exporter = new InMemorySpanExporter()
        await streamApp.plugin(TelemetryOtel, { serviceName: 'e2e-mockllm-worker', spanExporter: exporter })
        const streamToolCalls = registerTwoStepTools(streamApp)
        const streamChunks = []
        streamApp.on('agent/text-delta', (_, text) => streamChunks.push(text))

        const traceId = '11223344556677889900aabbccddeeff'
        const streamSession = streamApp.sessions.create()
        const streamReply = await streamApp.telemetry.withTraceparent(
            `00-${traceId}-0011223344556677-01`,
            'e2e.two_step_tools',
            {},
            () => streamApp.agentLoop.run(streamSession, 'Please compute 2+3 and execute charge'),
        )
        assert.equal(streamReply, 'All done! Computed result=5, proxy returned=charged:5.')
        assert.equal(streamToolCalls.length, 2)
        assert.deepEqual(streamToolCalls.map(c => c.name), ['python_exec', 'http_proxy'])
        assert.ok(streamChunks.join('').includes('All done! Computed result=5, proxy returned=charged:5.'))

        const chatSpans = exporter.getFinishedSpans().filter(s => s.name === 'gen_ai.chat')
        assert.equal(chatSpans.length, 3, 'two-step-tools should emit 3 gen_ai.chat spans')
        assert.ok(chatSpans.every(s => s.spanContext().traceId === traceId))

        // Scenario 1B: non-streaming JSON mode (capabilities.streaming=false) also completes two-step tool calls
        const nonStreamApp = await createMockAgent(t, {
            model: 'mock-two-step-tools',
            capabilities: { streaming: false },
        })
        const nonStreamToolCalls = registerTwoStepTools(nonStreamApp)
        const nonStreamReply = await nonStreamApp.agentLoop.run(nonStreamApp.sessions.create(), 'non-streaming execution')
        assert.equal(nonStreamReply, 'All done! Computed result=5, proxy returned=charged:5.')
        assert.equal(nonStreamToolCalls.length, 2)

        // Scenario 1C: stateless replay of multi-turn conversation scenario (mock-multi-turn)
        const chatApp = await createMockAgent(t, { model: 'mock-multi-turn' })
        const chatSession = chatApp.sessions.create()
        assert.equal(await chatApp.agentLoop.run(chatSession, 'hello'), 'Turn 1 received: hello. Please provide the next requirement.')
        assert.equal(await chatApp.agentLoop.run(chatSession, 'more details'), 'Turn 2 confirmed: more details. Anything else to add?')

        // Scenario 2: 429 fault injection (2 consecutive 429s + Retry-After on Step 0) retries with backoff and completes both tool steps
        const retry429App = await createMockAgent(t, {
            model: 'mock-two-step-tools',
            headers: {
                'X-Mock-Fault': '429',
                'X-Mock-Fault-Step': '0',
                'X-Mock-Fault-Times': '2',
                'X-Mock-Fault-Key': 'e2e-429-retry',
                'X-Mock-Retry-After': '0.05',
            },
            retry: { maxRetries: 2, baseDelayMs: 20, maxDelayMs: 2000, jitterRatio: 0 },
        })
        const retry429ToolCalls = registerTwoStepTools(retry429App)
        const retryStart = Date.now()
        const retry429Reply = await retry429App.agentLoop.run(retry429App.sessions.create(), 'retry with 429 fault')
        assert.equal(retry429Reply, 'All done! Computed result=5, proxy returned=charged:5.')
        assert.equal(retry429ToolCalls.length, 2)
        assert.ok(Date.now() - retryStart >= 80, 'should honor two 50ms Retry-After waits')

        // Scenario 3A: persistent malformed JSON -> graceful failure, session returns to idle and persists turn-ended(failed)
        const malformedApp = await createMockAgent(t, {
            model: 'mock-two-step-tools',
            headers: { 'X-Mock-Fault': 'malformed_json' },
            retry: { maxRetries: 0 },
        })
        const malformedCalls = registerTwoStepTools(malformedApp)
        const malformedSession = malformedApp.sessions.create()
        const statuses = []
        malformedApp.on('agent/status', (_, status) => statuses.push(status))
        await assert.rejects(
            malformedApp.agentLoop.run(malformedSession, 'trigger malformed JSON'),
            err => err instanceof openai.LlmProtocolError && err.code === 'malformed_json',
        )
        assert.equal(malformedCalls.length, 0)
        assert.equal(malformedSession.log.at(-1).type, 'turn-ended')
        assert.equal(malformedSession.log.at(-1).status, 'failed')
        assert.deepEqual(statuses, ['busy', 'idle'])

        // Scenario 3B: transient malformed JSON (Times=1) recovers automatically when retryOnProtocolError is enabled
        const malformedRetryApp = await createMockAgent(t, {
            model: 'mock-two-step-tools',
            headers: {
                'X-Mock-Fault': 'malformed_json',
                'X-Mock-Fault-Step': '0',
                'X-Mock-Fault-Times': '1',
                'X-Mock-Fault-Key': 'e2e-malformed-retry',
            },
            retry: { maxRetries: 1, baseDelayMs: 20, retryOnProtocolError: true, jitterRatio: 0 },
        })
        const malformedRetryCalls = registerTwoStepTools(malformedRetryApp)
        const malformedRetryReply = await malformedRetryApp.agentLoop.run(malformedRetryApp.sessions.create(), 'retry transient malformed JSON')
        assert.equal(malformedRetryReply, 'All done! Computed result=5, proxy returned=charged:5.')
        assert.equal(malformedRetryCalls.length, 2)

        // Scenario 3C: truncated tool arguments (truncate_tool_args) -> intercepted by validation, never executes side-effecting tools, fails gracefully
        const truncApp = await createMockAgent(t, {
            model: 'mock-two-step-tools',
            headers: {
                'X-Mock-Fault': 'truncate_tool_args',
                'X-Mock-Fault-Step': '0',
            },
            retry: { maxRetries: 0 },
        })
        const truncCalls = registerTwoStepTools(truncApp)
        const truncSession = truncApp.sessions.create()
        await assert.rejects(
            truncApp.agentLoop.run(truncSession, 'trigger truncated tool args'),
            err => err instanceof openai.LlmProtocolError && err.code === 'malformed_tool_args',
        )
        assert.equal(truncCalls.length, 0, 'truncated tool arguments must never invoke python_exec or http_proxy')
        assert.equal(truncSession.log.at(-1).type, 'turn-ended')
        assert.equal(truncSession.log.at(-1).status, 'failed')

        // Scenario 4: verify Prometheus /metrics recorded all injected fault counts
        const metricsRes = await fetch(`${BASE_URL}/metrics`)
        assert.equal(metricsRes.status, 200)
        const metricsText = await metricsRes.text()
        assert.match(metricsText, /kepler_mockllm_faults_total\{fault="429"\} 2/, `metrics:\n${metricsText}\nstderr:\n${stderr}`)
        assert.match(metricsText, /kepler_mockllm_faults_total\{fault="malformed_json"\} 2/)
        assert.match(metricsText, /kepler_mockllm_faults_total\{fault="truncate_tool_args"\} 1/)
    })
})
