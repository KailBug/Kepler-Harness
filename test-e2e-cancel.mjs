// M2-W1-S5 端到端跨语言取消验收测试：
// 真实 Go keplerd（Connect-RPC + HTTP/SSE + MCP Gateway）+ 真实 TS Kepler-Harness Worker。
// 覆盖：长耗时模型流与长耗时工具运行中调用 POST /api/sessions/{id}/cancel ->
//       Worker 通过 RenewLease.cancel_requested 触发 AbortController -> 几秒内停止 ->
//       SSE 收到 turn-ended(cancelled) + idle -> 会话事件流完整且可继续下一轮对话。

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { describe, it } from 'node:test'
import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import RemoteSessionStore from '@kepler/session-remote'
import KeplerWorker from '@kepler/worker'

const KEPLERD_BIN = process.env.KEPLERD_BIN ?? resolve('..', 'Kepler', 'bin', process.platform === 'win32' ? 'keplerd.exe' : 'keplerd')
const HTTP_ADDR = process.env.KEPLER_CANCEL_E2E_ADDR ?? '127.0.0.1:18085'
const BASE_URL = `http://${HTTP_ADDR}`

async function waitHealthy(url, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
        try {
            const res = await fetch(`${url}/healthz`)
            if (res.ok) return
        } catch {
            // 等待 keplerd 启动
        }
        await new Promise(r => setTimeout(r, 80))
    }
    throw new Error(`keplerd at ${url} did not become healthy within ${timeoutMs}ms`)
}

async function readSseUntil(url, stopWhen) {
    const abort = new AbortController()
    const timeout = setTimeout(() => abort.abort(new Error('SSE read timeout')), 10_000)
    const response = await fetch(url, { signal: abort.signal })
    assert.equal(response.status, 200)
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader()
    const frames = []
    let buffer = ''
    try {
        while (true) {
            const { value, done } = await reader.read()
            if (done) break
            buffer += value
            const parts = buffer.split('\n\n')
            buffer = parts.pop()
            for (const part of parts) {
                const event = /^event: (.*)$/m.exec(part)?.[1]
                const dataRaw = /^data: (.*)$/m.exec(part)?.[1]
                const id = /^id: (.*)$/m.exec(part)?.[1]
                if (!event || !dataRaw) continue
                const frame = { id: id ? Number(id) : undefined, event, data: JSON.parse(dataRaw) }
                frames.push(frame)
                if (stopWhen(frame, frames)) {
                    abort.abort()
                    return frames
                }
            }
        }
    } catch (error) {
        if (!abort.signal.aborted) throw error
        if (abort.signal.reason instanceof Error && abort.signal.reason.message === 'SSE read timeout') {
            throw abort.signal.reason
        }
    } finally {
        clearTimeout(timeout)
    }
    return frames
}

describe('Kepler M2-W1-S5 跨语言取消贯通 E2E (keplerd + TS Worker AbortController)', () => {
    it('运行中取消能迅速中断模型流与长耗时工具，SSE 事件流完整且会话可继续后续对话', async t => {
        assert.ok(existsSync(KEPLERD_BIN), `未找到 keplerd 二进制：${KEPLERD_BIN}`)

        const keplerd = spawn(KEPLERD_BIN, [], {
            env: {
                ...process.env,
                KEPLER_HTTP_ADDR: HTTP_ADDR,
                KEPLER_STORE: 'memory',
                KEPLER_LEASE_TTL: '6s',
            },
            stdio: ['ignore', 'pipe', 'pipe'],
        })
        t.after(() => {
            if (!keplerd.killed) keplerd.kill()
        })
        await waitHealthy(BASE_URL)

        const app = new Context()
        t.after(() => app.fiber.dispose())

        let streamAborted = false
        let toolAborted = false
        let streamStartedResolve
        let toolStartedResolve
        let streamStarted = new Promise(r => { streamStartedResolve = r })
        let toolStarted = new Promise(r => { toolStartedResolve = r })

        await app.plugin(agentSpine, { persona: '你是 Kepler 取消测试助手。' })
        app.tools.register({
            name: 'long_sleep',
            description: '模拟 15s 长耗时工具',
            parameters: { type: 'object', properties: {} },
            execute: (_args, exec) => new Promise((resolve, reject) => {
                toolStartedResolve()
                const timer = setTimeout(() => resolve('unexpected-complete'), 15_000)
                exec.signal?.addEventListener('abort', () => {
                    clearTimeout(timer)
                    toolAborted = true
                    reject(exec.signal.reason ?? new Error('tool aborted'))
                }, { once: true })
            }),
        })
        app.llm.registerAdapter('cancel-e2e-llm', {
            async *stream({ messages, signal }) {
                const last = messages.at(-1)
                if (last.role === 'user' && last.content === 'slow-stream') {
                    streamStartedResolve()
                    yield { type: 'text', text: '开始长输出…' }
                    await new Promise((resolve, reject) => {
                        const timer = setTimeout(resolve, 15_000)
                        signal?.addEventListener('abort', () => {
                            clearTimeout(timer)
                            streamAborted = true
                            reject(signal.reason ?? new Error('stream aborted'))
                        }, { once: true })
                    })
                    yield { type: 'text', text: '不应该到达这里' }
                    return
                }
                if (last.role === 'user' && last.content === 'slow-tool') {
                    return yield { type: 'tool-call', call: { id: 'call-long-1', name: 'long_sleep', arguments: '{}' } }
                }
                yield { type: 'text', text: `ok:${last.content}` }
            },
        })

        await app.plugin(RemoteSessionStore, { baseUrl: BASE_URL, strict: true })
        await app.plugin(KeplerWorker, {
            workerId: 'worker-cancel-e2e',
            renewIntervalMs: 120,
            waitTimeoutMs: 1000,
        })

        // 创建会话
        const createRes = await fetch(`${BASE_URL}/api/sessions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ agentId: 'cancel-e2e' }),
        })
        assert.equal(createRes.status, 201)
        const { session } = await createRes.json()

        // 场景 1：模型流式输出中途取消
        const sse1 = readSseUntil(
            `${BASE_URL}/api/sessions/${session.id}/events?since=0`,
            (f, all) => f.event === 'status' && f.data.status === 'idle' && all.some(x => x.event === 'event' && x.data.type === 'turn-ended'),
        )
        const msg1 = await fetch(`${BASE_URL}/api/sessions/${session.id}/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text: 'slow-stream' }),
        })
        assert.equal(msg1.status, 202)
        await streamStarted

        const cancel1Start = Date.now()
        const cancel1 = await fetch(`${BASE_URL}/api/sessions/${session.id}/cancel`, { method: 'POST' })
        assert.equal(cancel1.status, 202)
        const frames1 = await sse1

        // 等待 Worker 收到 RenewLease.cancelRequested 并触发 streamAborted
        const deadline1 = Date.now() + 2000
        while (!streamAborted && Date.now() < deadline1) {
            await new Promise(r => setTimeout(r, 30))
        }
        assert.equal(streamAborted, true, 'LLM stream AbortSignal should fire promptly')
        assert.ok(Date.now() - cancel1Start < 2500, 'stream cancellation should complete within 2.5s')
        assert.ok(frames1.some(f => f.event === 'event' && f.data.type === 'turn-ended' && f.data.status === 'cancelled'))

        // 场景 2：长耗时工具执行中途取消
        const sse2 = readSseUntil(
            `${BASE_URL}/api/sessions/${session.id}/events?since=2`,
            (f, all) => f.event === 'status' && f.data.status === 'idle' && all.some(x => x.event === 'event' && x.data.type === 'turn-ended'),
        )
        const msg2 = await fetch(`${BASE_URL}/api/sessions/${session.id}/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text: 'slow-tool' }),
        })
        assert.equal(msg2.status, 202)
        await toolStarted

        const cancel2Start = Date.now()
        const cancel2 = await fetch(`${BASE_URL}/api/sessions/${session.id}/cancel`, { method: 'POST' })
        assert.equal(cancel2.status, 202)
        const frames2 = await sse2

        const deadline2 = Date.now() + 2000
        while (!toolAborted && Date.now() < deadline2) {
            await new Promise(r => setTimeout(r, 30))
        }
        assert.equal(toolAborted, true, 'Long tool AbortSignal should fire promptly')
        assert.ok(Date.now() - cancel2Start < 2500, 'tool cancellation should complete within 2.5s')
        assert.ok(frames2.some(f => f.event === 'event' && f.data.type === 'turn-ended' && f.data.status === 'cancelled'))

        // 场景 3：取消后同一会话发送正常消息能够完整执行并收口，且全部事件 seq 连续无洞
        const msg3 = await fetch(`${BASE_URL}/api/sessions/${session.id}/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text: 'hello-after-cancel' }),
        })
        assert.equal(msg3.status, 202)

        const sse3 = await readSseUntil(
            `${BASE_URL}/api/sessions/${session.id}/events?since=5`,
            (f, all) => f.event === 'status' && f.data.status === 'idle' && all.some(x => x.event === 'event' && x.data.type === 'turn-ended' && x.data.status === 'completed'),
        )
        assert.ok(sse3.some(f => f.event === 'event' && f.data.type === 'assistant' && f.data.text === 'ok:hello-after-cancel'))

        const finalRes = await fetch(`${BASE_URL}/api/sessions/${session.id}`)
        const finalBody = await finalRes.json()
        assert.equal(finalBody.session.status, 'idle')
        const seqs = finalBody.events.map(e => e.seq)
        assert.deepEqual(seqs, seqs.map((_, i) => i + 1), `event seq must be contiguous 1..N, got ${seqs}`)
        assert.equal(finalBody.events.filter(e => e.type === 'turn-ended' && e.status === 'cancelled').length, 2)
    })
})
