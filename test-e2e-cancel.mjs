// M2-W1-S5 cross-language end-to-end cancellation acceptance test:
// Real Go keplerd (Connect-RPC + HTTP/SSE + MCP Gateway) + real TS Kepler-Harness Worker.
// Covers: calling POST /api/sessions/{id}/cancel during a long-running model stream or long-running tool ->
//         Worker triggers AbortController via RenewLease.cancel_requested -> stops within seconds ->
//         SSE receives turn-ended(cancelled) + idle -> session event stream stays intact and can continue next turns.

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
            // Wait for keplerd to start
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

describe('Kepler M2-W1-S5 cross-language cancellation E2E (keplerd + TS Worker AbortController)', () => {
    it('cancelling mid-execution promptly aborts model streams and long-running tools, keeping SSE intact and session reusable', async t => {
        assert.ok(existsSync(KEPLERD_BIN), `keplerd binary not found: ${KEPLERD_BIN}`)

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

        await app.plugin(agentSpine, { persona: 'You are the Kepler cancellation test assistant.' })
        app.tools.register({
            name: 'long_sleep',
            description: 'Simulates a 15s long-running tool',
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
                    yield { type: 'text', text: 'Starting long output...' }
                    await new Promise((resolve, reject) => {
                        const timer = setTimeout(resolve, 15_000)
                        signal?.addEventListener('abort', () => {
                            clearTimeout(timer)
                            streamAborted = true
                            reject(signal.reason ?? new Error('stream aborted'))
                        }, { once: true })
                    })
                    yield { type: 'text', text: 'Should never reach here' }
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

        // Create session
        const createRes = await fetch(`${BASE_URL}/api/sessions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ agentId: 'cancel-e2e' }),
        })
        assert.equal(createRes.status, 201)
        const { session } = await createRes.json()

        // Scenario 1: cancel mid-stream during model streaming output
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

        // Wait for Worker to receive RenewLease.cancelRequested and trigger streamAborted
        const deadline1 = Date.now() + 2000
        while (!streamAborted && Date.now() < deadline1) {
            await new Promise(r => setTimeout(r, 30))
        }
        assert.equal(streamAborted, true, 'LLM stream AbortSignal should fire promptly')
        assert.ok(Date.now() - cancel1Start < 2500, 'stream cancellation should complete within 2.5s')
        assert.ok(frames1.some(f => f.event === 'event' && f.data.type === 'turn-ended' && f.data.status === 'cancelled'))

        // Scenario 2: cancel mid-execution during a long-running tool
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

        // Scenario 3: after cancellation, sending a normal message in the same session completes cleanly with contiguous seq numbers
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
