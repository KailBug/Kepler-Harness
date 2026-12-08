// W4 Step 4 real multi-process Worker kill -9 crash recovery and idempotency E2E test:
// Spawns real PostgreSQL 16 + real Go keplerd + 2 separate OS-process TS Workers (Worker A and Worker B).
//
// Verifies two of the most destructive crash points:
//   Scenario A (SIGKILL Worker A after external side effect finishes, before tool-result is written back to PG):
//     Worker B takes over at epoch=2 after lease expiry, replays the same Idempotency-Key hitting the PG idempotency cache;
//     the upstream billing endpoint is still hit only once (zero double charges) and the task recovers 100%.
//   Scenario B (SIGKILL Worker A after the 1st tool in a multi-tool call is persisted and before the 2nd tool runs):
//     Worker B takes over at epoch=2, skips the already persisted 1st tool (without re-entering the sandbox), and executes only the 2nd tool to finish.

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { createServer } from 'node:http'
import { resolve } from 'node:path'
import { describe, it } from 'node:test'

const KEPLERD_BIN = process.env.KEPLERD_BIN ?? resolve('..', 'Kepler', 'bin', process.platform === 'win32' ? 'keplerd.exe' : 'keplerd')
const WORKER_SCRIPT = resolve('scripts', 'failover-worker.mjs')
const DATABASE_URL = process.env.KEPLER_DATABASE_URL ?? 'postgres://kepler:kepler_dev_password@127.0.0.1:5432/kepler?sslmode=disable'
const DOCKER_CMD = process.env.KEPLER_DOCKER_CMD ?? (process.platform === 'win32' ? 'wsl -e docker' : 'docker')
const SANDBOX_RUNTIME = process.env.KEPLER_SANDBOX_RUNTIME ?? 'runsc'
const HTTP_ADDR = process.env.KEPLER_FAILOVER_ADDR ?? '127.0.0.1:18082'
const BASE_URL = `http://${HTTP_ADDR}`
const LEASE_TTL = '2s'

async function waitHealthy(url, logs, timeoutMs = 10_000) {
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
        try {
            const res = await fetch(`${url}/healthz`)
            if (res.ok) return
        } catch {
            // Wait for service startup
        }
        await new Promise(r => setTimeout(r, 100))
    }
    throw new Error(`keplerd at ${url} did not become healthy\nlogs:\n${logs.join('')}`)
}

function spawnWorkerProcess(env) {
    const child = spawn(process.execPath, [WORKER_SCRIPT], {
        env: { ...process.env, ...env },
        stdio: ['ignore', 'pipe', 'pipe'],
    })
    let stdoutBuf = ''
    let stderrBuf = ''
    const waiters = []
    child.stdout.on('data', chunk => {
        stdoutBuf += chunk.toString()
        for (let i = waiters.length - 1; i >= 0; i--) {
            if (stdoutBuf.includes(waiters[i].marker)) {
                const { resolve: done, timer } = waiters.splice(i, 1)[0]
                clearTimeout(timer)
                done(stdoutBuf)
            }
        }
    })
    child.stderr.on('data', chunk => {
        stderrBuf += chunk.toString()
    })

    const waitFor = (marker, timeoutMs = 15_000) => {
        if (stdoutBuf.includes(marker)) return Promise.resolve(stdoutBuf)
        return new Promise((done, reject) => {
            const timer = setTimeout(() => {
                reject(new Error(`worker ${env.KEPLER_WORKER_ID} timed out waiting for "${marker}"\nstdout:\n${stdoutBuf}\nstderr:\n${stderrBuf}`))
            }, timeoutMs)
            waiters.push({ marker, resolve: done, timer })
        })
    }

    const hardKill = () => new Promise(done => {
        if (child.exitCode !== null || child.signalCode !== null) return done()
        child.once('exit', () => done())
        // Hard kill (Linux SIGKILL / Windows TerminateProcess), bypassing any cleanup handlers
        child.kill('SIGKILL')
    })

    return { child, waitFor, hardKill, logs: () => ({ stdout: stdoutBuf, stderr: stderrBuf }) }
}

async function waitForSessionIdle(sessionId, minSeq, timeoutMs = 25_000) {
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
        const res = await fetch(`${BASE_URL}/api/sessions/${sessionId}`)
        if (res.ok) {
            const data = await res.json()
            if (data.session.status === 'idle' && data.session.lastSeq >= minSeq) {
                return data
            }
        }
        await new Promise(r => setTimeout(r, 150))
    }
    const finalRes = await fetch(`${BASE_URL}/api/sessions/${sessionId}`)
    throw new Error(`session ${sessionId} did not settle to idle (minSeq=${minSeq}): ${await finalRes.text()}`)
}

describe('Kepler W4 Step 4 real multi-Worker kill -9 crash recovery and idempotency protection', () => {
    it('Scenario A (SIGKILL after side effect, before tool-result persist) and Scenario B (SIGKILL mid multi-tool) both recover 100% with zero duplicate side effects', async t => {
        assert.ok(existsSync(KEPLERD_BIN), `keplerd binary not found: ${KEPLERD_BIN}`)
        assert.ok(existsSync(WORKER_SCRIPT), `child worker script not found: ${WORKER_SCRIPT}`)

        // 1. Start a controlled upstream billing service with exact hit counting per orderId
        const hitsByOrder = new Map()
        const upstream = createServer(async (req, res) => {
            let body = ''
            for await (const chunk of req) body += chunk
            const parsed = body ? JSON.parse(body) : {}
            const orderId = parsed.orderId ?? 'unknown'
            const count = (hitsByOrder.get(orderId) ?? 0) + 1
            hitsByOrder.set(orderId, count)
            res.writeHead(200, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ orderId, charged: true, hitCount: count }))
        })
        await new Promise(done => upstream.listen(0, '127.0.0.1', done))
        t.after(() => new Promise(done => { upstream.closeAllConnections(); upstream.close(done) }))
        const upstreamPort = upstream.address().port

        const proxyTargets = JSON.stringify([{
            name: 'billing_api',
            baseUrl: `http://127.0.0.1:${upstreamPort}`,
            secret: 'failover-secret-0001',
            allowedMethods: ['POST'],
            requireApproval: false,
        }])

        // 2. Start real Go keplerd (short lease KEPLER_LEASE_TTL=2s to speed up takeover verification)
        const keplerdLogs = []
        const keplerd = spawn(KEPLERD_BIN, [], {
            env: {
                ...process.env,
                KEPLER_HTTP_ADDR: HTTP_ADDR,
                KEPLER_STORE: 'postgres',
                KEPLER_DATABASE_URL: DATABASE_URL,
                KEPLER_LEASE_TTL: LEASE_TTL,
                KEPLER_DOCKER_CMD: DOCKER_CMD,
                KEPLER_SANDBOX_RUNTIME: SANDBOX_RUNTIME,
                KEPLER_PROXY_TARGETS: proxyTargets,
            },
            stdio: ['ignore', 'pipe', 'pipe'],
        })
        keplerd.stdout.on('data', c => keplerdLogs.push(c.toString()))
        keplerd.stderr.on('data', c => keplerdLogs.push(c.toString()))
        t.after(() => { if (!keplerd.killed) keplerd.kill() })

        await waitHealthy(BASE_URL, keplerdLogs)

        // =========================================================================
        // Scenario A: Worker A is SIGKILLed after upstream charge succeeds and before tool-result is written back to PG
        // =========================================================================
        const workerA1 = spawnWorkerProcess({
            KEPLER_URL: BASE_URL,
            KEPLER_WORKER_ID: 'worker-A-crash1',
            CRASH_STAGE: 'before-tool-result',
        })
        t.after(() => workerA1.hardKill())
        await workerA1.waitFor('WORKER_READY:worker-A-crash1')

        const { session: sessA } = await (await fetch(`${BASE_URL}/api/sessions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ agentId: 'failover-a' }),
        })).json()

        const sendA = await fetch(`${BASE_URL}/api/sessions/${sessA.id}/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text: 'Please execute single-tool-charge' }),
        })
        assert.equal(sendA.status, 202)

        // Wait until Worker A reaches the critical point (upstream charged, tool-result not yet written to PG), then SIGKILL immediately!
        await workerA1.waitFor('READY_TO_KILL:worker-A-crash1:tool-result')
        assert.equal(hitsByOrder.get('ord-001'), 1, 'upstream billing should have executed once before hard kill')
        await workerA1.hardKill()

        // Verify PG state at the moment of SIGKILL: only user(1) + assistant(2), no tool-result(3) yet, and epoch=1
        const midA = await (await fetch(`${BASE_URL}/api/sessions/${sessA.id}`)).json()
        assert.deepEqual(midA.events.map(e => [e.seq, e.type]), [[1, 'user'], [2, 'assistant']])
        assert.equal(midA.session.leaseEpoch, 1)

        // Spawn healthy standby Worker B (no crash injection)
        const workerB = spawnWorkerProcess({
            KEPLER_URL: BASE_URL,
            KEPLER_WORKER_ID: 'worker-B-standby',
        })
        t.after(() => workerB.hardKill())
        await workerB.waitFor('WORKER_READY:worker-B-standby')

        // Wait for the 2s lease to expire so Worker B takes over automatically at epoch=2 and finishes the task
        const doneA = await waitForSessionIdle(sessA.id, 5)
        assert.equal(doneA.session.leaseEpoch, 2, 'Worker B should take over at epoch=2 after lease expiration')
        assert.deepEqual(doneA.events.map(e => [e.seq, e.type]), [
            [1, 'user'],
            [2, 'assistant'],
            [3, 'tool-result'],
            [4, 'assistant'],
            [5, 'turn-ended'],
        ])
        assert.match(doneA.events[3].text, /Failover complete \(worker-B-standby\)/)
        // Core invariant: even though Worker A crashed between billing and persistence, upstream billing executed strictly once!
        assert.equal(hitsByOrder.get('ord-001'), 1, 'duplicate billing is forbidden; Worker B must hit the MCP Gateway idempotency cache')

        // Audit table verification: the same tool has 1 ok entry (Worker A) and 1 cached entry (Worker B)
        const auditA = await (await fetch(`${BASE_URL}/api/v1/audit?sessionId=${sessA.id}`)).json()
        assert.deepEqual(auditA.entries.map(e => e.status), ['cached', 'ok'])

        // =========================================================================
        // Scenario B: two-step tool call; SIGKILL Worker A2 after 1st tool (sandbox python_exec) is persisted
        // =========================================================================
        // Stop Worker B first so crash-injected Worker A2 acquires the initial task
        await workerB.hardKill()

        const workerA2 = spawnWorkerProcess({
            KEPLER_URL: BASE_URL,
            KEPLER_WORKER_ID: 'worker-A-crash2',
            CRASH_STAGE: 'after-first-tool',
        })
        t.after(() => workerA2.hardKill())
        await workerA2.waitFor('WORKER_READY:worker-A-crash2')

        const { session: sessB } = await (await fetch(`${BASE_URL}/api/sessions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ agentId: 'failover-b' }),
        })).json()

        const sendB = await fetch(`${BASE_URL}/api/sessions/${sessB.id}/messages`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ text: 'Please execute two-step-task' }),
        })
        assert.equal(sendB.status, 202)

        // Wait until the 1st tool (python_exec) is persisted and the 2nd tool (http_proxy) is about to run, then hard kill Worker A2
        await workerA2.waitFor('READY_TO_KILL:worker-A-crash2:call-step2-bill')
        await workerA2.hardKill()

        const midB = await (await fetch(`${BASE_URL}/api/sessions/${sessB.id}`)).json()
        assert.deepEqual(midB.events.map(e => [e.seq, e.type]), [[1, 'user'], [2, 'assistant'], [3, 'tool-result']])
        assert.equal(midB.events[2].content, '42')
        assert.equal(hitsByOrder.get('ord-002') ?? 0, 0)

        // Spawn Worker B2 to take over: skips the already completed python_exec and runs only the 2nd tool http_proxy
        const workerB2 = spawnWorkerProcess({
            KEPLER_URL: BASE_URL,
            KEPLER_WORKER_ID: 'worker-B2-standby',
        })
        t.after(() => workerB2.hardKill())
        await workerB2.waitFor('WORKER_READY:worker-B2-standby')

        const doneB = await waitForSessionIdle(sessB.id, 6)
        assert.equal(doneB.session.leaseEpoch, 2)
        assert.deepEqual(doneB.events.map(e => [e.seq, e.type]), [
            [1, 'user'],
            [2, 'assistant'],
            [3, 'tool-result'],
            [4, 'tool-result'],
            [5, 'assistant'],
            [6, 'turn-ended'],
        ])
        assert.match(doneB.events[4].text, /Failover complete \(worker-B2-standby\)/)
        assert.equal(hitsByOrder.get('ord-002'), 1)

        // Audit table verification: python_exec ran only once (not re-executed by Worker B2), http_proxy ran once
        const auditB = await (await fetch(`${BASE_URL}/api/v1/audit?sessionId=${sessB.id}`)).json()
        const pyEntries = auditB.entries.filter(e => e.toolName === 'python_exec')
        const proxyEntries = auditB.entries.filter(e => e.toolName === 'http_proxy')
        assert.equal(pyEntries.length, 1, 'already persisted python_exec must not be re-executed by the takeover Worker')
        assert.equal(proxyEntries.length, 1)
    })
})
