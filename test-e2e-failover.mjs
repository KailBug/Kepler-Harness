// W4 Step 4 真实多进程 Worker kill -9 崩溃恢复与幂等防重入端到端测试：
// 同时拉起真实 PostgreSQL 16 + 真实 Go keplerd + 2 个独立 OS 进程 TS Worker（Worker A 与 Worker B）。
//
// 验证两个最具破坏性的宕机临界点：
//   场景 A（外部副作用已完成、tool-result 尚未写回 PG 时 SIGKILL Worker A）：
//     Worker B 在租约过期后以 epoch=2 接管，重放同一 Idempotency-Key 命中 PG 幂等缓存，
//     上游计费接口仍仅命中 1 次（零重复扣费），任务 100% 恢复完成。
//   场景 B（多工具调用中第 1 个工具已落盘、第 2 个工具未执行时 SIGKILL Worker A）：
//     Worker B 以 epoch=2 接管，跳过已落盘的第 1 个工具（不重复进沙箱），仅执行第 2 个工具并完成任务。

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
            // 等待服务拉起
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
        // 真实强杀（Linux SIGKILL / Windows TerminateProcess），跳过任何清理回调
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

describe('Kepler W4 Step 4 真实多 Worker 进程 kill -9 崩溃恢复与幂等防重入', () => {
    it('场景 A（副作用后、tool-result 落盘前 SIGKILL）与场景 B（多工具中途 SIGKILL）均 100% 恢复且零重复副作用', async t => {
        assert.ok(existsSync(KEPLERD_BIN), `未找到 keplerd 二进制：${KEPLERD_BIN}`)
        assert.ok(existsSync(WORKER_SCRIPT), `未找到子进程脚本：${WORKER_SCRIPT}`)

        // 1. 启动受控上游计费服务，按 orderId 精确计数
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

        // 2. 启动真实 Go keplerd（短租约 KEPLER_LEASE_TTL=2s，加快接管验收）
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
        // 场景 A：Worker A 在上游扣费成功之后、tool-result 写回 PG 之前被 SIGKILL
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
            body: JSON.stringify({ text: '请执行单工具扣费' }),
        })
        assert.equal(sendA.status, 202)

        // 等待 Worker A 走到「上游已扣费、tool-result 尚未写回 PG」的临界点，立刻 SIGKILL！
        await workerA1.waitFor('READY_TO_KILL:worker-A-crash1:tool-result')
        assert.equal(hitsByOrder.get('ord-001'), 1, '强杀前上游计费应已执行 1 次')
        await workerA1.hardKill()

        // 核对强杀瞬间的 PG 状态：只有 user(1) + assistant(2)，尚无 tool-result(3)，且 epoch=1
        const midA = await (await fetch(`${BASE_URL}/api/sessions/${sessA.id}`)).json()
        assert.deepEqual(midA.events.map(e => [e.seq, e.type]), [[1, 'user'], [2, 'assistant']])
        assert.equal(midA.session.leaseEpoch, 1)

        // 拉起健康接管进程 Worker B（无崩溃注入）
        const workerB = spawnWorkerProcess({
            KEPLER_URL: BASE_URL,
            KEPLER_WORKER_ID: 'worker-B-standby',
        })
        t.after(() => workerB.hardKill())
        await workerB.waitFor('WORKER_READY:worker-B-standby')

        // 等待 2s 租约过期，Worker B 自动以 epoch=2 接管并完成任务
        const doneA = await waitForSessionIdle(sessA.id, 5)
        assert.equal(doneA.session.leaseEpoch, 2, '租约过期后应由 Worker B 以 epoch=2 接管')
        assert.deepEqual(doneA.events.map(e => [e.seq, e.type]), [
            [1, 'user'],
            [2, 'assistant'],
            [3, 'tool-result'],
            [4, 'assistant'],
            [5, 'turn-ended'],
        ])
        assert.match(doneA.events[3].text, /接管完成（worker-B-standby）/)
        // 核心硬指标：尽管 Worker A 死在扣费与落盘之间，上游计费接口仍严格只执行了 1 次！
        assert.equal(hitsByOrder.get('ord-001'), 1, '严禁重复扣费！Worker B 必须命中 MCP Gateway 幂等缓存')

        // 审计表核对：同一工具先后留下 1 条 ok（Worker A）和 1 条 cached（Worker B）
        const auditA = await (await fetch(`${BASE_URL}/api/v1/audit?sessionId=${sessA.id}`)).json()
        assert.deepEqual(auditA.entries.map(e => e.status), ['cached', 'ok'])

        // =========================================================================
        // 场景 B：两步工具调用，第 1 个工具（沙箱 python_exec）落盘后 SIGKILL Worker A2
        // =========================================================================
        // 先让 Worker B 暂停不抢首单，由带崩溃注入的 Worker A2 先接任务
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
            body: JSON.stringify({ text: '请执行两步任务' }),
        })
        assert.equal(sendB.status, 202)

        // 等待第 1 个工具（python_exec）结果落盘、第 2 个工具（http_proxy）准备执行时强杀 Worker A2
        await workerA2.waitFor('READY_TO_KILL:worker-A-crash2:call-step2-bill')
        await workerA2.hardKill()

        const midB = await (await fetch(`${BASE_URL}/api/sessions/${sessB.id}`)).json()
        assert.deepEqual(midB.events.map(e => [e.seq, e.type]), [[1, 'user'], [2, 'assistant'], [3, 'tool-result']])
        assert.equal(midB.events[2].content, '42')
        assert.equal(hitsByOrder.get('ord-002') ?? 0, 0)

        // 拉起 Worker B2 接管：跳过已完成的 python_exec，只执行第 2 个工具 http_proxy 并完成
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
        assert.match(doneB.events[4].text, /接管完成（worker-B2-standby）/)
        assert.equal(hitsByOrder.get('ord-002'), 1)

        // 核对审计表：python_exec 仅执行 1 次（未被 Worker B2 重复执行），http_proxy 执行 1 次
        const auditB = await (await fetch(`${BASE_URL}/api/v1/audit?sessionId=${sessB.id}`)).json()
        const pyEntries = auditB.entries.filter(e => e.toolName === 'python_exec')
        const proxyEntries = auditB.entries.filter(e => e.toolName === 'http_proxy')
        assert.equal(pyEntries.length, 1, '已落盘的 python_exec 不应被接管 Worker 重复执行')
        assert.equal(proxyEntries.length, 1)
    })
})
