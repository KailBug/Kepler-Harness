// Managed-mode remote persistence plugin: attaches to the session/persist waterfall,
// writing events to Kepler via Connect-RPC AppendEvents (with leaseId + epoch) before committing to local memory or executing any tools.

import { type Context, Service } from '@deepseek-ai/cordis'
import { createClient, type Client } from '@connectrpc/connect'
import { createConnectTransport } from '@connectrpc/connect-node'
import { WorkerService } from '@kepler/protocol/connect'
import type {} from '@kepler/session'
import { toProtoEvent } from './codec.ts'

export type WorkerRpcClient = Client<typeof WorkerService>

export interface LeaseBinding {
    leaseId: string
    epoch: bigint
    agentId?: string
    tenant?: string
}

export interface Config {
    // Kepler server address, e.g. http://127.0.0.1:8080 (either baseUrl or client must be provided)
    baseUrl?: string
    // Optional pre-configured Connect-RPC client (useful for sharing a connection with @kepler/worker or mocking in unit tests)
    client?: WorkerRpcClient
    // When true, writes for sessions without a bound lease will throw an error immediately
    strict?: boolean
}

declare module '@deepseek-ai/cordis' {
    interface Context {
        remoteSession: RemoteSessionStore
    }
}

export function createWorkerClient(baseUrl: string): WorkerRpcClient {
    const transport = createConnectTransport({
        baseUrl: baseUrl.replace(/\/+$/, ''),
        httpVersion: '1.1',
    })
    return createClient(WorkerService, transport)
}

export class RemoteSessionStore extends Service {
    static inject = ['sessions']

    readonly client: WorkerRpcClient
    private leases = new Map<string, LeaseBinding>()
    private strict: boolean

    constructor(ctx: Context, config: Config = {}) {
        super(ctx, 'remoteSession')
        if (config.client) {
            this.client = config.client
        } else if (config.baseUrl) {
            this.client = createWorkerClient(config.baseUrl)
        } else {
            throw new Error('session-remote requires either config.baseUrl or config.client')
        }
        this.strict = Boolean(config.strict)

        ctx.on('session/persist', async (session, event, next) => {
            const lease = this.leases.get(session.id)
            if (!lease) {
                if (this.strict) throw new Error(`session "${session.id}" has no active Kepler lease`)
                return next()
            }
            const traceparent = (this.ctx.get('telemetry') as any)?.currentTraceparent?.()
            const response = await this.client.appendEvents(
                {
                    sessionId: session.id,
                    leaseId: lease.leaseId,
                    epoch: lease.epoch,
                    events: [toProtoEvent(event)],
                },
                traceparent ? { headers: { traceparent } } : undefined,
            )
            event.seq = Number(response.lastSeq)
            return next()
        })

        ctx.effect(() => () => this.leases.clear())
    }

    // Binds a Kepler lease to the currently executing session; returns an unbind callback that must be called when the task ends.
    bindLease(sessionId: string, lease: LeaseBinding): () => void {
        this.leases.set(sessionId, lease)
        return () => {
            if (this.leases.get(sessionId) === lease) {
                this.leases.delete(sessionId)
            }
        }
    }

    getLease(sessionId: string): LeaseBinding | undefined {
        return this.leases.get(sessionId)
    }
}

export default RemoteSessionStore
