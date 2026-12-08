// Standalone entry point for Harness: creates root ctx and attaches plugins. The entire Agent is a plugin tree.
// npm run build:web && npm start
// Environment variables: LLM_PROVIDER (openai|mock|deepseek), OPENAI_BASE_URL / KEPLER_MOCKLLM_URL, OPENAI_API_KEY, OPENAI_MODEL,
//                        DEEPSEEK_API_KEY, DEEPSEEK_BASE_URL, DEEPSEEK_MODEL, PORT, HOST

import { Context } from '@deepseek-ai/cordis'
import * as agentSpine from '@kepler/agent-spine'
import * as deepseek from '@kepler/llm-deepseek'
import * as openai from '@kepler/llm-openai'
import * as webserver from '@kepler/webserver'
import { fileURLToPath } from 'node:url'

const env = process.env
const app = new Context()

// Cordis logger only writes to an internal buffer by default; export logs to the console here
app.logger.exporter({
    export: ({ type, name, args }) => {
        const [format = '', ...rest] = args
        const line = `[${new Date().toLocaleTimeString('en-US', { hour12: false })}] ${type.toUpperCase()} ${name}`
        console[type === 'debug' ? 'log' : type](line, format, ...rest)
    },
})

const openAIConfig = openai.openAIConfigFromEnv(env)
const deepseekApiKey = env.DEEPSEEK_API_KEY?.trim()
const activeProvider = openAIConfig ? (openAIConfig.provider ?? 'openai') : (deepseekApiKey ? 'deepseek' : undefined)

// 1. Core suite: llm, sessions, tools, systemPrompt, agentLoop
await app.plugin(agentSpine, {
    agent: activeProvider ? { provider: activeProvider } : {},
})

// 2. Model adapters (supports generic OpenAI-compatible / Mock LLM and DeepSeek preset)
if (openAIConfig) {
    await app.plugin(openai, openAIConfig)
    app.logger('web').info(
        'Enabled OpenAI-compatible adapter: provider=%s, baseURL=%s, model=%s',
        openAIConfig.provider ?? 'openai',
        openAIConfig.baseURL,
        openAIConfig.model,
    )
} else if (deepseekApiKey) {
    await app.plugin(deepseek, { apiKey: deepseekApiKey, baseURL: env.DEEPSEEK_BASE_URL, model: env.DEEPSEEK_MODEL })
} else {
    app.logger('web').warn('OPENAI_BASE_URL / KEPLER_MOCKLLM_URL / DEEPSEEK_API_KEY is not set; please configure .env and restart')
}

// 3. Entry point: web server
await app.plugin(webserver, {
    port: Number(env.PORT ?? 3000),
    host: env.HOST ?? '127.0.0.1',
    staticDir: fileURLToPath(new URL('../dist', import.meta.url)),
})

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
    process.once(signal, async () => {
        await app.fiber.dispose()
        process.exit(0)
    })
}
