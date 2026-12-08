import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// During development, frontend runs on 5173 and /api proxies to the Harness webserver (default 3000)
export default defineConfig({
    plugins: [react()],
    server: {
        port: 5173,
        proxy: {
            '/api': { target: `http://127.0.0.1:${process.env.PORT ?? 3000}`, changeOrigin: true },
        },
    },
    build: { outDir: 'dist', emptyOutDir: true },
})
