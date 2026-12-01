import { availableParallelism } from 'node:os'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'

const here = dirname(fileURLToPath(import.meta.url))
const envMaxWorkers = Number.parseInt(process.env.VITEST_MAX_WORKERS ?? '', 10)
const maxWorkers = Number.isFinite(envMaxWorkers) && envMaxWorkers > 0
  ? envMaxWorkers
  : Math.min(availableParallelism(), 2)

export default defineConfig({
  root: process.cwd(),
  test: {
    maxWorkers,
    setupFiles: [resolve(here, 'vitest-package-setup.ts')],
  },
})
