import { existsSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { resolvePluginDependencies } from '../src/ray-hotplug-compiler.ts'

const tempRoots: string[] = []

afterEach(async () => {
  await Promise.all(tempRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('ray-hotplug-compiler OS-isolated pnpm dependency resolution', () => {
  test('runs offline pnpm dependency install inside sandboxed cache dirs under temp rayHome and fails closed on missing packages', async () => {
    const rayHome = await mkdtemp(join(tmpdir(), 'ray-hotplug-compiler-iso-'))
    tempRoots.push(rayHome)

    const prevOfflineOnly = process.env.RAY_HOTPLUG_OFFLINE_ONLY
    process.env.RAY_HOTPLUG_OFFLINE_ONLY = '1'
    try {
      expect(() =>
        resolvePluginDependencies(
          {
            dependencies: {
              '@ray-test/nonexistent-offline-pkg': '1.0.0',
            },
          },
          rayHome,
        ),
      ).toThrow(/pnpm 隔离依赖安装失败/)

      // Verify sandbox cache dirs were provisioned inside rayHome rather than host HOME/.npmrc
      expect(existsSync(join(rayHome, 'tmp', 'sandbox-cache'))).toBe(true)
      expect(existsSync(join(rayHome, 'plugins', '.deps-cache'))).toBe(true)
    } finally {
      if (prevOfflineOnly === undefined) {
        delete process.env.RAY_HOTPLUG_OFFLINE_ONLY
      } else {
        process.env.RAY_HOTPLUG_OFFLINE_ONLY = prevOfflineOnly
      }
    }
  })
})
