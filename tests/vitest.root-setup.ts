import './vitest.setup.ts'

if (process.env['RAY_HOME'] === undefined) {
  process.env['RAY_HOME'] = 'false'
}
