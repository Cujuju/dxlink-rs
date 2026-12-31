import { execFileSync } from 'node:child_process'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const cwd = dirname(fileURLToPath(import.meta.url))
const target = resolve(cwd, 'target')
const include = process.env.NODE_INCLUDE_DIR ?? resolve(dirname(process.execPath), '../include/node')
const run = (cmd, args) => execFileSync(cmd, args, { cwd, stdio: 'inherit' })

const flags = {
  darwin: ['-bundle', '-undefined', 'dynamic_lookup', '-framework', 'Security', '-framework', 'CoreFoundation', '-liconv'],
  linux: ['-shared', '-fPIC', '-lssl', '-lcrypto', '-lm', '-ldl', '-lpthread'],
}[process.platform]
if (!flags) throw Error('This source build supports macOS and Linux')
run('cargo', ['build', '--release', '--target-dir', target])
run(process.env.CC ?? 'cc', [
  '-std=c11', '-Wall', '-Wextra', '-Wno-unused-parameter', '-Werror', '-O3', '-I', include,
  'addon.c', 'target/release/libdxlink_node.a', ...flags, '-o', 'target/dxlink.node',
])
