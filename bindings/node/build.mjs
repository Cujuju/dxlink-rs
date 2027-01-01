import { execFileSync } from 'node:child_process'
import { copyFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const cwd = dirname(fileURLToPath(import.meta.url))
const target = resolve(cwd, 'target')
const library = { win32: 'dxlink_node.dll', darwin: 'libdxlink_node.dylib', linux: 'libdxlink_node.so' }[process.platform]
if (!library) throw Error('This source build supports Windows, macOS and Linux')
execFileSync('cargo', ['build', '--release', '--target-dir', target], { cwd, stdio: 'inherit' })
copyFileSync(resolve(target, 'release', library), resolve(target, 'dxlink.node'))
