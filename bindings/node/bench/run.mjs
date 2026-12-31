import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { cycle, generate, handshake, parity, scale, symbols } from './fixture.mjs'

const { WebSocketServer } = parity('ws')
const smoke = process.argv.includes('--smoke')
const clients = ['rust', 'beta', 'single', 'api', 'packed', 'batch', 'shared']
const scenarios = [
  { width: 1, warmCycles: 50, bulkCycles: 400 },
  { width: 32, warmCycles: 16, bulkCycles: 80 },
  { width: 256, warmCycles: 4, bulkCycles: 16 },
].map(s => ({ ...s, frames: generate(s.width) }))

const server = new WebSocketServer({ port: 0, host: '127.0.0.1', perMessageDeflate: false })
await once(server, 'listening')
const url = 'ws://127.0.0.1:' + server.address().port
const path = relative => fileURLToPath(new URL(relative, import.meta.url))
const timeoutMs = 30000

async function measure(round, client, { width, frames, warmCycles, bulkCycles }) {
  const warm = smoke ? cycle : cycle * warmCycles
  const pings = smoke ? 12 : cycle * 3
  const bulk = smoke ? cycle * 2 : cycle * bulkCycles
  const args = [url, width, warm, pings, bulk, cycle, symbols.length, scale].map(String)
  const child = client === 'rust' ? spawn(path('../target/release/replay'), args) :
    spawn(process.execPath, [path('./client.mjs'), client, ...args])
  child.stderr.pipe(process.stderr, { end: false })
  let socket, started, timer
  let phase = 'connecting'
  let seq = 0
  let checksum = 0
  const latencies = []
  function send(count) {
    started = performance.now()
    for (let i = 0; i < count; i++) {
      const frame = frames[seq++ % cycle]
      checksum += frame.sum
      socket.send(frame.msg)
    }
  }
  function connect(ws) {
    socket = ws
    handshake(ws, () => {
      if (phase !== 'connecting') return
      phase = 'warm'
      send(warm)
    })
  }
  try {
    return await new Promise((resolve, reject) => {
      const fail = error => reject(Error([client, width, phase, seq, error].join(' ')))
      timer = setTimeout(() => fail('timeout'), timeoutMs)
      child.on('error', fail)
      child.on('exit', code => fail('exit ' + code))
      server.once('connection', connect)
      createInterface({ input: child.stdout }).on('line', line => {
        const elapsed = performance.now() - started
        const [tag, count, sum] = line.split(' ')
        if (tag !== 'ACK') return
        if (Number(count) !== seq || Number(sum) !== checksum) return fail('invalid ACK ' + line)
        if (phase === 'bulk') {
          latencies.sort((a, b) => a - b)
          const percentile = q => latencies[Math.ceil(q * pings) - 1]
          const events = bulk * width
          resolve({ round, client, width, events, ms: elapsed, eps: events * 1000 / elapsed,
            p50us: percentile(.50), p99us: percentile(.99), checksum })
        } else {
          if (phase === 'ping') latencies.push(elapsed * 1000)
          phase = latencies.length === pings ? 'bulk' : 'ping'
          send(phase === 'bulk' ? bulk : 1)
        }
      })
    })
  } finally {
    clearTimeout(timer)
    server.off('connection', connect)
    socket?.terminate()
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      const exited = once(child, 'exit')
      child.kill()
      await exited
    }
  }
}

try {
  // Each implementation occupies every position once per width.
  for (let round = 0; round < (smoke ? 1 : clients.length); round++) {
    for (let i = 0; i < scenarios.length; i++) {
      const scenario = scenarios[(round + i) % scenarios.length]
      for (let j = 0; j < clients.length; j++) {
        const client = clients[(round + j) % clients.length]
        console.log(JSON.stringify(await measure(round, client, scenario)))
      }
    }
  }
} finally {
  server.close()
}
