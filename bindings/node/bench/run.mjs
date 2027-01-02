import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { arch, cpus, loadavg, platform, release } from 'node:os'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { BENCH_RUN_SCHEMA, loadCapture } from './capture.mjs'
import { cycle, generate, handshake, parity, scale, symbols } from './fixture.mjs'

const { WebSocketServer } = parity('ws')
const ALL_CLIENTS = ['rust', 'beta', 'single', 'api', 'packed', 'batch', 'shared']
const DEFAULT_TIMEOUT_MS = 30000

function parseArgs(argv) {
  const opts = {
    smoke: false,
    capture: undefined,
    mode: undefined,
    speed: 1,
    clients: undefined,
    rounds: undefined,
  }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    const next = () => {
      if (i + 1 >= argv.length) throw Error('Missing value for ' + arg)
      return argv[++i]
    }
    switch (arg) {
      case '--smoke': opts.smoke = true; break
      case '--capture': opts.capture = next(); break
      case '--mode': opts.mode = next(); break
      case '--speed': opts.speed = Number(next()); break
      case '--clients': opts.clients = next().split(',').map(s => s.trim()).filter(Boolean); break
      case '--rounds': opts.rounds = Number(next()); break
      default: throw Error('Unknown argument: ' + arg)
    }
  }
  if (opts.capture) {
    opts.mode ??= 'burst'
    if (opts.mode !== 'burst' && opts.mode !== 'paced') {
      throw Error('--mode must be burst or paced when --capture is set')
    }
  } else {
    if (opts.mode && opts.mode !== 'synthetic') {
      throw Error('--mode burst|paced requires --capture <path.ndjson.gz>')
    }
    opts.mode = 'synthetic'
  }
  if (!Number.isFinite(opts.speed) || opts.speed <= 0) {
    throw Error('--speed must be a positive number')
  }
  if (opts.rounds !== undefined && (!Number.isInteger(opts.rounds) || opts.rounds <= 0)) {
    throw Error('--rounds must be a positive integer')
  }
  if (!opts.clients) {
    opts.clients = process.env.BETA_MANIFEST
      ? [...ALL_CLIENTS]
      : ALL_CLIENTS.filter(c => c !== 'beta')
    if (!process.env.BETA_MANIFEST) {
      process.stderr.write('Note: BETA_MANIFEST unset; skipping beta client\n')
    }
  } else {
    for (const c of opts.clients) {
      if (!ALL_CLIENTS.includes(c)) throw Error('Unknown client: ' + c)
    }
    if (opts.clients.includes('beta') && !process.env.BETA_MANIFEST) {
      throw Error('BETA_MANIFEST env var is required for the beta client')
    }
  }
  return opts
}

function execText(cmd, args) {
  try {
    return execFileSync(cmd, args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim()
  } catch {
    return 'unknown'
  }
}

const opts = parseArgs(process.argv.slice(2))
const capture = opts.capture ? loadCapture(opts.capture) : null
if (capture && capture.stats.eventCount === 0) {
  throw Error('Capture contains 0 FEED_DATA events: ' + opts.capture)
}

const path = relative => fileURLToPath(new URL(relative, import.meta.url))
const replayBin = path(process.platform === 'win32'
  ? '../target/release/replay.exe'
  : '../target/release/replay')

const metadata = {
  schema: BENCH_RUN_SCHEMA,
  recordedAt: new Date().toISOString(),
  os: platform(),
  osRelease: release(),
  arch: arch(),
  cpuModel: cpus()[0]?.model ?? 'unknown',
  cores: cpus().length,
  nodeVersion: process.version,
  rustcVersion: execText('rustc', ['--version']),
  gitSha: execText('git', ['rev-parse', 'HEAD']),
  captureSha256: capture ? capture.sha256 : 'synthetic',
  mode: opts.mode,
  ...(opts.mode === 'paced' ? { speed: opts.speed } : {}),
  smoke: opts.smoke,
  loadAvg: loadavg(),
  clients: opts.clients,
}
console.log(JSON.stringify(metadata))

const server = new WebSocketServer({ port: 0, host: '127.0.0.1', perMessageDeflate: false })
await once(server, 'listening')
const url = 'ws://127.0.0.1:' + server.address().port

async function measureSynthetic(round, client, { width, frames, warmCycles, bulkCycles }) {
  const warm = opts.smoke ? cycle : cycle * warmCycles
  const pings = opts.smoke ? 12 : cycle * 3
  const bulk = opts.smoke ? cycle * 2 : cycle * bulkCycles
  const args = [url, width, warm, pings, bulk, cycle, symbols.length, scale].map(String)
  const child = client === 'rust'
    ? spawn(replayBin, args)
    : spawn(process.execPath, [path('./client.mjs'), client, ...args])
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
      timer = setTimeout(() => fail('timeout'), DEFAULT_TIMEOUT_MS)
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
          resolve({
            round, client, width, events, ms: elapsed, eps: events * 1000 / elapsed,
            p50us: percentile(.50), p99us: percentile(.99), checksum,
          })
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

async function measureCapture(round, client) {
  const expectedEvents = capture.stats.eventCount
  const expectedChecksum = capture.stats.checksum
  const subs = capture.header.subscriptions?.length
    ? capture.header.subscriptions
    : [{ type: 'Quote', symbol: 'SPY' }]
  const captureArgs = ['--capture', url, String(expectedEvents), capture.dataFormat, JSON.stringify(subs)]
  const child = client === 'rust'
    ? spawn(replayBin, captureArgs)
    : spawn(process.execPath, [path('./client.mjs'), '--capture', client, ...captureArgs.slice(1)])
  child.stderr.pipe(process.stderr, { end: false })

  const frames = capture.dataFrames
  const firstT = frames[0]?.t ?? 0
  const lastT = frames[frames.length - 1]?.t ?? 0
  const spanMs = Math.max(0, lastT - firstT)
  const timeoutMs = opts.mode === 'paced'
    ? Math.max(DEFAULT_TIMEOUT_MS, Math.ceil(spanMs / opts.speed) + DEFAULT_TIMEOUT_MS)
    : DEFAULT_TIMEOUT_MS

  let socket, started, timer, paceTimer
  let phase = 'connecting'
  let sentFrames = 0

  function sendFrame(ws, channel, frame) {
    ws.send(JSON.stringify({ ...frame, channel }))
  }

  function startReplay(ws, channel) {
    started = performance.now()
    if (opts.mode === 'burst') {
      for (const rec of frames) {
        sendFrame(ws, channel, rec.frame)
        sentFrames++
      }
      return
    }
    const tick = () => {
      if (ws.readyState !== 1) return
      const elapsed = performance.now() - started
      while (sentFrames < frames.length) {
        const dueMs = (frames[sentFrames].t - firstT) / opts.speed
        if (dueMs > elapsed) {
          paceTimer = setTimeout(tick, Math.max(1, Math.ceil(dueMs - elapsed)))
          return
        }
        sendFrame(ws, channel, frames[sentFrames].frame)
        sentFrames++
      }
    }
    tick()
  }

  function connect(ws) {
    socket = ws
    const reply = msg => ws.send(JSON.stringify(msg))
    ws.on('message', bytes => {
      const msg = JSON.parse(bytes)
      const { channel } = msg
      switch (msg.type) {
        case 'SETUP':
          reply({ type: 'SETUP', channel, version: '0.1-srv', keepaliveTimeout: 60, acceptKeepaliveTimeout: 60 })
          setTimeout(() => reply({ type: 'AUTH_STATE', channel, state: 'AUTHORIZED' }), 20)
          break
        case 'CHANNEL_REQUEST':
          reply({ type: 'CHANNEL_OPENED', channel, service: 'FEED', parameters: msg.parameters })
          break
        case 'FEED_SETUP':
          reply({
            type: 'FEED_CONFIG',
            channel,
            dataFormat: capture.dataFormat,
            aggregationPeriod: 0,
            eventFields: capture.mergedEventFields,
          })
          break
        case 'FEED_SUBSCRIPTION':
          if (phase !== 'connecting') return
          phase = 'replaying'
          startReplay(ws, channel)
          break
      }
    })
  }

  try {
    return await new Promise((resolve, reject) => {
      const fail = error => reject(Error([client, opts.mode, phase, sentFrames, error].join(' ')))
      timer = setTimeout(() => fail('timeout'), timeoutMs)
      child.on('error', fail)
      child.on('exit', code => fail('exit ' + code))
      server.once('connection', connect)
      createInterface({ input: child.stdout }).on('line', line => {
        const elapsed = performance.now() - started
        const [tag, count, sum] = line.split(' ')
        if (tag !== 'ACK') return
        if (Number(count) !== expectedEvents || Number(sum) !== expectedChecksum) {
          return fail('invalid ACK ' + line + ' expected ' + expectedEvents + ' ' + expectedChecksum)
        }
        resolve({
          round,
          client,
          mode: opts.mode,
          ...(opts.mode === 'paced' ? { speed: opts.speed } : {}),
          frames: frames.length,
          events: expectedEvents,
          ms: elapsed,
          eps: expectedEvents * 1000 / elapsed,
          checksum: expectedChecksum,
        })
      })
    })
  } finally {
    clearTimeout(timer)
    clearTimeout(paceTimer)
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
  const clients = opts.clients
  const rounds = opts.rounds ?? (opts.smoke ? 1 : clients.length)
  if (capture) {
    for (let round = 0; round < rounds; round++) {
      for (let j = 0; j < clients.length; j++) {
        const client = clients[(round + j) % clients.length]
        console.log(JSON.stringify(await measureCapture(round, client)))
      }
    }
  } else {
    const scenarios = [
      { width: 1, warmCycles: 50, bulkCycles: 400 },
      { width: 32, warmCycles: 16, bulkCycles: 80 },
      { width: 256, warmCycles: 4, bulkCycles: 16 },
    ].map(s => ({ ...s, frames: generate(s.width) }))
    // Each implementation occupies every position once per width.
    for (let round = 0; round < rounds; round++) {
      for (let i = 0; i < scenarios.length; i++) {
        const scenario = scenarios[(round + i) % scenarios.length]
        for (let j = 0; j < clients.length; j++) {
          const client = clients[(round + j) % clients.length]
          console.log(JSON.stringify(await measureSynthetic(round, client, scenario)))
        }
      }
    }
  }
} finally {
  server.close()
}
