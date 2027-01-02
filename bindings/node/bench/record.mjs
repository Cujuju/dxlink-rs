import { createWriteStream, mkdirSync, writeFileSync } from 'node:fs'
import { basename, dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { createGzip } from 'node:zlib'
import {
  ALLOWED_FRAME_TYPES,
  CAPTURE_SCHEMA,
  createStats,
  finalizeManifest,
  recordFrameStats,
  rejectTokenArgs,
  sha256File,
  validateEndpointUrl,
} from './capture.mjs'
import { parity } from './fixture.mjs'

const { WebSocket } = parity('ws')

export const DEFAULT_URL = 'wss://demo.dxfeed.com/market-data/dxlink-ws'
export const DEFAULT_SYMBOLS = ['SPY', 'QQQ', 'AAPL', 'MSFT', 'NVDA', 'TSLA', 'AMZN', 'META']
export const DEFAULT_TYPES = ['Quote', 'Trade', 'Greeks', 'Summary']
const DEFAULT_DURATION_SEC = 30
const DEFAULT_KEEPALIVE_SEC = 30
const FEED_CHANNEL = 1

function parseArgs(argv) {
  rejectTokenArgs(argv)
  const opts = {
    url: DEFAULT_URL,
    out: undefined,
    durationSec: DEFAULT_DURATION_SEC,
    symbols: DEFAULT_SYMBOLS,
    types: DEFAULT_TYPES,
    subscriptions: undefined,
    format: 'COMPACT',
    label: undefined,
    maxFrames: undefined,
    keepaliveSec: DEFAULT_KEEPALIVE_SEC,
  }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    const next = () => {
      if (i + 1 >= argv.length) throw Error('Missing value for ' + arg)
      return argv[++i]
    }
    switch (arg) {
      case '--url': opts.url = next(); break
      case '--out': opts.out = next(); break
      case '--duration': opts.durationSec = Number(next()); break
      case '--symbols': opts.symbols = next().split(',').map(s => s.trim()).filter(Boolean); break
      case '--types': opts.types = next().split(',').map(s => s.trim()).filter(Boolean); break
      case '--subscriptions': opts.subscriptions = JSON.parse(next()); break
      case '--format': opts.format = next().toUpperCase(); break
      case '--label': opts.label = next(); break
      case '--max-frames': opts.maxFrames = Number(next()); break
      case '--keepalive': opts.keepaliveSec = Number(next()); break
      default: throw Error('Unknown argument: ' + arg)
    }
  }
  if (!opts.out) throw Error('--out <path-prefix> is required')
  if (!Number.isFinite(opts.durationSec) || opts.durationSec <= 0) {
    throw Error('--duration must be a positive number of seconds')
  }
  if (opts.format !== 'COMPACT' && opts.format !== 'FULL') {
    throw Error('--format must be COMPACT or FULL')
  }
  if (opts.maxFrames !== undefined && (!Number.isInteger(opts.maxFrames) || opts.maxFrames <= 0)) {
    throw Error('--max-frames must be a positive integer')
  }
  if (!opts.subscriptions) {
    opts.subscriptions = []
    for (const type of opts.types) {
      for (const symbol of opts.symbols) {
        opts.subscriptions.push({ type, symbol })
      }
    }
  }
  if (!Array.isArray(opts.subscriptions) || opts.subscriptions.length === 0) {
    throw Error('At least one subscription is required')
  }
  return opts
}

function resolveOutputPaths(outArg) {
  const base = outArg.endsWith('.ndjson.gz') ? outArg.slice(0, -'.ndjson.gz'.length) : outArg
  const capturePath = resolve(base + '.ndjson.gz')
  const manifestPath = resolve(base + '.manifest.json')
  return { capturePath, manifestPath }
}

export async function recordCapture(options) {
  const { url, endpointLabel } = validateEndpointUrl(options.url, options.label)
  const token = process.env.DXLINK_API_TOKEN || ''
  const { capturePath, manifestPath } = resolveOutputPaths(options.out)
  mkdirSync(dirname(capturePath), { recursive: true })

  const recordedAt = new Date().toISOString()
  const stats = createStats()
  const gzip = createGzip()
  const outStream = createWriteStream(capturePath)
  const streamDone = new Promise((res, rej) => {
    outStream.on('finish', res)
    outStream.on('error', rej)
    gzip.on('error', rej)
  })
  gzip.pipe(outStream)

  const header = {
    schema: CAPTURE_SCHEMA,
    recordedAt,
    endpointLabel,
    subscriptions: options.subscriptions,
  }
  gzip.write(JSON.stringify(header) + '\n')

  let startMs = null
  let stopTimer = null
  let keepaliveTimer = null
  let finished = false
  let channelRequested = false
  let subscribed = false
  let authSent = false

  const ws = new WebSocket(url, { perMessageDeflate: false })
  const send = msg => {
    if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg))
  }

  await new Promise((resolveRun, rejectRun) => {
    const finish = err => {
      if (finished) return
      finished = true
      clearTimeout(stopTimer)
      clearInterval(keepaliveTimer)
      process.off('SIGINT', onSignal)
      process.off('SIGTERM', onSignal)
      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
        ws.close()
      }
      if (err) rejectRun(err)
      else resolveRun()
    }
    const onSignal = () => finish()
    process.once('SIGINT', onSignal)
    process.once('SIGTERM', onSignal)

    ws.on('open', () => {
      send({
        type: 'SETUP',
        channel: 0,
        version: '0.1-DXF-JS/0.3.0',
        keepaliveTimeout: options.keepaliveSec * 2,
        acceptKeepaliveTimeout: options.keepaliveSec * 2,
      })
      keepaliveTimer = setInterval(
        () => send({ type: 'KEEPALIVE', channel: 0 }),
        options.keepaliveSec * 1000,
      )
      stopTimer = setTimeout(() => finish(), Math.round(options.durationSec * 1000))
    })

    ws.on('message', raw => {
      if (finished) return
      const msg = JSON.parse(raw.toString('utf8'))
      switch (msg.type) {
        case 'KEEPALIVE':
          send({ type: 'KEEPALIVE', channel: 0 })
          return
        case 'AUTH_STATE':
          if (msg.state === 'UNAUTHORIZED') {
            if (!token) {
              finish(Error('Endpoint requires authentication; set DXLINK_API_TOKEN env var'))
              return
            }
            if (!authSent) {
              authSent = true
              send({ type: 'AUTH', channel: 0, token })
            }
          } else if (msg.state === 'AUTHORIZED' && !channelRequested) {
            channelRequested = true
            send({
              type: 'CHANNEL_REQUEST',
              channel: FEED_CHANNEL,
              service: 'FEED',
              parameters: { contract: 'AUTO' },
            })
          }
          return
        case 'CHANNEL_OPENED':
          if (msg.channel === FEED_CHANNEL && !subscribed) {
            subscribed = true
            startMs = performance.now()
            send({
              type: 'FEED_SETUP',
              channel: FEED_CHANNEL,
              acceptAggregationPeriod: 0,
              acceptDataFormat: options.format,
            })
            send({
              type: 'FEED_SUBSCRIPTION',
              channel: FEED_CHANNEL,
              add: options.subscriptions,
            })
          }
          return
        default:
          break
      }
      // Strict allowlist: NEVER record AUTH, AUTH_STATE, SETUP, tokens, or other control frames.
      if (!ALLOWED_FRAME_TYPES.has(msg.type)) return
      if (startMs === null) startMs = performance.now()
      const t = Math.max(0, Math.round((performance.now() - startMs) * 1000) / 1000)
      recordFrameStats(stats, msg)
      gzip.write(JSON.stringify({ t, type: msg.type, channel: msg.channel, frame: msg }) + '\n')
      if (options.maxFrames !== undefined && stats.frameCount >= options.maxFrames) {
        finish()
      }
    })

    ws.on('error', err => finish(err))
    ws.on('close', () => finish())
  })

  gzip.end()
  await streamDone

  const durationMs = startMs === null ? 0 : Math.max(0, Math.round(performance.now() - startMs))
  const sha256 = sha256File(capturePath)
  const manifest = finalizeManifest(stats, {
    captureFile: basename(capturePath),
    sha256,
    recordedAt,
    durationMs,
    endpointLabel,
  })
  writeFileSync(manifestPath, JSON.stringify(manifest, null, 2) + '\n')
  return { capturePath, manifestPath, manifest }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const opts = parseArgs(process.argv.slice(2))
  const { capturePath, manifestPath, manifest } = await recordCapture(opts)
  console.log(JSON.stringify({ capturePath, manifestPath, ...manifest }, null, 2))
}
