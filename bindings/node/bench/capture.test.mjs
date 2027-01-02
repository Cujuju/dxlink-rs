import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { once } from 'node:events'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { gunzipSync, gzipSync } from 'node:zlib'
import {
  ALLOWED_FRAME_TYPES,
  BENCH_RUN_SCHEMA,
  CAPTURE_SCHEMA,
  loadCapture,
  rejectTokenArgs,
  sha256File,
  validateEndpointUrl,
} from './capture.mjs'
import { parity } from './fixture.mjs'

const execFileAsync = promisify(execFile)
const { WebSocketServer } = parity('ws')
const benchPath = rel => fileURLToPath(new URL(rel, import.meta.url))

test('capture rejects token CLI args and unsafe URLs', () => {
  assert.throws(() => rejectTokenArgs(['--token', 'abc']), /DXLINK_API_TOKEN/)
  assert.throws(() => rejectTokenArgs(['--api-token=abc']), /DXLINK_API_TOKEN/)
  assert.throws(() => rejectTokenArgs(['-t', 'abc']), /DXLINK_API_TOKEN/)
  assert.throws(() => validateEndpointUrl('wss://user:pass@demo.dxfeed.com/ws'), /userinfo/)
  assert.throws(() => validateEndpointUrl('wss://demo.dxfeed.com/ws?token=secret'), /query/)
  assert.throws(() => validateEndpointUrl('wss://demo.dxfeed.com/ws#frag'), /fragment/)
  assert.throws(() => validateEndpointUrl('https://demo.dxfeed.com/ws'), /ws:\/\/ or wss:\/\//)
  const ok = validateEndpointUrl('wss://demo.dxfeed.com/market-data/dxlink-ws')
  assert.equal(ok.endpointLabel, 'demo.dxfeed.com/market-data/dxlink-ws')
})

test('loadCapture rejects disallowed frame types such as AUTH', t => {
  const dir = mkdtempSync(join(tmpdir(), 'dxlink-cap-bad-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const badPath = join(dir, 'bad.ndjson.gz')
  const lines = [
    JSON.stringify({ schema: CAPTURE_SCHEMA, recordedAt: new Date().toISOString(), endpointLabel: 'local', subscriptions: [] }),
    JSON.stringify({ t: 0, type: 'AUTH', channel: 0, frame: { type: 'AUTH', channel: 0, token: 'leaked' } }),
  ].join('\n') + '\n'
  writeFileSync(badPath, gzipSync(lines))
  assert.throws(() => loadCapture(badPath), /Disallowed record type/)
})

test('record and replay round-trip strips AUTH and matches checksums across clients', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'dxlink-cap-rt-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))

  const secret = 'super-secret-monday-token'
  const eventFields = {
    Quote: ['eventType', 'eventSymbol', 'bidPrice', 'askPrice'],
    Trade: ['eventType', 'eventSymbol', 'price', 'size'],
    Greeks: ['eventType', 'eventSymbol', 'delta'],
  }
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0, perMessageDeflate: false })
  t.after(() => {
    for (const s of server.clients) s.terminate()
    server.close()
  })
  await once(server, 'listening')
  const url = 'ws://127.0.0.1:' + server.address().port
  let sawAuthToken = null

  server.on('connection', ws => {
    const send = msg => ws.send(JSON.stringify(msg))
    ws.on('message', raw => {
      const msg = JSON.parse(raw.toString('utf8'))
      switch (msg.type) {
        case 'SETUP':
          send({ type: 'SETUP', channel: 0, version: '0.1-srv', keepaliveTimeout: 60, acceptKeepaliveTimeout: 60 })
          send({ type: 'AUTH_STATE', channel: 0, state: 'UNAUTHORIZED' })
          break
        case 'AUTH':
          sawAuthToken = msg.token
          send({ type: 'AUTH_STATE', channel: 0, state: 'AUTHORIZED' })
          break
        case 'CHANNEL_REQUEST':
          send({ type: 'CHANNEL_OPENED', channel: msg.channel, service: 'FEED', parameters: msg.parameters })
          break
        case 'FEED_SETUP':
          send({ type: 'FEED_CONFIG', channel: msg.channel, dataFormat: 'COMPACT', aggregationPeriod: 0, eventFields })
          break
        case 'FEED_SUBSCRIPTION': {
          // Send a decoy AUTH frame and KEEPALIVE to verify strict allowlist filtering.
          send({ type: 'AUTH', channel: 0, token: secret })
          send({ type: 'KEEPALIVE', channel: 0 })
          // Frame 1: width 1 (bucket "1")
          send({ type: 'FEED_DATA', channel: msg.channel, data: ['Quote', ['Quote', 'SPY', 500.1, 500.2]] })
          // Frame 2: width 3 (bucket "2-31")
          setTimeout(() => {
            send({
              type: 'FEED_DATA',
              channel: msg.channel,
              data: [
                'Trade', [
                  'Trade', 'AAPL', 210.5, 100,
                  'Trade', 'MSFT', 420.1, 200,
                  'Trade', 'NVDA', 130.25, 300,
                ],
              ],
            })
          }, 15)
          // Frame 3: width 32 (bucket "32-255")
          setTimeout(() => {
            const greeks = []
            for (let i = 0; i < 32; i++) greeks.push('Greeks', 'OPT' + i, 0.5)
            send({ type: 'FEED_DATA', channel: msg.channel, data: ['Greeks', greeks] })
          }, 30)
          break
        }
      }
    })
  })

  const outPrefix = join(dir, 'monday')
  await execFileAsync(process.execPath, [
    benchPath('./record.mjs'),
    '--url', url,
    '--out', outPrefix,
    '--duration', '5',
    '--symbols', 'SPY,AAPL,MSFT,NVDA',
    '--types', 'Quote,Trade,Greeks',
    '--max-frames', '3',
  ], { env: { ...process.env, DXLINK_API_TOKEN: secret } })

  assert.equal(sawAuthToken, secret)

  const capturePath = outPrefix + '.ndjson.gz'
  const manifestPath = outPrefix + '.manifest.json'
  const rawNdjson = gunzipSync(readFileSync(capturePath)).toString('utf8')
  assert.ok(!rawNdjson.includes(secret), 'secret must never appear in capture')
  assert.ok(!rawNdjson.includes('"AUTH"'), 'AUTH frame must never appear in capture')
  assert.ok(!rawNdjson.includes('"AUTH_STATE"'), 'AUTH_STATE frame must never appear in capture')

  const lines = rawNdjson.trim().split('\n').map(l => JSON.parse(l))
  assert.equal(lines[0].schema, CAPTURE_SCHEMA)
  assert.equal(lines[0].endpointLabel, '127.0.0.1:' + server.address().port + '/')
  for (const rec of lines.slice(1)) {
    assert.ok(ALLOWED_FRAME_TYPES.has(rec.type))
    assert.ok(ALLOWED_FRAME_TYPES.has(rec.frame.type))
    assert.equal(typeof rec.t, 'number')
  }

  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'))
  assert.equal(manifest.schema, CAPTURE_SCHEMA)
  assert.equal(manifest.captureFile, 'monday.ndjson.gz')
  assert.equal(manifest.sha256, sha256File(capturePath))
  assert.equal(manifest.frameCount, 3)
  assert.equal(manifest.eventCount, 36)
  assert.deepEqual(manifest.eventTypeCounts, { Quote: 1, Trade: 3, Greeks: 32 })
  assert.deepEqual(manifest.widthHistogram, { '1': 1, '2-31': 1, '32-255': 1, '256+': 0 })
  assert.equal(manifest.channels.length, 1)
  assert.equal(manifest.channels[0].dataFormat, 'COMPACT')

  // Replay burst across all built-in clients (rust, single, api, packed, batch, shared).
  const { stdout: burstOut } = await execFileAsync(process.execPath, [
    benchPath('./run.mjs'),
    '--capture', capturePath,
    '--mode', 'burst',
    '--smoke',
    '--clients', 'rust,single,api,packed,batch,shared',
  ])
  const burstLines = burstOut.trim().split('\n').map(l => JSON.parse(l))
  const meta = burstLines[0]
  assert.equal(meta.schema, BENCH_RUN_SCHEMA)
  assert.equal(meta.captureSha256, manifest.sha256)
  assert.equal(meta.mode, 'burst')
  assert.ok(Array.isArray(meta.loadAvg))

  const burstRows = burstLines.slice(1)
  assert.equal(burstRows.length, 6)
  assert.equal(new Set(burstRows.map(r => r.events)).size, 1)
  assert.equal(burstRows[0].events, 36)
  assert.equal(new Set(burstRows.map(r => r.checksum)).size, 1)

  // Verify summary.mjs summarizes capture output cleanly.
  const jsonlPath = join(dir, 'burst.jsonl')
  writeFileSync(jsonlPath, burstOut)
  const { stdout: summaryOut } = await execFileAsync(process.execPath, [benchPath('./summary.mjs'), jsonlPath])
  const summary = JSON.parse(summaryOut)
  assert.equal(summary.runs, 6)
  assert.equal(summary.events, 36 * 6)

  // Replay paced mode at 10x speed.
  const { stdout: pacedOut } = await execFileAsync(process.execPath, [
    benchPath('./run.mjs'),
    '--capture', capturePath,
    '--mode', 'paced',
    '--speed', '10',
    '--smoke',
    '--clients', 'rust,batch',
  ])
  const pacedLines = pacedOut.trim().split('\n').map(l => JSON.parse(l))
  assert.equal(pacedLines[0].mode, 'paced')
  assert.equal(pacedLines[0].speed, 10)
  for (const row of pacedLines.slice(1)) {
    assert.equal(row.events, 36)
    assert.equal(row.checksum, burstRows[0].checksum)
  }
})
