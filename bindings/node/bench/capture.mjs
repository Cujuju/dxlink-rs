import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { gunzipSync } from 'node:zlib'

export const CAPTURE_SCHEMA = 'dxlink-capture-v1'
export const BENCH_RUN_SCHEMA = 'dxlink-bench-run-v1'
export const ALLOWED_FRAME_TYPES = new Set(['FEED_CONFIG', 'FEED_DATA'])
export const FNV_OFFSET = 0x811c9dc5
const FNV_PRIME = 0x01000193
const TEXT_ENCODER = new TextEncoder()

const FORBIDDEN_TOKEN_FLAG = /^(--?(token|api-token|auth|auth-token|secret|password)|-t)(=|$)/i

export function rejectTokenArgs(argv) {
  for (const arg of argv) {
    if (FORBIDDEN_TOKEN_FLAG.test(arg)) {
      throw Error('Tokens must be passed via DXLINK_API_TOKEN env var, never CLI args')
    }
  }
}

export function validateEndpointUrl(rawUrl, customLabel) {
  if (typeof rawUrl !== 'string' || rawUrl.length === 0) {
    throw Error('Endpoint URL is required')
  }
  if (rawUrl.includes('?') || rawUrl.includes('#')) {
    throw Error('Endpoint URL must not contain query strings or fragments')
  }
  let parsed
  try {
    parsed = new URL(rawUrl)
  } catch {
    throw Error('Invalid endpoint URL')
  }
  if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
    throw Error('Endpoint URL must use ws:// or wss://')
  }
  if (parsed.username || parsed.password) {
    throw Error('Endpoint URL must not contain userinfo credentials')
  }
  if (parsed.search || parsed.hash) {
    throw Error('Endpoint URL must not contain query strings or fragments')
  }
  let endpointLabel
  if (customLabel !== undefined) {
    if (typeof customLabel !== 'string' || !customLabel.trim() || /[?#@\s]/.test(customLabel)) {
      throw Error('Invalid endpointLabel')
    }
    endpointLabel = customLabel.trim()
  } else {
    endpointLabel = parsed.host + parsed.pathname
  }
  return { url: parsed.toString(), endpointLabel }
}

function fnv1aBytes(hash, str) {
  let h = hash >>> 0
  const bytes = TEXT_ENCODER.encode(str)
  for (let i = 0; i < bytes.length; i++) {
    h = Math.imul(h ^ bytes[i], FNV_PRIME) >>> 0
  }
  return h
}

// Order- and count-sensitive 32-bit FNV-1a digest matching bench/replay.rs.
export function fnv1aEvent(hash, eventType, eventSymbol) {
  let h = fnv1aBytes(hash, eventType ?? '')
  h = Math.imul(h ^ 0x1f, FNV_PRIME) >>> 0
  h = fnv1aBytes(h, eventSymbol ?? '')
  return Math.imul(h ^ 0x1e, FNV_PRIME) >>> 0
}

export function bucketWidth(count) {
  if (count <= 1) return '1'
  if (count <= 31) return '2-31'
  if (count <= 255) return '32-255'
  return '256+'
}

export function createStats() {
  return {
    frameCount: 0,
    eventCount: 0,
    eventTypeCounts: {},
    widthHistogram: { '1': 0, '2-31': 0, '32-255': 0, '256+': 0 },
    channels: new Map(),
    checksum: FNV_OFFSET,
  }
}

export function recordFrameStats(stats, frame) {
  if (!frame || !ALLOWED_FRAME_TYPES.has(frame.type)) {
    throw Error('Disallowed frame type in capture: ' + String(frame?.type))
  }
  if (frame.type === 'FEED_CONFIG') {
    const channel = frame.channel
    const prev = stats.channels.get(channel)
    stats.channels.set(channel, {
      channel,
      dataFormat: frame.dataFormat ?? prev?.dataFormat ?? 'COMPACT',
      eventFields: { ...(prev?.eventFields ?? {}), ...(frame.eventFields ?? {}) },
    })
    return 0
  }
  // FEED_DATA
  stats.frameCount++
  const data = frame.data
  if (!Array.isArray(data) || data.length === 0) return 0
  const cfg = stats.channels.get(frame.channel)
  const format = cfg?.dataFormat ?? (typeof data[0] === 'string' ? 'COMPACT' : 'FULL')
  let frameEvents = 0
  if (format === 'FULL') {
    for (const ev of data) {
      if (!ev || typeof ev !== 'object') continue
      const type = String(ev.eventType ?? '')
      const symbol = String(ev.eventSymbol ?? '')
      stats.eventTypeCounts[type] = (stats.eventTypeCounts[type] ?? 0) + 1
      stats.checksum = fnv1aEvent(stats.checksum, type, symbol)
      frameEvents++
    }
  } else {
    for (let i = 0; i + 1 < data.length; i += 2) {
      const type = data[i]
      const values = data[i + 1]
      if (typeof type !== 'string' || !Array.isArray(values)) continue
      const fields = cfg?.eventFields?.[type]
      if (!Array.isArray(fields) || fields.length === 0) continue
      const rows = Math.floor(values.length / fields.length)
      const symIdx = fields.indexOf('eventSymbol')
      for (let r = 0; r < rows; r++) {
        const sym = symIdx >= 0 ? String(values[r * fields.length + symIdx] ?? '') : ''
        stats.checksum = fnv1aEvent(stats.checksum, type, sym)
      }
      stats.eventTypeCounts[type] = (stats.eventTypeCounts[type] ?? 0) + rows
      frameEvents += rows
    }
  }
  stats.eventCount += frameEvents
  if (frameEvents > 0) {
    stats.widthHistogram[bucketWidth(frameEvents)]++
  }
  return frameEvents
}

export function finalizeManifest(stats, meta) {
  return {
    schema: CAPTURE_SCHEMA,
    captureFile: meta.captureFile,
    sha256: meta.sha256,
    recordedAt: meta.recordedAt,
    durationMs: meta.durationMs,
    endpointLabel: meta.endpointLabel,
    frameCount: stats.frameCount,
    eventCount: stats.eventCount,
    eventTypeCounts: stats.eventTypeCounts,
    widthHistogram: stats.widthHistogram,
    channels: [...stats.channels.values()].sort((a, b) => a.channel - b.channel),
  }
}

export function sha256File(filePath) {
  return createHash('sha256').update(readFileSync(filePath)).digest('hex')
}

export function loadCapture(capturePath) {
  const gzBytes = readFileSync(capturePath)
  const sha256 = createHash('sha256').update(gzBytes).digest('hex')
  const text = gunzipSync(gzBytes).toString('utf8')
  const lines = text.split('\n').filter(line => line.length > 0)
  if (lines.length === 0) throw Error('Empty capture file: ' + capturePath)
  const header = JSON.parse(lines[0])
  if (header.schema !== CAPTURE_SCHEMA) {
    throw Error('Unsupported capture schema: ' + String(header.schema))
  }
  const stats = createStats()
  const records = []
  const dataFrames = []
  for (let i = 1; i < lines.length; i++) {
    const rec = JSON.parse(lines[i])
    if (!ALLOWED_FRAME_TYPES.has(rec.type) || !ALLOWED_FRAME_TYPES.has(rec.frame?.type)) {
      throw Error('Disallowed record type at line ' + (i + 1) + ': ' + String(rec.type))
    }
    recordFrameStats(stats, rec.frame)
    records.push(rec)
    if (rec.type === 'FEED_DATA') dataFrames.push(rec)
  }
  const mergedEventFields = {}
  let dataFormat = 'COMPACT'
  for (const ch of stats.channels.values()) {
    dataFormat = ch.dataFormat
    Object.assign(mergedEventFields, ch.eventFields)
  }
  return {
    header,
    records,
    dataFrames,
    sha256,
    stats,
    mergedEventFields,
    dataFormat,
  }
}
