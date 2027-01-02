import { writeSync } from 'node:fs'
import { createRequire } from 'node:module'
import { FNV_OFFSET, fnv1aEvent } from './capture.mjs'
import { cycle, keys, kinds, parity, scale, subscriptions, symbols } from './fixture.mjs'

const argv = process.argv.slice(2)
const captureMode = argv[0] === '--capture'

if (captureMode) {
  const [, client, url, expectedEventsStr, format, subsJson] = argv
  const expectedEvents = Number(expectedEventsStr)
  const subs = JSON.parse(subsJson)
  let received = 0
  let checksum = FNV_OFFSET

  function recordEvent(type, symbol) {
    checksum = fnv1aEvent(checksum, type, symbol)
    received++
    if (received === expectedEvents) {
      writeSync(1, 'ACK ' + received + ' ' + checksum + '\n')
    }
  }

  function single(event) {
    recordEvent(event.eventType, event.eventSymbol ?? '')
  }

  function batch(events) {
    for (const event of events) single(event)
  }

  function packed({ eventType, length, fields, values, columns }) {
    const syms = columns.eventSymbol
    const symCol = syms ? -1 : fields.indexOf('eventSymbol')
    for (let i = 0; i < length; i++) {
      const sym = syms
        ? String(syms[i] ?? '')
        : symCol >= 0 ? String(values[i * fields.length + symCol] ?? '') : ''
      recordEvent(eventType, sym)
    }
  }

  if (client === 'beta') {
    const { DXLinkWebSocket } = createRequire(process.env.BETA_MANIFEST)('@dxfeed/dxlink-websocket-client')
    const connection = await DXLinkWebSocket.newClient({ url })
    const feed = await connection.openFeedChannel('AUTO')
    feed.setup({ acceptDataFormat: format })
    feed.data.subscribe(batch)
    feed.subscription({ add: subs })
  } else if (client === 'api') {
    const { DXLinkWebSocketClient, DXLinkFeed } = parity('@dxfeed/dxlink-api')
    const connection = new DXLinkWebSocketClient()
    connection.connect(url)
    const feed = new DXLinkFeed(connection, 'AUTO')
    feed.configure({ acceptDataFormat: format })
    feed.addEventListener(batch)
    feed.addSubscriptions(subs)
  } else {
    const { openFeed } = createRequire(import.meta.url)('../index.js')
    const consume = { single, batch, packed, shared: packed }[client]
    globalThis.feed = openFeed({ url, subscriptions: subs, mode: client }, consume, error => { throw error })
  }
} else {
  const [client, url, ...args] = argv
  const [width, warm, pings, bulk] = args.map(Number)
  let n = 0
  let sum = 0
  let row = 0

  function check(type, symbol, value) {
    if (type !== kinds[n % kinds.length] || symbol !== symbols[(n % cycle + row) % symbols.length]) {
      throw Error('Wrong type or order at frame ' + n + ' row ' + row)
    }
    sum += Math.round(value * scale)
    if (++row === width) {
      row = 0
      n++
      if ((n >= warm && n <= warm + pings) || n === warm + pings + bulk) {
        writeSync(1, 'ACK ' + n + ' ' + sum + '\n')
      }
    }
  }

  function single(event) {
    check(event.eventType, event.eventSymbol, event[keys[event.eventType]])
  }

  function batch(events) {
    if (events.length !== width) throw Error('Unexpected batch length')
    for (const event of events) single(event)
  }

  function packed({ eventType, length, fields, values, columns }) {
    const index = fields.indexOf(keys[eventType])
    if (length !== width || index < 0 || values.length !== length * fields.length) throw Error('Invalid group')
    for (let i = 0; i < length; i++) {
      check(eventType, columns.eventSymbol[i], values[i * fields.length + index])
    }
  }

  if (client === 'beta') {
    const { DXLinkWebSocket } = createRequire(process.env.BETA_MANIFEST)('@dxfeed/dxlink-websocket-client')
    const connection = await DXLinkWebSocket.newClient({ url })
    const feed = await connection.openFeedChannel('AUTO')
    feed.setup({ acceptDataFormat: 'COMPACT' })
    feed.data.subscribe(batch)
    feed.subscription({ add: subscriptions })
  } else if (client === 'api') {
    const { DXLinkWebSocketClient, DXLinkFeed } = parity('@dxfeed/dxlink-api')
    const connection = new DXLinkWebSocketClient()
    connection.connect(url)
    const feed = new DXLinkFeed(connection, 'AUTO')
    feed.configure({ acceptDataFormat: 'COMPACT' })
    feed.addEventListener(batch)
    feed.addSubscriptions(subscriptions)
  } else {
    const { openFeed } = createRequire(import.meta.url)('../index.js')
    const consume = { single, batch, packed, shared: packed }[client]
    globalThis.feed = openFeed({ url, subscriptions, mode: client }, consume, error => { throw error })
  }
}
