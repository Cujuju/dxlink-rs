import { fileURLToPath } from 'node:url'
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { Worker } from 'node:worker_threads'
import { openSession, openFeed } from './index.js'
import { handshake, parity, subscriptions } from './bench/fixture.mjs'
import './bench/capture.test.mjs'

const { WebSocketServer } = parity('ws')
const schema = {
  Quote: ['eventSymbol', 'bidPrice', 'askPrice', '__proto__'],
  Trade: ['eventType', 'eventSymbol', 'price'],
}
const data = [
  'Quote', ['A', 10, null, true, 'B', 20, 'NaN', false],
  'Trade', ['Trade', 'C', 30],
  'Quote', ['D', 40, 41, null],
]

async function serve(t, onSubscribe, fields = schema) {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  t.after(() => {
    for (const socket of server.clients) socket.terminate()
    server.close()
  })
  await once(server, 'listening')
  server.once('connection', socket => {
    handshake(socket, ({ channel }) => onSubscribe(payload =>
      socket.send(JSON.stringify({ type: 'FEED_DATA', channel, ...payload }))), fields)
  })
  return { url: 'ws://127.0.0.1:' + server.address().port, subscriptions }
}

async function collect(t, options, mode, count) {
  const results = []
  await new Promise((resolve, reject) => {
    const feed = openFeed({ ...options, mode }, value => {
      results.push(value)
      if (results.length === count) {
        feed.close()
        feed.close()
        resolve()
      }
    }, reject)
    t.after(() => feed.close())
  })
  return results
}

const modes = ['single', 'batch', 'packed', 'shared']
for (const mode of modes) {
  test(mode + ' preserves mixed groups and values after close', async t => {
    const options = await serve(t, send => send({ data }))
    const count = { single: 4, batch: 1, packed: 3, shared: 3 }[mode]
    const results = await collect(t, options, mode, count)
    await setImmediate()
    global.gc?.()
    if (mode === 'single' || mode === 'batch') {
      const rows = results.flat()
      assert.deepEqual(rows.map(row => row.eventType), ['Quote', 'Quote', 'Trade', 'Quote'])
      assert.deepEqual(rows.map(row => row.eventSymbol), ['A', 'B', 'C', 'D'])
      assert.equal(rows[0].askPrice, null)
      assert.equal(rows[1].askPrice, 'NaN')
      assert.equal(rows[0].__proto__, true)
      assert.equal(Object.getPrototypeOf(rows[0]), Object.prototype)
      assert.equal(rows[2].price, 30)
    } else {
      const [quotes, trade, last] = results
      assert.deepEqual(results.map(group => group.eventType), ['Quote', 'Trade', 'Quote'])
      assert.deepEqual(quotes.columns.eventSymbol, ['A', 'B'])
      assert.deepEqual(quotes.columns.askPrice, [null, 'NaN'])
      assert.deepEqual(quotes.columns.__proto__, [true, false])
      assert.deepEqual(quotes.fields, ['bidPrice'])
      assert.deepEqual(quotes.values, Float64Array.of(10, 20))
      assert.deepEqual(last.values, Float64Array.of(40, 41))
      quotes.values[0] = 0
      assert.deepEqual(trade.values, Float64Array.of(30))
    }
  })
}

const names = ['eventType', 'eventSymbol', 'price', 'size', 'venue', 'note\0id', 'extra', '__proto__']
const trades = [
  ['Trade', '', 1, 20, 'Q', 'a', 8, 1],
  ['Trade', '', 2, 21, 'Q', 'b', 9, 2],
  [null, 'Æ', 3, 22, 'Q', 'c\0d', 'NaN', 3],
  ['Trade', '', 4, 23, 'Q', '', { nested: [true, null] }, 4],
]

for (const mode of modes) {
  test(mode + ' retains fields across group and one-row paths', async t => {
    const options = await serve(t, send => {
      send({ data: ['Trade', trades.flat()] })
      send({ data: ['Trade', trades[2]] })
    }, { Trade: names })
    const count = mode === 'single' ? trades.length + 1 : 2
    const results = await collect(t, options, mode, count)
    if (mode === 'batch' || mode === 'single') {
      const expected = [...trades, trades[2]].map(row =>
        Object.fromEntries(names.map((key, i) => [key, key === 'eventType' ? 'Trade' : row[i]])))
      assert.deepEqual(results.flat(), expected)
      if (mode === 'batch') assert.deepEqual(results.map(batch => batch.length), [trades.length, 1])
    } else {
      for (const [i, rows] of [trades, [trades[2]]].entries()) {
        const { fields, values, columns } = results[i]
        assert.deepEqual(fields, ['price', 'size', '__proto__'])
        assert.deepEqual(values, Float64Array.from(rows.flatMap(row => [row[2], row[3], row[7]])))
        for (const key of names.filter(key => !fields.includes(key))) {
          assert.deepEqual(columns[key], rows.map(row => row[names.indexOf(key)]))
        }
      }
    }
  })
}

test('shared groups without numeric fields have an empty view', async t => {
  const options = await serve(t, send => send({ data: ['Trade', ['Trade', 'A', 'NaN']] }))
  const group = await new Promise((resolve, reject) => {
    const feed = openFeed({ ...options, mode: 'shared' }, resolve, reject)
    t.after(() => feed.close())
  })
  assert.deepEqual(group.fields, [])
  assert.deepEqual(group.values, new Float64Array())
  assert.deepEqual(group.columns.price, ['NaN'])
})

// A large group exercises cancellation between synchronous callbacks.
const burst = ['Trade', Array.from({ length: 4096 }, () => ['Trade', 'A', 1]).flat()]

test('close cancels a burst from inside a callback', async t => {
  const options = await serve(t, send => send({ data: burst }))
  let calls = 0
  await new Promise((resolve, reject) => {
    const feed = openFeed({ ...options, mode: 'single' }, () => {
      calls++
      feed.close()
      resolve()
    }, reject)
    t.after(() => feed.close())
  })
  await setImmediate()
  assert.equal(calls, 1)
})

test('channel errors reach the error callback', async t => {
  const options = await serve(t, send => send({ type: 'ERROR', error: 'BAD_ACTION', message: 'slow down' }))
  const error = await new Promise((resolve, reject) => {
    const feed = openFeed(options, reject, resolve)
    t.after(() => feed.close())
  })
  assert.ok(error instanceof Error)
  assert.match(error.message, /BAD_ACTION.*slow down/)
})

test('a worker can terminate with a blocked callback and pending deliveries', async t => {
  const options = await serve(t, send => {
    // Exceed the native queue while the worker is blocked in its first callback.
    for (let i = 0; i < 512; i++) send({ data })
  })
  const worker = new Worker(`
    const { workerData, parentPort } = require('node:worker_threads')
    const signal = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT))
    global.feed = require(workerData.entry).openFeed({ ...workerData.options, mode: 'single' }, () => {
      parentPort.postMessage('received')
      Atomics.wait(signal, 0, 0)
    }, error => { throw error })
  `, { eval: true, workerData: { options, entry: fileURLToPath(new URL('./index.js', import.meta.url)) } })
  t.after(() => worker.terminate())
  await once(worker, 'message')
  await worker.terminate()
})

test('invalid options fail synchronously', () => {
  const fail = () => assert.fail()
  assert.throws(() => openFeed({ url: 'ws://localhost', subscriptions, mode: 'unknown' }, fail, fail))
  assert.throws(() => openFeed({ url: 'ws://localhost', subscriptions: [] }, fail, fail))
})

test('session routes channels and incremental subscriptions without rounding prices', async t => {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  t.after(() => {
    for (const socket of server.clients) socket.terminate()
    server.close()
  })
  await once(server, 'listening')
  const url = 'ws://127.0.0.1:' + server.address().port
  const price = 127.91999999999999
  const changes = []
  const configs = new Set()
  const seen = new Map()
  server.once('connection', socket => {
    handshake(socket, ({ channel, add, remove }) => {
      for (const { symbol } of remove ?? []) changes.push('-' + symbol)
      for (const { symbol } of add ?? []) {
        changes.push('+' + symbol)
        socket.send(JSON.stringify({ type: 'FEED_DATA', channel, data: ['Quote', [symbol, price]] }))
      }
    }, { Quote: ['eventSymbol', 'bidPrice'] })
  })
  const quote = symbol => ({ type: 'Quote', symbol })
  await new Promise((resolve, reject) => {
    const session = openSession({ url, token: '', keepalive: 30 }, (id, rows) => {
      if (id === 'authorized') {
        session.command({ id: 0, contract: 'AUTO' })
        session.command({ id: 7, contract: 'HISTORY' })
        session.command({ id: 0, add: [quote('A')] })
        session.command({ id: 7, add: [quote('B')] })
      } else if (typeof id === 'string') {
        if (id.startsWith('{')) configs.add(JSON.parse(id).channel)
      } else {
        for (const row of rows) seen.set(row.eventSymbol, [id, row.bidPrice])
        if (seen.size === 2) {
          session.command({ id: 7, close: true })
          session.command({ id: 0, remove: [quote('A')], add: [quote('C')] })
        }
        if (seen.has('C')) resolve()
      }
    }, reject)
    t.after(() => session.close())
  })
  assert.deepEqual(configs, new Set([0, 7]))
  assert.deepEqual(Object.fromEntries(seen), { A: [0, price], B: [7, price], C: [0, price] })
  assert.ok(changes.includes('-A'))
})

test('session rejects invalid intervals and commands after shutdown', () => {
  const options = { url: 'ws://127.0.0.1', token: '', keepalive: 0 }
  assert.throws(() => openSession(options, assert.fail, assert.fail), /keepalive/)
  const session = openSession({ ...options, keepalive: 30 }, assert.fail, assert.fail)
  session.close()
  session.close()
  assert.throws(() => session.command({ id: 0, contract: 'AUTO' }), /closed/)
})
