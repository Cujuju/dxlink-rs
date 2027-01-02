'use strict'

const { open, openSession: startSession } = require('./target/dxlink.node')

// Native group header is [eventType, length, names, values]. Each following
// slot holds a constant string, joined strings, an array or a hole for numbers.
const columnStart = 4
const separator = '\0'

function readColumn(group, i) {
  const slot = columnStart + i
  if (!Object.hasOwn(group, slot)) return undefined
  const column = group[slot]
  return typeof column === 'string' && column.includes(separator) ? column.split(separator) : column
}

function namesOf(group) {
  return typeof group[2] === 'string' ? group[2].split(separator) : group[2]
}

function assign(target, key, value) {
  if (key in Object.prototype) {
    Object.defineProperty(target, key, { value, writable: true, configurable: true, enumerable: true })
  } else {
    target[key] = value
  }
}

function packed(group) {
  const [eventType, length, , values] = group
  const names = namesOf(group)
  const fields = []
  const columns = {}
  for (let i = 0; i < names.length; i++) {
    const column = readColumn(group, i)
    if (column === undefined) fields.push(names[i])
    else if (typeof column === 'string') assign(columns, names[i], new Array(length).fill(column))
    else if (Array.isArray(column)) assign(columns, names[i], column)
    else {
      const f = column.f
      const arr = new Array(length)
      for (let j = 0; j < length; j++) arr[j] = f[j]
      const { i: idx, o: ov } = column
      for (let k = 0; k < idx.length; k++) arr[idx[k]] = ov[k]
      assign(columns, names[i], arr)
    }
  }
  return { eventType, length, fields, values, columns }
}

function append(rows, group) {
  const [kind, length, , values] = group
  const names = namesOf(group)
  const start = rows.length
  const stride = length ? values.length / length : 0
  const hasType = names.includes('eventType')
  rows.length = start + length
  for (let j = 0; j < length; j++) rows[start + j] = hasType ? {} : { eventType: kind }
  let offset = 0
  for (let i = 0; i < names.length; i++) {
    const key = names[i]
    const column = readColumn(group, i)
    const isSparse = column !== undefined && typeof column === 'object' && !Array.isArray(column) && !ArrayBuffer.isView(column)
    const data = isSparse ? column.f : column
    if (key in Object.prototype || (key === 'eventType' && typeof data !== 'string')) {
      for (let j = 0; j < length; j++) {
        const v = data === undefined ? values[j * stride + offset] :
          typeof data === 'string' ? data : data[j]
        assign(rows[start + j], key, key === 'eventType' && typeof v !== 'string' ? kind : v)
      }
      if (isSparse) {
        const { i: idx, o: ov } = column
        for (let k = 0; k < idx.length; k++) {
          const v = ov[k]
          assign(rows[start + idx[k]], key, key === 'eventType' && typeof v !== 'string' ? kind : v)
        }
      }
    } else if (data === undefined) {
      for (let j = 0; j < length; j++) rows[start + j][key] = values[j * stride + offset]
    } else if (typeof data === 'string') {
      for (let j = 0; j < length; j++) rows[start + j][key] = data
    } else {
      for (let j = 0; j < length; j++) rows[start + j][key] = data[j]
      if (isSparse) {
        const { i: idx, o: ov } = column
        for (let k = 0; k < idx.length; k++) rows[start + idx[k]][key] = ov[k]
      }
    }
    if (data === undefined) offset++
  }
}

exports.openFeed = function openFeed(options, onData, onError) {
  if (typeof onData !== 'function' || typeof onError !== 'function') {
    throw new TypeError('Expected data and error callbacks')
  }
  const { url, mode = 'batch', contract = 'AUTO', subscriptions, fields, token, maxPending } = options
  if (typeof url !== 'string' || !['ws:', 'wss:'].includes(new URL(url).protocol) ||
      !Array.isArray(subscriptions) || !subscriptions.length) {
    throw new TypeError('Expected a WebSocket URL and nonempty subscriptions')
  }
  if (maxPending !== undefined && (!Number.isInteger(maxPending) || maxPending < 1)) {
    throw new TypeError('Expected maxPending to be a positive integer')
  }
  if (mode === 'shared' && process.versions.electron) {
    throw new Error('External buffers are unsupported in Electron. Use packed mode.')
  }
  let closed = false
  const close = open(JSON.stringify({ url, mode, contract, subscriptions, fields, token, maxPending }), (error, data) => {
    if (closed) return
    if (error) return onError(error)
    if (mode === 'packed' || mode === 'shared') return onData(packed(data))
    if (!Array.isArray(data)) return onData(mode === 'batch' ? [data] : data)
    const rows = []
    if (mode === 'batch') {
      for (const group of data) append(rows, group)
      return onData(rows)
    }
    append(rows, data)
    for (const row of rows) {
      if (closed) break
      onData(row)
    }
  })
  return {
    close() {
      closed = true
      close()
    },
  }
}

exports.openSession = function openSession(options, receive, fail) {
  if (typeof receive !== 'function' || typeof fail !== 'function') {
    throw new TypeError('Expected data and error callbacks')
  }
  const { url, token, keepalive, maxPending } = options
  if (typeof url !== 'string' || !['ws:', 'wss:'].includes(new URL(url).protocol) ||
      typeof token !== 'string' || !Number.isFinite(keepalive) || keepalive <= 0) {
    throw new TypeError('Expected a WebSocket URL, token and positive keepalive in seconds')
  }
  if (maxPending !== undefined && (!Number.isInteger(maxPending) || maxPending < 1)) {
    throw new TypeError('Expected maxPending to be a positive integer')
  }
  let closed = false
  const send = startSession(JSON.stringify({ url, token, keepalive, maxPending }), (error, data) => {
    if (closed) return
    if (error) return fail(error)
    if (typeof data === 'string') return receive(data)
    const rows = []
    for (let i = 1; i < data.length; i++) append(rows, data[i])
    receive(data[0], rows)
  })
  return {
    command(change) {
      if (closed) throw Error('Session closed')
      send(JSON.stringify(change))
    },
    close() {
      closed = true
      send('')
    },
  }
}
