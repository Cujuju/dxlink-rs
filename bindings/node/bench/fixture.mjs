import { createRequire } from 'node:module'

export const parity = createRequire(new URL('../../../tests/parity/package.json', import.meta.url))
export const fields = {
  Quote: ['eventType', 'eventSymbol', 'bidPrice', 'askPrice', 'bidSize', 'askSize', 'bidTime', 'askTime'],
  Trade: ['eventType', 'eventSymbol', 'price', 'dayVolume', 'size', 'time', 'change', 'dayTurnover', 'exchangeCode', 'tickDirection'],
  Greeks: ['eventType', 'eventSymbol', 'volatility', 'delta', 'gamma', 'theta', 'rho', 'vega'],
}
export const keys = { Quote: 'bidPrice', Trade: 'price', Greeks: 'delta' }
export const kinds = Object.keys(fields)
export const symbols = Array.from({ length: 256 }, (_, i) => 'SYM' + i)
export const cycle = kinds.length * 64
// Fixed-point checksum keeps sums exact across JS and Rust.
export const scale = 1024
export const subscriptions = kinds.map(type => ({ type, symbol: symbols[0] }))

export function generate(width) {
  return Array.from({ length: cycle }, (_, frame) => {
    const kind = kinds[frame % kinds.length]
    const data = []
    let sum = 0
    for (let i = 0; i < width; i++) {
      const index = (frame + i) % symbols.length
      const symbol = symbols[index]
      const time = 1798678000000 + frame * symbols.length + i
      const price = 120.12 + index / 100
      const delta = index / 500
      const row = kind === 'Quote' ? [kind, symbol, price, price + .02, index + 1, index + 2, time, time] :
        kind === 'Trade' ? [kind, symbol, price, 200000 + index, 10 + index, time, 1.25, 23580000.12, 'Q', 'UP'] :
        [kind, symbol, .25, delta, .082, -.115, .05, .207]
      if (row.length !== fields[kind].length) throw Error('field mismatch')
      sum += Math.round(row[fields[kind].indexOf(keys[kind])] * scale)
      data.push(...row)
    }
    return { msg: JSON.stringify({ type: 'FEED_DATA', channel: 1, data: [kind, data] }), sum }
  })
}

export function handshake(ws, onSubscribe, schema = fields) {
  const reply = msg => ws.send(JSON.stringify(msg))
  ws.on('message', bytes => {
    const msg = JSON.parse(bytes)
    const { channel } = msg
    switch (msg.type) {
      case 'SETUP':
        reply({ type: 'SETUP', channel, version: '0.1-srv', keepaliveTimeout: 60, acceptKeepaliveTimeout: 60 })
        // Allow the legacy client to attach its authorization observer.
        setTimeout(() => reply({ type: 'AUTH_STATE', channel, state: 'AUTHORIZED' }), 20)
        break
      case 'CHANNEL_REQUEST':
        reply({ type: 'CHANNEL_OPENED', channel, service: 'FEED', parameters: msg.parameters })
        break
      case 'FEED_SETUP':
        reply({ type: 'FEED_CONFIG', channel, dataFormat: 'COMPACT', aggregationPeriod: 0, eventFields: schema })
        break
      case 'FEED_SUBSCRIPTION':
        onSubscribe(msg)
    }
  })
}
