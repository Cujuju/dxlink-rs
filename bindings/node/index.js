'use strict'

const open = require('./target/dxlink.node')

exports.openFeed = function openFeed(options, onData, onError) {
  if (typeof onData !== 'function' || typeof onError !== 'function') {
    throw new TypeError('Expected data and error callbacks')
  }
  const { url, mode = 'batch', contract = 'AUTO', subscriptions, fields, token } = options
  if (typeof url !== 'string' || !['ws:', 'wss:'].includes(new URL(url).protocol) ||
      !Array.isArray(subscriptions) || !subscriptions.length) {
    throw new TypeError('Expected a WebSocket URL and nonempty subscriptions')
  }
  if (mode === 'shared' && process.versions.electron) {
    throw new Error('External buffers are unsupported in Electron. Use packed mode.')
  }
  let closed = false
  const close = open(JSON.stringify({ url, mode, contract, subscriptions, fields, token }), (error, data) => {
    if (closed) return
    if (error !== undefined) return onError(new Error(error))
    onData(data)
  })
  return {
    close() {
      closed = true
      close()
    },
  }
}
