import { openSession, openFeed, type FeedOptions } from './index.js'

const options: FeedOptions = {
  url: 'ws://localhost',
  subscriptions: [{ type: 'Quote', symbol: 'AAPL' }],
}
const fail = (error: Error) => { throw error }

openFeed(options, rows => rows.map(row => row.eventType), fail).close()
openFeed({ ...options, mode: 'single' }, row => row.eventSymbol?.toUpperCase(), fail).close()
openFeed({ ...options, mode: 'shared' }, group => group.values.subarray(0, group.length), fail).close()
openFeed({ ...options, mode: 'packed' }, group => group.fields.indexOf('bidPrice'), fail).close()
// @ts-expect-error A single event has no batch methods.
openFeed({ ...options, mode: 'single' }, row => row.map(() => {}), fail)
// @ts-expect-error The delivery mode must be recognized.
openFeed({ ...options, mode: 'other' }, () => {}, fail)

const session = openSession({ url: options.url, token: '', keepalive: 30 }, (...args) => {
  if (args.length === 2) args[1].map(row => row.eventType)
  else args[0].toUpperCase()
}, fail)
session.command({ id: 0, contract: 'AUTO' })
session.command({ id: 0, add: options.subscriptions })
session.command({ id: 0, close: true })
session.close()
