import { readFileSync } from 'node:fs'
import assert from 'node:assert/strict'

const runs = readFileSync(process.argv[2], 'utf8').trim().split('\n').map(line => JSON.parse(line))
const clients = ['beta', 'api', 'rust', 'single', 'batch', 'packed', 'shared']
const widths = [1, 32, 256]
const median = values => values.sort((a, b) => a - b)[Math.floor(values.length / 2)]
assert.equal(runs.length, widths.length * clients.length ** 2)
const summary = []
for (const width of widths) {
  const group = runs.filter(run => run.width === width)
  for (const key of ['events', 'checksum']) {
    assert.equal(new Set(group.map(run => run[key])).size, 1, key)
  }
  for (const client of clients) {
    const rows = group.filter(run => run.client === client)
    assert.deepEqual(rows.map(row => row.round), clients.map((_, i) => i))
    const positions = rows.map(row => group.indexOf(row) % clients.length)
    assert.equal(new Set(positions).size, clients.length, 'unbalanced run order')
    const metric = name => median(rows.map(row => row[name]))
    summary.push({ width, client, eps: metric('eps'), p50us: metric('p50us'), p99us: metric('p99us') })
  }
}
console.log(JSON.stringify({ runs: runs.length, events: runs.reduce((n, r) => n + r.events, 0), summary }, null, 2))
