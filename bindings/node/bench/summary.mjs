import { readFileSync } from 'node:fs'
import assert from 'node:assert/strict'
import { BENCH_RUN_SCHEMA } from './capture.mjs'

const lines = readFileSync(process.argv[2], 'utf8').trim().split('\n').map(line => JSON.parse(line))
const metadata = lines[0]?.schema === BENCH_RUN_SCHEMA ? lines.shift() : null
const runs = lines
const clients = metadata?.clients ?? [...new Set(runs.map(run => run.client))]
const median = values => values.sort((a, b) => a - b)[Math.floor(values.length / 2)]

const summary = []
if (metadata?.mode && metadata.mode !== 'synthetic') {
  for (const key of ['events', 'checksum']) {
    assert.equal(new Set(runs.map(run => run[key])).size, 1, key)
  }
  for (const client of clients) {
    const rows = runs.filter(run => run.client === client)
    assert.ok(rows.length > 0, 'missing rows for ' + client)
    summary.push({
      client,
      mode: metadata.mode,
      eps: median(rows.map(row => row.eps)),
      ms: median(rows.map(row => row.ms)),
    })
  }
} else {
  const widths = [...new Set(runs.map(run => run.width))].sort((a, b) => a - b)
  const rounds = runs.length / (widths.length * clients.length)
  assert.ok(Number.isInteger(rounds) && rounds > 0, 'incomplete trial matrix')
  for (const width of widths) {
    const group = runs.filter(run => run.width === width)
    for (const key of ['events', 'checksum']) {
      assert.equal(new Set(group.map(run => run[key])).size, 1, key)
    }
    for (const client of clients) {
      const rows = group.filter(run => run.client === client)
      assert.deepEqual(rows.map(row => row.round), Array.from({ length: rounds }, (_, i) => i))
      if (rounds === clients.length) {
        const positions = rows.map(row => group.indexOf(row) % clients.length)
        assert.equal(new Set(positions).size, clients.length, 'unbalanced run order')
      }
      const metric = name => median(rows.map(row => row[name]))
      summary.push({ width, client, eps: metric('eps'), p50us: metric('p50us'), p99us: metric('p99us') })
    }
  }
}

console.log(JSON.stringify({
  ...(metadata ? { metadata } : {}),
  runs: runs.length,
  events: runs.reduce((n, r) => n + r.events, 0),
  summary,
}, null, 2))
