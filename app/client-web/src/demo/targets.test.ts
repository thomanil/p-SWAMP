import assert from 'node:assert/strict'
import { test } from 'node:test'

import { pickTargets } from './targets.ts'

const branch = (name: string) => ({ mrid: `m-${name}`, name })

test('the sample grid splits Gamma off by its two lines', () => {
  const layout = {
    branches: ['Alpha-Beta 400 kV line', 'Alpha-Gamma 400 kV line', 'Beta-Gamma 400 kV line'].map(branch),
  }
  const targets = pickTargets(layout)
  assert.equal(targets?.island, 'Gamma')
  assert.deepEqual(targets?.lines, [
    { mrid: 'm-Alpha-Gamma 400 kV line', name: 'Alpha-Gamma 400 kV line' },
    { mrid: 'm-Beta-Gamma 400 kV line', name: 'Beta-Gamma 400 kV line' },
  ])
})

test('Nordic44 splits Finland off', () => {
  const layout = { branches: ['420GRUNDFOR-OULU', '420PORJUS-OULU', '300SIMA-BLAFALLI'].map(branch) }
  assert.equal(pickTargets(layout)?.island, 'Finland')
})

test('a grid with only some of a table s lines is not that grid', () => {
  assert.equal(pickTargets({ branches: ['420GRUNDFOR-OULU', 'Alpha-Gamma 400 kV line'].map(branch) }), null)
  assert.equal(pickTargets({ branches: [] }), null)
})
