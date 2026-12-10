import assert from 'node:assert/strict'
import { test } from 'node:test'

import { demoHref, readDemo } from './demoParam.ts'

test('the demo plays for ?demo, ?demo=1 or any value but an off', () => {
  assert.equal(readDemo('?demo=1'), true)
  assert.equal(readDemo('?demo'), true)
  assert.equal(readDemo('?time=live&demo=yes'), true)
  for (const off of ['?demo=0', '?demo=off', '?demo=False', '', '?client_id=5']) {
    assert.equal(readDemo(off), false, off)
  }
})

test('a demo url keeps the path and its other parameters', () => {
  assert.equal(demoHref('/'), '/?demo=1')
  assert.equal(demoHref('/cim-graph'), '/cim-graph?demo=1')
  assert.equal(demoHref('/islanding?alarm=a1'), '/islanding?alarm=a1&demo=1')
  assert.equal(demoHref('/?demo=1'), '/?demo=1')
})
