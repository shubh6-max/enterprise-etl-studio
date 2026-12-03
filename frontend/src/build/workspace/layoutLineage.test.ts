import { expect, test } from 'vitest'
import type { Artifacts } from '../contract'
import { layoutLineage } from './layoutLineage'

type Node = Artifacts['lineage']['nodes'][number]
const node = (id: string, kind: Node['kind']): Node => ({ id, label: id, kind, status: 'pending' })

test('columns by layer, rows by order', () => {
  const positions = layoutLineage([
    node('f', 'final'),
    node('a', 'source'),
    node('s1', 'staging'),
    node('file', 'file'),
    node('s2', 'staging'),
    node('i', 'intermediate'),
  ])
  expect(positions).toEqual({
    f: { x: 660, y: 0 },
    a: { x: 0, y: 0 },
    s1: { x: 220, y: 0 },
    file: { x: 0, y: 80 },
    s2: { x: 220, y: 80 },
    i: { x: 440, y: 0 },
  })
})

test('empty lineage has no positions', () => {
  expect(layoutLineage([])).toEqual({})
})
