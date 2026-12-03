import type { Artifacts } from '../contract'

type LineageNode = Artifacts['lineage']['nodes'][number]

const COLUMN: Record<LineageNode['kind'], number> = { file: 0, source: 0, staging: 1, intermediate: 2, final: 3 }
const DX = 220
const DY = 80

/** Left-to-right layers (sources → staging → intermediate → final), rows in arrival order. */
export function layoutLineage(nodes: LineageNode[]): Record<string, { x: number; y: number }> {
  const rows = [0, 0, 0, 0]
  const positions: Record<string, { x: number; y: number }> = {}
  for (const node of nodes) {
    const col = COLUMN[node.kind]
    const row = rows[col] ?? 0
    rows[col] = row + 1
    positions[node.id] = { x: col * DX, y: row * DY }
  }
  return positions
}
