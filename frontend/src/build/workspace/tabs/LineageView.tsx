import { Handle, Position, ReactFlow, type Edge, type Node, type NodeProps } from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { useMemo } from 'react'
import type { Artifacts } from '../../contract'
import { layoutLineage } from '../layoutLineage'

type LineageData = Artifacts['lineage']['nodes'][number]
type LineageNode = Node<LineageData, 'lineage'>

const NODE_STYLE: Record<LineageData['kind'], string> = {
  file: 'border-dashed border-grey',
  source: 'border-grey',
  staging: 'border-grey',
  intermediate: 'border-grey',
  final: 'border-purple',
}

function LineageNodeView({ data }: NodeProps<LineageNode>) {
  const created = data.status === 'created' && data.kind !== 'source' && data.kind !== 'file'
  return (
    <div
      data-lineage-id={data.id}
      data-status={data.status}
      className={`rounded-md border bg-white px-2.5 py-1.5 font-sans text-[11px] text-purple transition-colors duration-[var(--ease-ui)] ${
        created ? 'border-mint bg-light-mint' : NODE_STYLE[data.kind]
      }`}
    >
      <Handle type="target" position={Position.Left} isConnectable={false} style={{ opacity: 0 }} />
      {data.label}
      <Handle type="source" position={Position.Right} isConnectable={false} style={{ opacity: 0 }} />
    </div>
  )
}

const NODE_TYPES = { lineage: LineageNodeView }

export function LineageView({ lineage, design }: { lineage: Artifacts['lineage']; design?: Artifacts['design'] }) {
  const { nodes, edges } = useMemo(() => {
    const positions = layoutLineage(lineage.nodes)
    const nodes: LineageNode[] = lineage.nodes.map((n) => ({
      id: n.id,
      type: 'lineage',
      position: positions[n.id] ?? { x: 0, y: 0 },
      data: n,
    }))
    const edges: Edge[] = lineage.edges.map((e) => ({
      id: `${e.source}->${e.target}`,
      source: e.source,
      target: e.target,
      style: { stroke: 'var(--color-grey)', strokeWidth: 1.4 },
    }))
    return { nodes, edges }
  }, [lineage])

  return (
    <div className="flex h-full min-h-0 flex-col gap-3">
      <figure className="m-0 h-64 min-h-48 flex-1">
        <figcaption className="sr-only">Pipeline lineage</figcaption>
        <ReactFlow
          nodes={nodes}
          edges={edges}
          nodeTypes={NODE_TYPES}
          fitView
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable={false}
          zoomOnScroll={false}
          panOnScroll={false}
        />
      </figure>
      {design && (
        <ul className="m-0 flex flex-col gap-1 p-0 text-sm">
          {design.models.map((m) => (
            <li key={m.name} className="flex list-none gap-2">
              <span className="font-mono text-xs">{m.name}</span>
              <span className="text-xs text-grey">{m.layer}</span>
              <span>{m.description}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
