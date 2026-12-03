import { useEffect, useRef } from 'react'
import { STAGE_LABEL, type Artifacts, type GateDecision } from './contract'
import { GateCard } from './GateCard'
import type { TimelineItem } from './reducer'

export function Timeline({
  items,
  findings,
  onDecide,
}: {
  items: TimelineItem[]
  findings?: Artifacts['review']['findings']
  onDecide: (gateId: string, decision: GateDecision) => void
}) {
  const end = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const el = end.current?.parentElement
    if (el) el.scrollTop = el.scrollHeight
  }, [items])

  return (
    <div role="log" aria-label="Conversation" className="flex min-h-0 flex-1 flex-col gap-2.5 overflow-auto px-5 py-4">
      {items.length === 0 && (
        <p className="text-grey">Describe the pipeline you need: what it should produce, from which data, and how fresh.</p>
      )}
      {items.map((item) => {
        switch (item.kind) {
          case 'user':
            return (
              <p key={item.id} className="max-w-[85%] self-end rounded-xl rounded-br-sm bg-light-blue px-3 py-2 whitespace-pre-wrap">
                {item.text}
              </p>
            )
          case 'agent':
            return (
              <div key={item.id} className="max-w-[92%] rounded-xl rounded-bl-sm border border-light-grey px-3 py-2 whitespace-pre-wrap">
                {item.text}
              </div>
            )
          case 'stage':
            return (
              <div key={item.id} className="flex items-center gap-2 text-xs text-grey">
                <span aria-hidden="true" className={`size-2 rounded-full ${item.failed ? 'bg-pink' : 'bg-mint'}`} />
                <span>
                  <span className="font-display font-medium text-purple">{STAGE_LABEL[item.stage]}</span> · {item.text}
                </span>
              </div>
            )
          case 'gate':
            return (
              <GateCard
                key={item.id}
                item={item}
                findings={findings}
                onDecide={(decision) => onDecide(item.id, decision)}
              />
            )
          case 'error':
            return (
              <p key={item.id} role="alert" className="rounded-lg bg-light-pink px-3 py-2 text-sm">
                {item.text}
              </p>
            )
        }
      })}
      <div ref={end} />
    </div>
  )
}
