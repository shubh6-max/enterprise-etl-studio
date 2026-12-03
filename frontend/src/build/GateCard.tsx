import { useId, useState } from 'react'
import type { Artifacts, GateDecision, Schedule } from './contract'
import type { TimelineItem } from './reducer'
import { Button } from '../ui/Button'
import { Pill, type Tone } from '../ui/Pill'

type GateItem = Extract<TimelineItem, { kind: 'gate' }>

const SCHEDULES: { value: Schedule; label: string }[] = [
  { value: 'hourly', label: 'Every hour' },
  { value: 'daily', label: 'Every day at 06:00' },
  { value: 'manual', label: 'Only when I run it' },
]

const SEVERITY: Record<Artifacts['review']['findings'][number]['severity'], { tone: Tone; label: string }> = {
  info: { tone: 'pass', label: 'OK' },
  warn: { tone: 'warn', label: 'Warning' },
  error: { tone: 'fail', label: 'Problem' },
}

function resolvedText(item: GateItem): string {
  const d = item.decision
  if (d?.decision === 'changes') return 'Changes requested.'
  if (item.gate.gate === 'enable') return `Schedule on: ${d?.decision === 'approve' ? (d.schedule ?? 'manual') : 'manual'}.`
  return 'Approved.'
}

/** Peach card = "your turn". Decisions only come from these buttons, never from chat text. */
export function GateCard({
  item,
  findings,
  onDecide,
}: {
  item: GateItem
  findings?: Artifacts['review']['findings']
  onDecide: (decision: GateDecision) => void
}) {
  const headingId = useId()
  const [changing, setChanging] = useState(false)
  const [comment, setComment] = useState('')
  const [commentError, setCommentError] = useState(false)
  const [schedule, setSchedule] = useState<Schedule>('hourly')
  const busy = item.decision !== null

  if (item.resolved) {
    return (
      <div className="rounded-lg border border-light-grey px-3 py-2 text-sm">
        <span className="font-display font-medium">{item.gate.title}</span>
        <span className="text-grey"> · </span>
        <span>{resolvedText(item)}</span>
      </div>
    )
  }

  function sendChanges() {
    if (!comment.trim()) {
      setCommentError(true)
      return
    }
    onDecide({ decision: 'changes', comment: comment.trim() })
  }

  return (
    <section aria-labelledby={headingId} className="rounded-xl bg-peach px-4 py-3 text-purple">
      <h3 id={headingId} className="font-display text-[15px] font-medium">
        {item.gate.title}
      </h3>
      <p className="mt-1 text-sm">{item.gate.summary}</p>
      {item.gate.objects.length > 0 && (
        <ul className="mt-2 list-inside list-disc font-mono text-xs">
          {item.gate.objects.map((o) => (
            <li key={o}>{o}</li>
          ))}
        </ul>
      )}
      {item.gate.gate === 'review' && findings && findings.length > 0 && (
        <ul className="mt-2 flex flex-col gap-1 text-sm">
          {findings.map((f) => (
            <li key={f.text} className="flex items-start gap-2">
              <Pill tone={SEVERITY[f.severity].tone} className="shrink-0 bg-white">
                {SEVERITY[f.severity].label}
              </Pill>
              <span>{f.text}</span>
            </li>
          ))}
        </ul>
      )}

      {item.gate.gate === 'review' ? (
        <div className="mt-3 flex flex-col gap-2">
          {changing && (
            <div className="flex flex-col gap-1">
              <label htmlFor={`${headingId}-comment`} className="text-[13px] font-medium">
                What should change?
              </label>
              <textarea
                id={`${headingId}-comment`}
                value={comment}
                onChange={(e) => {
                  setComment(e.target.value)
                  setCommentError(false)
                }}
                rows={3}
                className="rounded-lg bg-white px-3 py-2 text-sm"
              />
              {commentError && <span className="text-xs">Describe what should change.</span>}
            </div>
          )}
          <div className="flex flex-wrap gap-2">
            {changing ? (
              <>
                <Button onClick={sendChanges} disabled={busy}>
                  Send changes
                </Button>
                <Button variant="ghost" onClick={() => setChanging(false)} disabled={busy}>
                  Cancel
                </Button>
              </>
            ) : (
              <>
                <Button onClick={() => onDecide({ decision: 'approve' })} disabled={busy}>
                  Approve and deploy
                </Button>
                <Button variant="ghost" onClick={() => setChanging(true)} disabled={busy}>
                  Request changes
                </Button>
              </>
            )}
          </div>
        </div>
      ) : (
        <div className="mt-3 flex flex-col gap-2">
          <fieldset className="flex flex-col gap-1 text-sm">
            <legend className="sr-only">How often should it refresh?</legend>
            {SCHEDULES.map((s) => (
              <label key={s.value} className="flex items-center gap-2 font-sans">
                <input
                  type="radio"
                  name={`${headingId}-schedule`}
                  value={s.value}
                  checked={schedule === s.value}
                  onChange={() => setSchedule(s.value)}
                  disabled={busy}
                  className="accent-purple"
                />
                {s.label}
              </label>
            ))}
          </fieldset>
          <div>
            <Button onClick={() => onDecide({ decision: 'approve', schedule })} disabled={busy}>
              Turn on schedule
            </Button>
          </div>
        </div>
      )}
    </section>
  )
}
