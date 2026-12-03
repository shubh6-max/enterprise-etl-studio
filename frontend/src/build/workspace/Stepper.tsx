import { STAGES, STAGE_LABEL, type Stage } from '../contract'
import type { StageStatus } from '../reducer'

const DOT: Record<StageStatus, string> = {
  done: 'bg-mint',
  current: 'bg-peach',
  todo: 'bg-transparent ring-[1.5px] ring-inset ring-grey',
  failed: 'bg-pink',
}

/** Lifecycle steps. The current step breathes only while an agent works (spec §7.3). */
export function Stepper({ stages, working }: { stages: Record<Stage, StageStatus>; working: boolean }) {
  return (
    <ol aria-label="Lifecycle" className="flex items-center overflow-x-auto pb-1">
      {STAGES.map((stage, i) => {
        const status = stages[stage]
        const breathing = status === 'current' && working
        return (
          <li
            key={stage}
            data-state={status}
            data-breathing={String(breathing)}
            aria-current={status === 'current' ? 'step' : undefined}
            className="flex shrink-0 items-center text-[11px]"
          >
            {i > 0 && (
              <span aria-hidden="true" className={`mx-1.5 h-[1.5px] w-3 xl:w-5 ${status === 'todo' ? 'bg-light-grey' : 'bg-mint'}`} />
            )}
            <span
              aria-hidden="true"
              className={`mr-1.5 block size-2 rounded-full ${DOT[status]} ${breathing ? 'animate-breathe' : ''}`}
            />
            <span className={`font-display ${status === 'current' ? 'font-medium' : ''} ${status === 'todo' ? 'text-grey' : ''}`}>
              {STAGE_LABEL[stage]}
              {status === 'failed' && <span className="sr-only"> (failed)</span>}
            </span>
          </li>
        )
      })}
    </ol>
  )
}
