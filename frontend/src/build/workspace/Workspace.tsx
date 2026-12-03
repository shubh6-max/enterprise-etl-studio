import { Tabs } from 'radix-ui'
import { Suspense, lazy } from 'react'
import { STAGE_LABEL, type Stage } from '../contract'
import type { BuildState, Tab } from '../reducer'
import { Pill } from '../../ui/Pill'
import { DataView, ProfileView, SourcesView, SpecView, TestsView } from './tabs/SimpleViews'
import { SqlView } from './tabs/SqlView'
import { Stepper } from './Stepper'

// React Flow is large; load it only when the Lineage tab is shown.
const LineageView = lazy(() => import('./tabs/LineageView').then((m) => ({ default: m.LineageView })))

const TABS: { value: Tab; label: string; fillsAt: Stage }[] = [
  { value: 'spec', label: 'Spec', fillsAt: 'requirements' },
  { value: 'sources', label: 'Sources', fillsAt: 'sources' },
  { value: 'profile', label: 'Profile', fillsAt: 'profile' },
  { value: 'lineage', label: 'Lineage', fillsAt: 'design' },
  { value: 'sql', label: 'SQL', fillsAt: 'sql' },
  { value: 'tests', label: 'Tests', fillsAt: 'tests' },
  { value: 'data', label: 'Data', fillsAt: 'tests' },
]

function TabBody({ tab, state }: { tab: (typeof TABS)[number]; state: BuildState }) {
  const a = state.artifacts
  switch (tab.value) {
    case 'spec':
      if (a.spec) return <SpecView spec={a.spec} />
      break
    case 'sources':
      if (a.sources) return <SourcesView sources={a.sources} />
      break
    case 'profile':
      if (a.profile) return <ProfileView profile={a.profile} />
      break
    case 'lineage':
      if (a.lineage)
        return (
          <Suspense fallback={<p className="text-grey">Loading lineage…</p>}>
            <LineageView lineage={a.lineage} design={a.design} />
          </Suspense>
        )
      break
    case 'sql':
      if (a.sql) return <SqlView sql={a.sql} />
      break
    case 'tests':
      if (a.tests) return <TestsView tests={a.tests} />
      break
    case 'data':
      if (a.data) return <DataView data={a.data} />
      break
  }
  return (
    <p className="text-grey">{`Nothing here yet. This fills in when the ${STAGE_LABEL[tab.fillsAt]} step runs.`}</p>
  )
}

function StatusPills({ state, scratchSchema }: { state: BuildState; scratchSchema: string }) {
  const results = state.artifacts.tests?.results ?? []
  const count = (s: string) => results.filter((r) => r.status === s).length
  const [passed, warned, failed] = [count('pass'), count('warn'), count('fail')]
  const deployed = state.stages.deploy === 'done'
  return (
    <div className="mt-3 flex flex-wrap gap-1.5">
      {passed > 0 && <Pill tone="pass">{`${passed} ${passed === 1 ? 'test' : 'tests'} passed`}</Pill>}
      {warned > 0 && <Pill tone="warn">{`${warned} ${warned === 1 ? 'warning' : 'warnings'}`}</Pill>}
      {failed > 0 && <Pill tone="fail">{`${failed} failed`}</Pill>}
      {state.artifacts.sql && !deployed && <Pill tone="run">{`Writes only to ${scratchSchema} until approved`}</Pill>}
    </div>
  )
}

/** Workspace: lifecycle stepper on the grain gradient; the active artifact on white, framed in peach. */
export function Workspace({
  state,
  onSelectTab,
  scratchSchema,
}: {
  state: BuildState
  onSelectTab: (tab: Tab) => void
  scratchSchema: string
}) {
  return (
    <section aria-label="Workspace" className="workspace-backdrop flex min-h-0 flex-col px-5 py-4">
      <Stepper stages={state.stages} working={state.status === 'working'} />
      <Tabs.Root
        value={state.activeTab}
        onValueChange={(v) => onSelectTab(v as Tab)}
        className="artifact-frame relative mt-3 flex min-h-0 flex-1 flex-col rounded-lg bg-white px-4 py-3 ring-1 ring-light-grey"
      >
        <Tabs.List aria-label="Artifacts" className="flex gap-4 overflow-x-auto border-b border-light-grey">
          {TABS.map((t) => (
            <Tabs.Trigger
              key={t.value}
              value={t.value}
              className="shrink-0 pb-1.5 font-display text-[13px] text-grey data-[state=active]:font-medium data-[state=active]:text-purple data-[state=active]:shadow-[inset_0_-2px_0_var(--color-peach)]"
            >
              {t.label}
            </Tabs.Trigger>
          ))}
        </Tabs.List>
        {TABS.map((t) => (
          <Tabs.Content key={t.value} value={t.value} className="min-h-0 flex-1 overflow-auto pt-3">
            <TabBody tab={t} state={state} />
          </Tabs.Content>
        ))}
        <StatusPills state={state} scratchSchema={scratchSchema} />
      </Tabs.Root>
    </section>
  )
}
