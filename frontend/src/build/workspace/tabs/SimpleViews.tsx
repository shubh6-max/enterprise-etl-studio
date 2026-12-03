import type { ReactNode } from 'react'
import type { Artifacts } from '../../contract'
import { Pill, type Tone } from '../../../ui/Pill'

const TH = 'pb-1.5 pr-4 text-left font-display text-xs font-medium text-grey'
const TD = 'border-t border-light-grey py-1.5 pr-4 align-top'

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid grid-cols-[8rem_minmax(0,1fr)] gap-3 border-t border-light-grey py-2 first:border-t-0">
      <dt className="font-display text-xs font-medium text-grey">{label}</dt>
      <dd className="m-0">{children}</dd>
    </div>
  )
}

export function SpecView({ spec }: { spec: Artifacts['spec'] }) {
  return (
    <dl className="m-0 text-sm">
      <Field label="Goal">{spec.goal}</Field>
      <Field label="Outputs">{spec.outputs.join(', ')}</Field>
      <Field label="Grain">{spec.grain}</Field>
      <Field label="Keys">{spec.keys.join(', ')}</Field>
      <Field label="Freshness">{spec.freshness}</Field>
      <Field label="Assumptions">
        {spec.assumptions.length === 0 ? (
          <span className="text-grey">None</span>
        ) : (
          <ul className="m-0 list-inside list-disc p-0">
            {spec.assumptions.map((a) => (
              <li key={a}>{a}</li>
            ))}
          </ul>
        )}
      </Field>
    </dl>
  )
}

export function SourcesView({ sources }: { sources: Artifacts['sources'] }) {
  return (
    <table className="w-full text-sm">
      <thead>
        <tr>
          <th className={TH}>Table</th>
          <th className={TH}>Rows</th>
        </tr>
      </thead>
      <tbody>
        {sources.tables.map((t) => (
          <tr key={`${t.database}.${t.schema}.${t.name}`}>
            <td className={`${TD} font-mono text-xs`}>{`${t.database}.${t.schema}.${t.name}`}</td>
            <td className={TD}>{t.rows ?? 'Unknown'}</td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}

export function ProfileView({ profile }: { profile: Artifacts['profile'] }) {
  return (
    <div className="flex flex-col gap-4 text-sm">
      {profile.risks.length > 0 && (
        <ul className="m-0 flex flex-col gap-1 p-0">
          {profile.risks.map((r) => (
            <li key={r} className="list-none">
              <Pill tone="warn">{r}</Pill>
            </li>
          ))}
        </ul>
      )}
      {profile.tables.map((t) => (
        <table key={t.name} className="w-full">
          <caption className="pb-1 text-left font-display text-[13px] font-medium">
            {t.name} <span className="font-sans text-xs font-normal text-grey">· {t.rows} rows</span>
          </caption>
          <thead>
            <tr>
              <th className={TH}>Column</th>
              <th className={TH}>Null %</th>
              <th className={TH}>Distinct</th>
            </tr>
          </thead>
          <tbody>
            {t.columns.map((c) => (
              <tr key={c.name}>
                <td className={`${TD} font-mono text-xs`}>{c.name}</td>
                <td className={TD}>{c.null_pct}</td>
                <td className={TD}>{c.distinct}</td>
              </tr>
            ))}
          </tbody>
        </table>
      ))}
    </div>
  )
}

const TEST_TONE: Record<Artifacts['tests']['results'][number]['status'], { tone: Tone; label: string }> = {
  pass: { tone: 'pass', label: 'Passed' },
  warn: { tone: 'warn', label: 'Warning' },
  fail: { tone: 'fail', label: 'Failed' },
}

export function TestsView({ tests }: { tests: Artifacts['tests'] }) {
  return (
    <ul className="m-0 flex flex-col p-0 text-sm">
      {tests.results.map((t) => (
        <li key={`${t.model}:${t.name}`} className="flex list-none flex-wrap items-baseline gap-2 border-t border-light-grey py-1.5 first:border-t-0">
          <Pill tone={TEST_TONE[t.status].tone}>{TEST_TONE[t.status].label}</Pill>
          <span>{t.name}</span>
          <span className="font-mono text-xs text-grey">{t.model}</span>
          {t.detail && <span className="w-full pl-1 text-xs">{t.detail}</span>}
        </li>
      ))}
    </ul>
  )
}

export function DataView({ data }: { data: Artifacts['data'] }) {
  return (
    <div className="overflow-auto">
      <table className="w-full text-sm">
        <caption className="pb-1 text-left font-mono text-xs text-grey">{data.model}</caption>
        <thead>
          <tr>
            {data.columns.map((c) => (
              <th key={c} className={`${TH} font-mono`}>
                {c}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {data.rows.map((row, i) => (
            <tr key={i}>
              {row.map((cell, j) => (
                <td key={j} className={TD}>
                  {cell ?? <span className="text-grey">null</span>}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
