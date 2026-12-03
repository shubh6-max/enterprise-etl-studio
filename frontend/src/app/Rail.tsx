import { NavLink } from 'react-router'

const DESTINATIONS = [
  { to: '/build', label: 'Build', glyph: '＋' },
  { to: '/pipelines', label: 'Pipelines', glyph: '≋' },
  { to: '/runs', label: 'Runs', glyph: '◷' },
  { to: '/sources', label: 'Data sources', glyph: '⛁' },
  { to: '/settings', label: 'Settings', glyph: '⚙' },
] as const

/** Purple app rail: peach MathCo symbol on top, one icon link per screen. */
export function Rail() {
  return (
    <nav aria-label="Main" className="flex flex-col items-center gap-3.5 bg-purple py-3">
      <img src="/brand/rgb_peach_symbol.svg" alt="MathCo" className="mb-2 size-7" />
      {DESTINATIONS.map(({ to, label, glyph }) => (
        <NavLink
          key={to}
          to={to}
          aria-label={label}
          title={label}
          className={({ isActive }) =>
            `grid size-9 place-items-center rounded-lg text-base transition-colors duration-[var(--ease-ui)] ${
              isActive ? 'bg-peach/20 text-peach' : 'text-light-grey hover:bg-white/10'
            }`
          }
        >
          <span aria-hidden="true">{glyph}</span>
        </NavLink>
      ))}
    </nav>
  )
}
