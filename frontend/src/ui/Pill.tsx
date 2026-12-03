import type { ReactNode } from 'react'

export type Tone = 'pass' | 'fail' | 'run' | 'warn'

// Spec §7.3: light tints with purple text.
const TONES: Record<Tone, string> = {
  pass: 'bg-light-mint',
  fail: 'bg-light-pink',
  run: 'bg-light-blue',
  warn: 'bg-light-brown',
}

export function Pill({ tone, children, className = '' }: { tone: Tone; children: ReactNode; className?: string }) {
  return (
    <span className={`inline-block rounded-full px-2 py-0.5 text-xs text-purple ${TONES[tone]} ${className}`}>
      {children}
    </span>
  )
}
