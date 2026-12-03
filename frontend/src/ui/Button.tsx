import type { ButtonHTMLAttributes } from 'react'

type Variant = 'primary' | 'ghost' | 'quiet'

const VARIANTS: Record<Variant, string> = {
  primary: 'bg-purple text-white hover:bg-purple/90',
  ghost: 'bg-transparent text-purple ring-[1.5px] ring-inset ring-purple hover:bg-purple/5',
  quiet: 'bg-transparent text-purple hover:bg-light-grey/60',
}

/** Graphik Compact button; press feedback is the only motion and respects reduced motion. */
export function Button({
  variant = 'primary',
  className = '',
  type = 'button',
  ...props
}: ButtonHTMLAttributes<HTMLButtonElement> & { variant?: Variant }) {
  return (
    <button
      type={type}
      className={`rounded-lg px-3 py-1.5 font-display text-[13px] font-medium transition-[background-color,transform] duration-[var(--ease-ui)] active:scale-[.97] disabled:cursor-not-allowed disabled:opacity-50 ${VARIANTS[variant]} ${className}`}
      {...props}
    />
  )
}
