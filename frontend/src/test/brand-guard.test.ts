// Spec §7.1/§7.3: brand tokens are the only theme values; ink is purple, never pure black.
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join, relative } from 'node:path'
import { expect, test } from 'vitest'

const SRC = join(__dirname, '..')
const THEME = join(SRC, 'styles', 'theme.css')

function sourceFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name)
    if (statSync(path).isDirectory()) return sourceFiles(path)
    return /\.(ts|tsx|css)$/.test(name) && !name.endsWith('.test.ts') ? [path] : []
  })
}

function filesMatching(pattern: RegExp, except: string[] = []): string[] {
  return sourceFiles(SRC)
    .filter((f) => !except.includes(f) && pattern.test(readFileSync(f, 'utf8')))
    .map((f) => relative(SRC, f))
}

function themeColourTokens(): Record<string, string> {
  const css = readFileSync(THEME, 'utf8')
  return Object.fromEntries([...css.matchAll(/--color-([a-z-]+):\s*(#[0-9A-Fa-f]{6})\s*;/g)].map((m) => [m[1], m[2]]))
}

test('no colour literals outside theme.css', () => {
  expect(filesMatching(/#[0-9a-fA-F]{3,8}\b/, [THEME])).toEqual([])
})

test('no pure black or Tailwind default palette', () => {
  expect(
    filesMatching(/\b(text|bg|border|ring|fill|stroke)-(black|gray|slate|zinc|neutral|stone|red|green|blue-\d)/),
  ).toEqual([])
})

test('theme defines exactly the brand colours', () => {
  expect(themeColourTokens()).toEqual({
    purple: '#220047',
    peach: '#FFA497',
    'light-mint': '#B3EEE1',
    mint: '#2ECDAA',
    'light-pink': '#FFC5CF',
    pink: '#FB5B66',
    'light-blue': '#C9DEF4',
    blue: '#478BDB',
    'light-brown': '#EBE3D6',
    'light-grey': '#E4EAEA',
    grey: '#7C8795',
    white: '#FFFFFF',
  })
})

test('theme resets the default Tailwind palette', () => {
  expect(readFileSync(THEME, 'utf8')).toMatch(/--color-\*:\s*initial;/)
})
