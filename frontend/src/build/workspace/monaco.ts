/**
 * Monaco from the local package (no CDN): base editor API, the SQL language, and its one worker.
 * Imported only by the lazily loaded SqlEditor.
 */
import { loader, type Monaco } from '@monaco-editor/react'
import * as monaco from 'monaco-editor/editor/editor.api'
import 'monaco-editor/languages/definitions/sql/register'
import EditorWorker from 'monaco-editor/editor/editor.worker?worker'

self.MonacoEnvironment = { getWorker: () => new EditorWorker() }
loader.config({ monaco })

export const DAYLIGHT_THEME = 'daylight'

/** Brand colours come from the theme's CSS variables, so no colour literal lives here. */
function token(name: string): string {
  return getComputedStyle(document.documentElement).getPropertyValue(`--color-${name}`).trim()
}

export function defineDaylightTheme(m: Monaco) {
  const ink = token('purple')
  m.editor.defineTheme(DAYLIGHT_THEME, {
    base: 'vs',
    inherit: true,
    // Everything in ink purple (never black); keywords bold, comments italic — all AA on white.
    rules: [
      { token: '', foreground: ink.replace('#', '') },
      { token: 'keyword', foreground: ink.replace('#', ''), fontStyle: 'bold' },
      { token: 'comment', foreground: ink.replace('#', ''), fontStyle: 'italic' },
    ],
    colors: {
      'editor.background': token('white'),
      'editor.foreground': ink,
      'editorLineNumber.foreground': token('grey'),
      'editor.selectionBackground': token('light-blue'),
    },
  })
}
