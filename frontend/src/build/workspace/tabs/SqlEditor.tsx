import Editor from '@monaco-editor/react'
import { DAYLIGHT_THEME, defineDaylightTheme } from '../monaco'

/** Read-only SQL viewer (Monaco, loaded from the local package; no CDN). */
export default function SqlEditor({ value }: { value: string }) {
  return (
    <Editor
      value={value}
      language="sql"
      theme={DAYLIGHT_THEME}
      beforeMount={defineDaylightTheme}
      height="100%"
      options={{
        readOnly: true,
        domReadOnly: true,
        minimap: { enabled: false },
        scrollBeyondLastLine: false,
        fontSize: 13,
        fontFamily: 'var(--font-mono)',
        wordWrap: 'on',
        lineNumbersMinChars: 3,
        renderLineHighlight: 'none',
      }}
    />
  )
}
