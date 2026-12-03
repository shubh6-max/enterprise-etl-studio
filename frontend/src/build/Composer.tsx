import { useState, type FormEvent, type KeyboardEvent } from 'react'
import { Button } from '../ui/Button'

/** Message box: Enter sends, Shift+Enter adds a line. */
export function Composer({
  placeholder,
  disabled,
  onSend,
}: {
  placeholder: string
  disabled: boolean
  onSend: (text: string) => void
}) {
  const [text, setText] = useState('')

  function submit(event?: FormEvent) {
    event?.preventDefault()
    const value = text.trim()
    if (!value || disabled) return
    setText('')
    onSend(value)
  }

  function onKeyDown(event: KeyboardEvent<HTMLTextAreaElement>) {
    if (event.key === 'Enter' && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault()
      submit()
    }
  }

  return (
    <form onSubmit={submit} className="flex items-end gap-2 border-t border-light-grey px-5 py-3">
      <textarea
        aria-label="Message"
        value={text}
        onChange={(e) => setText(e.target.value)}
        onKeyDown={onKeyDown}
        placeholder={placeholder}
        disabled={disabled}
        rows={2}
        className="min-h-11 flex-1 resize-none rounded-lg border border-light-grey px-3 py-2 placeholder:text-grey disabled:bg-light-grey/40"
      />
      <Button type="submit" disabled={disabled || !text.trim()}>
        Send
      </Button>
    </form>
  )
}
