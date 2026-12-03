import { createContext, useContext, useEffect, useState, type ReactNode } from 'react'
import { MOCK_MODE, getThreadsApi, type ThreadsApi } from './threadsApi'

interface ThreadsApiValue {
  /** null while the transport module is loading */
  api: ThreadsApi | null
  /** true when the build conversation is simulated */
  mock: boolean
}

const Context = createContext<ThreadsApiValue>({ api: null, mock: MOCK_MODE })

/** Supplies the build transport. Tests pass `api`/`mock`; the app lets it load the configured one. */
export function ThreadsApiProvider({ api, mock, children }: { api?: ThreadsApi; mock?: boolean; children: ReactNode }) {
  const [loaded, setLoaded] = useState<ThreadsApi | null>(null)
  useEffect(() => {
    if (api) return
    let cancelled = false
    void getThreadsApi().then((a) => {
      if (!cancelled) setLoaded(a)
    })
    return () => {
      cancelled = true
    }
  }, [api])
  return <Context.Provider value={{ api: api ?? loaded, mock: mock ?? MOCK_MODE }}>{children}</Context.Provider>
}

export function useThreadsApi(): ThreadsApiValue {
  return useContext(Context)
}
