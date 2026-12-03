import { Navigate, Route, Routes } from 'react-router'
import { EmptyScreen } from './EmptyScreen'
import { BuildScreen } from '../build/BuildScreen'
import { ThreadsApiProvider } from '../build/ThreadsApiContext'
import { SourcesScreen } from '../sources/SourcesScreen'
import { Rail } from './Rail'

/** Rail + routed screen. Router and query providers come from the caller (App or tests). */
export function AppShell() {
  return (
    <div className="grid h-full grid-cols-[56px_minmax(0,1fr)]">
      <Rail />
      <main className="min-h-0 min-w-0 overflow-auto">
        <Routes>
          <Route path="/" element={<Navigate to="/build" replace />} />
          <Route
            path="/build"
            element={
              <ThreadsApiProvider>
                <BuildScreen />
              </ThreadsApiProvider>
            }
          />
          <Route path="/sources" element={<SourcesScreen />} />
          <Route
            path="/pipelines"
            element={<EmptyScreen title="Pipelines" body="Pipelines arrive with scheduling and monitoring." />}
          />
          <Route path="/runs" element={<EmptyScreen title="Runs" body="Runs arrive with scheduling and monitoring." />} />
          <Route
            path="/settings"
            element={<EmptyScreen title="Settings" body="Settings arrive with alerts and defaults." />}
          />
          <Route path="*" element={<Navigate to="/build" replace />} />
        </Routes>
      </main>
    </div>
  )
}
