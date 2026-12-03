import { useState } from 'react'
import { useConnections } from '../api/connections'
import { useProviders, type ProviderInfo } from '../api/providers'
import { Composer } from './Composer'
import { ConversationHeader } from './ConversationHeader'
import { Timeline } from './Timeline'
import { useBuild } from './useBuild'
import { useThreadsApi } from './ThreadsApiContext'
import { Workspace } from './workspace/Workspace'

const NO_PROVIDER = 'Configure an LLM provider in the backend .env, then reload.'
const NO_CONNECTION = 'Add a data source first.'

/** Build screen: conversation (left) and workspace (right); one column below 1024 px. */
export function BuildScreen() {
  const { api, mock } = useThreadsApi()
  const providers = useProviders()
  const connections = useConnections()
  const build = useBuild(api)
  const { state } = build

  const [chosenProvider, setProvider] = useState<ProviderInfo['name'] | ''>('')
  const [chosenConnection, setConnectionId] = useState('')
  const usable = (providers.data ?? []).filter((p) => mock || p.configured)
  const provider = chosenProvider || usable[0]?.name || ''
  const connectionId = chosenConnection || connections.data?.[0]?.id || ''

  let blocker: string | null = null
  if (connections.error) blocker = connections.error.message
  else if (providers.error) blocker = providers.error.message
  else if (connections.data && connections.data.length === 0) blocker = NO_CONNECTION
  else if (providers.data && usable.length === 0) blocker = NO_PROVIDER

  const ready = Boolean(api && provider && connectionId) && blocker === null
  const working = state.status === 'working'

  function onSend(text: string) {
    if (build.started) void build.send(text)
    else if (provider) void build.start(text, provider, connectionId)
  }

  return (
    <div className="grid h-full grid-cols-1 lg:grid-cols-[minmax(0,0.95fr)_minmax(0,1.25fr)]">
      <section aria-label="Build conversation" className="flex min-h-0 flex-col bg-white">
        <ConversationHeader
          title={state.artifacts.spec?.goal ?? 'New pipeline'}
          started={build.started}
          mock={mock}
          pickers={{
            providers: providers.data,
            connections: connections.data,
            provider,
            connectionId,
            setProvider,
            setConnectionId,
          }}
          blocker={blocker}
        />
        <Timeline items={state.timeline} findings={state.artifacts.review?.findings} onDecide={build.decide} />
        <Composer
          placeholder={build.started ? 'Ask about this pipeline' : 'Describe the pipeline you need'}
          disabled={working || (!build.started && !ready)}
          onSend={onSend}
        />
      </section>
      <Workspace
        state={state}
        onSelectTab={build.selectTab}
        scratchSchema={connections.data?.find((c) => c.id === connectionId)?.config.scratch_schema ?? 'scratch'}
      />
    </div>
  )
}
