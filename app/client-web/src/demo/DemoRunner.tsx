import { Fragment, useEffect, useRef, useState, type ReactNode } from 'react'
import { useNavigate } from 'react-router'

import type { Wire } from '@/api/wire'
import { useServerSocket } from '@/hooks/useServerSocket'
import { CommandError, postCommand } from '@/lib/commands'
import { CIM_GRAPH_API_PATH, DEMO_API_PATH, DEMO_WS_PATH, resolveApiUrl } from '@/lib/servers'
import { forgetPlacement } from '@/pages/grid-monitor/dashboardPlacement'
import { forgetView } from '@/pages/grid-monitor/grid-view/savedView'

import { demoHref } from './demoParam'
import { makeDemo, sleep } from './driver'
import { Overlay } from './Overlay'
import { Stage } from './stage'
import { pickTargets } from './targets'
import { tour } from './tour'

type DemoState = Wire['DemoState']
type CimLayout = Wire['CimLayout']

/**
 * The demo's loop, around the whole page (`DemoHost`, only for `?demo=1`).
 *
 * A round:
 * 1. `POST /api/demo/start` names this page load the driver. The server resets
 *    the grid, waits for it to settle and clears the history every viewer sees,
 *    then says `ready` on the demo socket.
 * 2. The page forgets its own kept view (dashboard placement, grid camera and
 *    mode) and remounts every route (`epoch`), so it opens as on a first visit.
 * 3. The tour plays (`tour.ts`). Then the next round.
 *
 * A trusted pointer, key, wheel or touch event pauses it, and 30 seconds without
 * one starts a new round. When another page starts a round, this one hears it
 * on the socket and stops for good: the latest page load drives the demo.
 */

type RunnerPhase = 'preparing' | 'touring' | 'paused' | 'displaced' | 'restarting'

/** After this long with no input, a paused demo starts over. */
const IDLE_RESTART_MS = 30_000
/** How long a round waits for the server to say it may begin. */
const READY_TIMEOUT_MS = 180_000
/** How long a page keeps asking to start a round, while the server starts (503, 409). */
const START_TIMEOUT_MS = 180_000
const INPUTS = ['pointerdown', 'keydown', 'wheel', 'touchstart'] as const

/** A random id. Not `crypto.randomUUID`, which only a secure context has (a
 *  plain-http deployment is not one). */
function randomId(): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(12)), (byte) => byte.toString(16).padStart(2, '0')).join('')
}

/** This page load, as the server knows it. */
const DRIVER = randomId()

/** The demo socket's latest state, and whatever waits on it. */
class DemoFeed {
  latest: DemoState | null = null
  private drove = false
  private readonly listeners = new Set<() => void>()
  private readonly displaced = new Set<() => void>()

  push(state: DemoState): void {
    this.latest = state
    if (state.driver === DRIVER) {
      this.drove = true
    } else if (this.drove && state.driver !== null) {
      for (const listener of this.displaced) listener()
    }
    for (const listener of this.listeners) listener()
  }

  /** Call `listener` once another page has taken the demo over from this one. */
  onDisplaced(listener: () => void): () => void {
    this.displaced.add(listener)
    return () => {
      this.displaced.delete(listener)
    }
  }

  /** Resolve once `ready(latest)`; reject on abort or after `timeout` ms. */
  waitFor(ready: (state: DemoState) => boolean, signal: AbortSignal, timeout: number): Promise<void> {
    return new Promise((done, fail) => {
      const finish = (error?: unknown) => {
        clearTimeout(timer)
        this.listeners.delete(check)
        signal.removeEventListener('abort', abort)
        if (error === undefined) done()
        else fail(error)
      }
      const check = () => {
        if (this.latest && ready(this.latest)) finish()
      }
      const abort = () => finish(signal.reason)
      const timer = setTimeout(() => finish(new Error('demo: the server never said the round may begin')), timeout)
      this.listeners.add(check)
      signal.addEventListener('abort', abort, { once: true })
      if (signal.aborted) abort()
      else check()
    })
  }
}

/** `POST /start` for `round`, again every few seconds while the server is
 *  starting (the grid loading, 503; the simulation not yet running, 409). */
async function claim(round: string, signal: AbortSignal): Promise<void> {
  const deadline = performance.now() + START_TIMEOUT_MS
  for (;;) {
    try {
      await postCommand(`${DEMO_API_PATH}/start`, { body: { driver: DRIVER, round } })
      return
    } catch (error) {
      const starting = error instanceof CommandError ? error.status === 503 || error.status === 409 : true
      if (!starting || performance.now() > deadline) throw error
      console.info('demo: the server is not ready to start a round yet', error)
    }
    await sleep(3_000, signal)
  }
}

async function fetchLayout(signal: AbortSignal): Promise<CimLayout | null> {
  try {
    const response = await fetch(resolveApiUrl(`${CIM_GRAPH_API_PATH}/layout`), { signal })
    return response.ok ? ((await response.json()) as CimLayout) : null
  } catch (error) {
    signal.throwIfAborted()
    console.warn('demo: no grid layout; the tour skips its grid steps', error)
    return null
  }
}

export default function DemoRunner({ children }: { children: ReactNode }) {
  const [epoch, setEpoch] = useState(0)
  const [phase, setPhase] = useState<RunnerPhase>('preparing')
  const [stage] = useState(() => new Stage())
  const [feed] = useState(() => new DemoFeed())
  // react-router hands out a new navigate as the location changes; the loop
  // runs across many, and must use the current one.
  const navigate = useNavigate()
  const navigateRef = useRef(navigate)
  useEffect(() => {
    navigateRef.current = navigate
  })

  useServerSocket<DemoState>(DEMO_WS_PATH, { onMessage: (state) => feed.push(state) })

  useEffect(() => {
    let current: AbortController | null = null
    let idle: ReturnType<typeof setTimeout> | undefined
    let state: RunnerPhase = 'preparing'
    const enter = (next: RunnerPhase) => {
      state = next
      setPhase(next)
    }
    const go = (to: string) => navigateRef.current(to)

    async function round(signal: AbortSignal): Promise<void> {
      stage.clear()
      enter('preparing')
      // Each round has an id of its own, or the last round's `ready` would pass for this one's.
      const id = randomId()
      await claim(id, signal)
      await feed.waitFor((s) => s.round === id && s.phase === 'ready', signal, READY_TIMEOUT_MS)
      forgetPlacement()
      forgetView()
      setEpoch((n) => n + 1) // every route mounts afresh, reading what was just forgotten
      go(demoHref('/'))
      const layout = await fetchLayout(signal)
      await sleep(1_500, signal) // the fresh page connects its sockets
      enter('touring')
      await tour(makeDemo({ signal, stage, navigate: go, targets: layout && pickTargets(layout) }))
    }

    async function rounds(signal: AbortSignal): Promise<void> {
      for (;;) {
        try {
          await round(signal)
        } catch (error) {
          if (signal.aborted) return
          console.warn('demo: the round did not go as scripted; starting over', error)
          stage.clear()
          enter('restarting')
          try {
            await sleep(3_000, signal)
          } catch {
            return
          }
        }
      }
    }

    const begin = () => {
      current?.abort()
      current = new AbortController()
      void rounds(current.signal)
    }
    const stop = (next: RunnerPhase) => {
      current?.abort()
      current = null
      stage.clear()
      enter(next)
    }

    const onInput = (event: Event) => {
      if (!event.isTrusted || state === 'displaced') return
      if (state !== 'paused') stop('paused')
      clearTimeout(idle)
      idle = setTimeout(begin, IDLE_RESTART_MS)
    }
    const forgetDisplaced = feed.onDisplaced(() => {
      clearTimeout(idle)
      if (state !== 'displaced') stop('displaced')
    })
    for (const type of INPUTS) window.addEventListener(type, onInput, { capture: true, passive: true })
    begin()
    return () => {
      current?.abort()
      clearTimeout(idle)
      forgetDisplaced()
      for (const type of INPUTS) window.removeEventListener(type, onInput, { capture: true })
    }
  }, [stage, feed])

  return (
    <>
      <Fragment key={epoch}>{children}</Fragment>
      <Overlay stage={stage} notice={<Notice phase={phase} />} />
    </>
  )
}

function Notice({ phase }: { phase: RunnerPhase }) {
  if (phase === 'preparing') {
    return (
      <div className="pointer-events-none fixed inset-0 z-[1900] flex items-center justify-center bg-background/60 backdrop-blur-[2px]">
        <div className="max-w-md rounded-xl border bg-card px-6 py-5 text-center shadow-2xl">
          <div className="text-lg font-semibold">Preparing the demo…</div>
          <p className="mt-2 text-sm text-muted-foreground">
            The grid is put back as it was loaded and the simulation starts over. Once it has settled, the
            alarm list is cleared and the tour begins.
          </p>
        </div>
      </div>
    )
  }
  const chip = {
    paused: 'Demo paused. It starts over after 30 seconds without input (or reload the page).',
    displaced: 'The demo is now played by another window. Reload this page to take it back.',
    restarting: 'Something did not go as scripted. Starting the demo over…',
    touring: null,
  }[phase]
  if (!chip) return null
  return (
    <div className="pointer-events-none fixed inset-x-0 top-3 z-[2000] flex justify-center px-4" role="status" data-testid="demo-notice">
      <div className="rounded-full border border-amber-400/60 bg-zinc-900/90 px-4 py-1.5 text-sm text-zinc-50 shadow-lg">
        {chip}
      </div>
    </div>
  )
}
