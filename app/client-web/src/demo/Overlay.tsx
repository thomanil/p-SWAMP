import { useEffect, useMemo, useRef, useSyncExternalStore, type ReactNode } from 'react'
import { Popover } from 'radix-ui'

import { CURSOR_MS } from './driver'
import { resolve, type Callout as CalloutStep, type Cursor as CursorState, type Stage, type Target } from './stage'

/**
 * What the demo draws over the page: a callout beside the element a step
 * points at, with a ring around that element, the chapter and caption at the
 * bottom, the cursor, and the runner's notice (`notice`).
 *
 * None of it takes a pointer event (`pointer-events-none`), so a visitor's
 * click reaches the page underneath, which is what pauses the demo.
 */
export function Overlay({ stage, notice }: { stage: Stage; notice: ReactNode }) {
  const state = useSyncExternalStore(stage.subscribe, stage.get)
  return (
    <>
      {state.callout && <Callout key={calloutKey(state.callout)} step={state.callout} />}
      {state.cursor && <Cursor cursor={state.cursor} />}
      {(state.chapter || state.caption) && (
        <CaptionBar chapter={state.chapter} caption={state.caption} />
      )}
      {notice}
    </>
  )
}

/** Above Leaflet's panes and controls (up to 1000) and the page's popups. */
const LAYER = 'z-[2000]'

function calloutKey(step: CalloutStep): string {
  return `${typeof step.target === 'string' ? step.target : 'fn'}:${step.text}`
}

/** What Radix places the callout against, asked for its box on every frame
 *  (updatePositionStrategy="always"). The element is looked up each time, and
 *  its last box kept for a frame in which the page is replacing it. Inside a
 *  large element, the callout hangs from a point near the top of it. */
class Anchor {
  private last = new DOMRect()
  private readonly target: Target
  private readonly inside: boolean

  constructor(target: Target, inside: boolean) {
    this.target = target
    this.inside = inside
  }

  /** The element's own box, for the ring. */
  box(): DOMRect {
    const element = resolve(this.target)
    if (element) this.last = element.getBoundingClientRect()
    return this.last
  }

  getBoundingClientRect(): DOMRect {
    const box = this.box()
    return this.inside ? new DOMRect(box.left + box.width / 2, box.top + 40, 0, 0) : box
  }
}

/** The callout and its ring, both following the element as the page moves it. */
function Callout({ step }: { step: CalloutStep }) {
  const ring = useRef<HTMLDivElement>(null)
  const anchor = useMemo(() => ({ current: new Anchor(step.target, step.inside ?? false) }), [step.target, step.inside])

  useEffect(() => {
    let frame = 0
    const follow = () => {
      const box = anchor.current.box()
      const style = ring.current?.style
      if (style) {
        style.transform = `translate(${box.left - 6}px, ${box.top - 6}px)`
        style.width = `${box.width + 12}px`
        style.height = `${box.height + 12}px`
      }
      frame = requestAnimationFrame(follow)
    }
    follow()
    return () => cancelAnimationFrame(frame)
  }, [anchor])

  return (
    <>
      <div
        ref={ring}
        className={`pointer-events-none fixed top-0 left-0 ${LAYER} animate-pulse rounded-lg ring-4 ring-amber-400/80`}
      />
      <Popover.Root open>
        <Popover.Anchor virtualRef={anchor} />
        <Popover.Portal>
          <Popover.Content
            side={step.inside ? 'bottom' : (step.side ?? 'bottom')}
            sideOffset={14}
            collisionPadding={16}
            updatePositionStrategy="always"
            onOpenAutoFocus={(event) => event.preventDefault()}
            onCloseAutoFocus={(event) => event.preventDefault()}
            onInteractOutside={(event) => event.preventDefault()}
            onEscapeKeyDown={(event) => event.preventDefault()}
            className={`pointer-events-none ${LAYER} max-w-80 rounded-lg border border-amber-400/70 bg-zinc-900/95 px-4 py-3 text-sm leading-snug text-zinc-50 shadow-2xl`}
          >
            {step.title && (
              <div className="mb-1 text-xs font-semibold tracking-wide text-amber-300 uppercase">
                {step.title}
              </div>
            )}
            {step.text}
            <Popover.Arrow className="fill-amber-400/70" width={14} height={7} />
          </Popover.Content>
        </Popover.Portal>
      </Popover.Root>
    </>
  )
}

function CaptionBar({ chapter, caption }: { chapter: string | null; caption: string | null }) {
  return (
    <div
      className={`pointer-events-none fixed inset-x-0 bottom-6 ${LAYER} flex justify-center px-4`}
      aria-live="polite"
    >
      <div className="max-w-2xl rounded-xl border border-white/10 bg-zinc-900/90 px-5 py-3 text-zinc-50 shadow-2xl backdrop-blur-sm">
        {chapter && (
          <div className="text-xs font-semibold tracking-wide text-amber-300 uppercase">{chapter}</div>
        )}
        {caption && <div className="mt-1 text-base leading-snug">{caption}</div>}
        <div className="mt-1.5 text-[11px] text-zinc-400">Demo · touch the page to explore it yourself</div>
      </div>
    </div>
  )
}

function Cursor({ cursor }: { cursor: CursorState }) {
  return (
    <div
      className={`pointer-events-none fixed top-0 left-0 ${LAYER}`}
      style={{
        transform: `translate(${cursor.x}px, ${cursor.y}px)`,
        transition: `transform ${CURSOR_MS - 100}ms cubic-bezier(0.4, 0, 0.2, 1)`,
      }}
    >
      <span
        className={`absolute -top-4 -left-4 size-8 rounded-full bg-amber-400/40 transition-transform duration-200 ${
          cursor.pressed ? 'scale-100' : 'scale-0'
        }`}
      />
      <svg width="22" height="22" viewBox="0 0 24 24" className="drop-shadow-md" aria-hidden>
        <path d="M3 2 L3 19 L8 14.5 L11.5 22 L14.5 20.5 L11 13.5 L18 13.5 Z" fill="white" stroke="black" strokeWidth="1.5" />
      </svg>
    </div>
  )
}
