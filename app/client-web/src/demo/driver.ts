/**
 * The API the tour (`tour.ts`) is written in: go to a page, point at an
 * element and say something, click it, wait for something to appear.
 *
 * It drives the page as a visitor would. A click is a DOM event on the element,
 * as the e2e specs dispatch them, and a command is the same POST the page's own
 * controls send. Every call stops, with the round's abort reason, as soon as
 * the round is aborted (a visitor touched the page, or another page took the
 * demo over).
 *
 * The events it dispatches are not trusted (`isTrusted` is false), which is how
 * the runner tells them from a visitor's.
 */

import { postCommand } from '@/lib/commands'

import { demoHref } from './demoParam'
import { resolve, type Side, type Stage, type Target } from './stage'
import type { Targets } from './targets'

/** How long the cursor takes to reach what it clicks; `Overlay` animates it. */
export const CURSOR_MS = 700

/** An element matching `selector` whose text contains `text` (or matches it). */
export function find(selector: string, text?: string | RegExp): () => Element | null {
  return () => {
    for (const element of document.querySelectorAll(selector)) {
      if (text === undefined) return element
      const content = element.textContent?.trim() ?? ''
      if (typeof text === 'string' ? content.includes(text) : text.test(content)) return element
    }
    return null
  }
}

/** A selector for `[data-testid="<id>"]`, whatever the id holds. */
export function testId(id: string): string {
  return `[data-testid="${id.replace(/["\\]/g, '\\$&')}"]`
}

/** Wait `ms`, or stop with the abort reason. */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((done, fail) => {
    if (signal.aborted) {
      fail(signal.reason)
      return
    }
    const stop = () => {
      clearTimeout(timer)
      fail(signal.reason)
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', stop)
      done()
    }, ms)
    signal.addEventListener('abort', stop, { once: true })
  })
}

/** Long enough to read `text`. */
function readingTime(text: string): number {
  return Math.min(12_000, Math.max(3_500, 1_500 + text.length * 55))
}

function shown(element: Element): boolean {
  const { width, height } = element.getBoundingClientRect()
  return width > 0 || height > 0
}

function describe(target: Target): string {
  return typeof target === 'string' ? target : 'the element the step looks for'
}

export type SayOptions = { title?: string; ms?: number; side?: Side }

export type Demo = ReturnType<typeof makeDemo>

export function makeDemo({
  signal,
  stage,
  navigate,
  targets,
}: {
  signal: AbortSignal
  stage: Stage
  navigate: (to: string) => void
  /** What to operate on the loaded grid; `null` for a grid the tour does not know. */
  targets: Targets | null
}) {
  const wait = (ms: number) => sleep(ms, signal)

  /** The element `target` names, once it is on the page; an error after `timeout` ms. */
  async function waitFor(target: Target, { timeout = 15_000 } = {}): Promise<Element> {
    const deadline = performance.now() + timeout
    for (;;) {
      signal.throwIfAborted()
      const element = resolve(target)
      if (element && shown(element)) return element
      if (performance.now() > deadline) {
        throw new Error(`demo: ${describe(target)} did not appear within ${timeout / 1000} s`)
      }
      await wait(200)
    }
  }

  return {
    signal,
    targets,
    sleep: wait,
    waitFor,
    /** POST a command, as the page's controls do: typed against the contract. */
    post: postCommand,

    /** Go to `path`, keeping the demo in the url. */
    async goto(path: string): Promise<void> {
      navigate(demoHref(path))
      await wait(800)
    },

    /** The heading of the bar at the bottom, until the next chapter. */
    chapter(title: string): void {
      stage.set({ chapter: title, caption: null })
    },

    /** Point at `target` and say `text` beside it, for as long as it takes to read;
     *  with no target, say it in the bar at the bottom. */
    async say(target: Target | null, text: string, { title, ms, side }: SayOptions = {}): Promise<void> {
      const duration = ms ?? readingTime(text)
      if (target === null) {
        stage.set({ caption: text })
        try {
          await wait(duration)
        } finally {
          stage.set({ caption: null })
        }
        return
      }
      const element = await waitFor(target)
      element.scrollIntoView({ block: 'nearest', inline: 'nearest' })
      const box = element.getBoundingClientRect()
      const inside = box.width > window.innerWidth / 2 && box.height > window.innerHeight * 0.4
      stage.set({ callout: { target, title, text, side, inside } })
      try {
        await wait(duration)
      } finally {
        stage.set({ callout: null })
      }
    },

    /** Move the cursor to `target` and click it. */
    async click(target: Target): Promise<void> {
      const element = await waitFor(target)
      element.scrollIntoView({ block: 'nearest', inline: 'nearest' })
      const box = element.getBoundingClientRect()
      const x = box.left + box.width / 2
      const y = box.top + box.height / 2
      stage.set({ cursor: { x, y, pressed: false } })
      await wait(CURSOR_MS)
      stage.set({ cursor: { x, y, pressed: true } })
      if (element instanceof HTMLElement) {
        element.click() // a button, a row, a label: what React and the browser expect
      } else {
        // An SVG shape on the Leaflet map: Leaflet finds the layer from the
        // event's target, and its position from the coordinates.
        element.dispatchEvent(
          new MouseEvent('click', { bubbles: true, cancelable: true, view: window, clientX: x, clientY: y }),
        )
      }
      await wait(250)
      stage.set({ cursor: { x, y, pressed: false } })
    },
  }
}
