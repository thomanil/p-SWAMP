/**
 * What the demo shows over the page: the chapter and caption at the bottom, a
 * callout beside one element, and its cursor. The driver (`driver.ts`) writes
 * it; `Overlay` renders it.
 *
 * A store outside React, read with `useSyncExternalStore`, so that the tour, an
 * async function, can change what is shown without being a component.
 */

export type Side = 'top' | 'right' | 'bottom' | 'left'

/** What a step points at: a CSS selector, or a function that finds the element
 *  (`find` in driver.ts). Looked up again on every frame a callout is shown,
 *  since a page may replace the element under it. */
export type Target = string | (() => Element | null)

export type Callout = {
  target: Target
  title?: string
  text: string
  side?: Side
  /** Shown inside the top of the element rather than beside it: for one that
   *  fills most of the window (the grid view, the map). */
  inside?: boolean
}

export type Cursor = { x: number; y: number; pressed: boolean }

export type StageState = {
  chapter: string | null
  caption: string | null
  callout: Callout | null
  cursor: Cursor | null
}

const EMPTY: StageState = { chapter: null, caption: null, callout: null, cursor: null }

export class Stage {
  private state: StageState = EMPTY
  private readonly listeners = new Set<() => void>()

  get = (): StageState => this.state

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  set(patch: Partial<StageState>): void {
    this.state = { ...this.state, ...patch }
    for (const listener of this.listeners) listener()
  }

  clear(): void {
    this.set(EMPTY)
  }
}

/** The element `target` names now, if any. */
export function resolve(target: Target): Element | null {
  return typeof target === 'function' ? target() : document.querySelector(target)
}
