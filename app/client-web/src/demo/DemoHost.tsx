import { lazy, Suspense, type ReactNode } from 'react'

import { readDemo } from './demoParam'

/** Whether this page load plays the demo, read once. */
const DEMO_ON = readDemo(window.location.search)

// Only a page opened with ?demo=1 fetches the demo's code.
const DemoRunner = lazy(() => import('./DemoRunner'))

/**
 * Where the self-running demo hooks into the app: around the routes, inside
 * the router. Without `?demo=1` it is the routes and nothing else.
 */
export function DemoHost({ children }: { children: ReactNode }) {
  if (!DEMO_ON) return children
  return (
    <Suspense fallback={children}>
      <DemoRunner>{children}</DemoRunner>
    </Suspense>
  )
}
