/**
 * Whether this page load plays the demo: `/?demo=1` (or a bare `?demo`).
 *
 * Read once, when the page loads. The tour keeps the parameter in every url it
 * goes to (`demoHref`), so a reload carries on; a url without it is an ordinary
 * page. Pure, so it is unit tested on its own (`demoParam.test.ts`).
 */

const PARAM = 'demo'
const OFF = new Set(['0', 'off', 'false', 'no'])

/** Whether `search` (a url's `?…`) asks for the demo. */
export function readDemo(search: string): boolean {
  const value = new URLSearchParams(search).get(PARAM)
  return value !== null && !OFF.has(value.trim().toLowerCase())
}

/** `path` (with any query of its own) with `demo=1` added. */
export function demoHref(path: string): string {
  const [pathname, query = ''] = path.split('?', 2)
  const params = new URLSearchParams(query)
  params.set(PARAM, '1')
  return `${pathname}?${params.toString()}`
}
