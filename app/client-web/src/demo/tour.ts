/**
 * The demo's script: one round, from the state `POST /api/demo/start` leaves
 * the grid in (as loaded, no alarms) and a freshly mounted page at `/`.
 *
 * Written in the driver's API (`driver.ts`): `say` points at an element and
 * explains it, `click` operates the page as a visitor would. Elements are found
 * by what the page already labels them with, the docks by their titles
 * (`<section aria-label>`) and the grid page's map by its `data-testid`s, the
 * same hooks the e2e specs use. Change the story here; what it operates on the
 * grid is in `targets.ts`.
 *
 * The round ends with the grid split. The next round's start puts it back
 * (reconnecting two islands that have drifted apart is not a step to script).
 */

import { find, testId, type Demo } from './driver'

const dock = (title: string) => `section[aria-label="${title}"]`
const GRID_VIEW = dock('Grid view')
const MAP = '[aria-label="The grid on its geographic layout"]'
const DETAILS = testId('detail-panel')

export async function tour(d: Demo): Promise<void> {
  // --- the monitor -----------------------------------------------------------
  d.chapter('p-SWAMP · the live grid monitor')
  await d.goto('/')
  await d.waitFor(dock('Status'))
  await d.say(
    null,
    'p-SWAMP monitors a power grid as it runs. Here the grid is a live simulation, measured 50 times a second, and everyone watching sees the same grid.',
  )
  await d.say(GRID_VIEW, 'Every substation and line of the grid, each raised by how far its frequency is from 50 Hz.', {
    title: 'Grid view',
    side: 'right',
  })
  await d.say(dock('Frequency'), 'Each station’s frequency over the last thirty seconds, from its phasor measurement unit.', {
    title: 'Frequency',
    side: 'left',
  })
  await d.say(dock('Status'), 'The analysis modules running over the measurements, and what each one says right now.', {
    title: 'Status',
    side: 'left',
  })
  await d.say(dock('Alarms'), 'What the modules raise when something is wrong. Empty: the grid is healthy.', {
    title: 'Alarms',
    side: 'left',
  })
  await d.click(find(`${GRID_VIEW} button[aria-pressed]`, /^2d$/i))
  await d.say(GRID_VIEW, 'The same grid, seen from above.', { side: 'right', ms: 3_500 })
  await d.click(find(`${GRID_VIEW} button[aria-pressed]`, /^3d$/i))

  const targets = d.targets
  if (!targets) {
    await d.say(null, 'This grid has no scripted disturbance, so the tour ends here and starts over.')
    return
  }

  // --- splitting the grid ----------------------------------------------------
  d.chapter(`Splitting ${targets.island} off the grid`)
  await d.goto('/cim-graph')
  await d.say(
    MAP,
    'The grid as the CIM graph describes it, on its map. Breakers and lines are operated here, and the simulation follows.',
    { title: 'The grid', side: 'right' },
  )
  for (const [k, line] of targets.lines.entries()) {
    const element = testId(`line-${line.name}`)
    await d.click(element)
    if (k === 0) {
      await d.say(DETAILS, `${line.name}: what the graph knows of it, and its live values.`, { side: 'left' })
    }
    await d.click(find(`${DETAILS} button`, 'Take out of service'))
    await d.waitFor(`${element}[data-out="true"]`, { timeout: 20_000 })
    await d.say(element, `${line.name} is out of service.`, { side: 'top', ms: 3_000 })
  }
  await d.say(
    testId('chart-f'),
    `${targets.island} now runs on its own, and its frequency drifts away from the rest of the grid.`,
    { title: 'Frequency', side: 'top' },
  )

  // --- the alarm -------------------------------------------------------------
  d.chapter('The islanding alarm')
  await d.goto('/')
  await d.say(null, 'Back on the monitor, the islanding detector compares the stations’ frequencies over ten seconds …')
  const alarm = find(`${dock('Alarms')} tbody tr`, 'islanding-detection')
  await d.waitFor(alarm, { timeout: 60_000 })
  await d.say(alarm, '… and raises an alarm: the grid has split in two.', { title: 'Alarm', side: 'left' })
  await d.click(alarm)
  await d.waitFor(dock('Alarm details'))
  await d.say(dock('Islands'), 'The islanding dashboard: each island, its stations and its frequency.', { side: 'top' })
  await d.say(GRID_VIEW, 'On the map, each island has its colour.', { side: 'right' })
  // The heat map shows most once an island's frequency has drifted from the rest.
  await d.click(find(`${GRID_VIEW} button`, 'Layers'))
  await d.click(find(`${GRID_VIEW} label`, 'Frequency heat map'))
  await d.click(find(`${GRID_VIEW} button`, 'Layers'))
  await d.say(
    GRID_VIEW,
    `Every station’s frequency spread over the map as a heat map: ${targets.island} stands out, apart from the rest of the grid.`,
    { title: 'Heat map', side: 'right' },
  )
  await d.say(dock('Alarm details'), 'The alarm itself. Acknowledging it does so for everyone watching.', {
    side: 'left',
  })
  await d.click(find(`${dock('Alarm details')} button`, 'Acknowledge'))
  await d.sleep(1_500)

  // --- oscillations ----------------------------------------------------------
  d.chapter('Oscillations')
  await d.goto('/oscillations')
  await d.say(
    dock('Oscillations'),
    'The grid’s electromechanical modes, estimated from the same measurements, with how well damped each one is.',
    { side: 'top' },
  )
  await d.say(
    dock('Frequency by coherent group'),
    'Stations that swing together are grouped, and coloured alike here and on the map.',
    { side: 'top' },
  )

  d.chapter('That was one round')
  await d.say(null, 'The grid is now put back as it was, and the demo starts again.', { ms: 5_000 })
}
