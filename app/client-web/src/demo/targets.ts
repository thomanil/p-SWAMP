/**
 * What the tour operates, by name, for each grid it knows: the lines whose
 * opening splits a part of the grid off with generation of its own, so that
 * the islanding detector raises an alarm.
 *
 * The names are the CIM graph's (`GET /api/cim-graph/layout`), looked up when
 * a round begins, so the mRIDs are always the loaded grid's. A grid the table
 * does not know gets no grid steps: the tour says so and shows the rest.
 * Pure, so it is unit tested on its own (`targets.test.ts`).
 */

/** The part of `Wire['CimLayout']` this reads. */
export type LayoutLike = {
  branches: { mrid: string; name: string }[]
}

type GridTable = {
  /** The grid, as the tour names it. */
  grid: string
  /** The part of the grid that is split off. */
  island: string
  /** The lines that tie it to the rest, all opened to split it. */
  lines: string[]
}

/** Nordic44 is the default grid (compose and k8s leave PSWAMP_CIM_PATH empty);
 *  the sample grid is what CI and the tests load. */
export const GRIDS: readonly GridTable[] = [
  {
    grid: 'Nordic44',
    island: 'Finland',
    // Oulu's two lines to Sweden: Finland (Oulu, Helsinki and both HVDC ends)
    // then runs alone, with 7.5 GW of generation for 8 GW of load.
    lines: ['420GRUNDFOR-OULU', '420PORJUS-OULU'],
  },
  {
    grid: 'the sample grid',
    island: 'Gamma',
    // Gamma's two lines in: it has a generator of its own.
    lines: ['Alpha-Gamma 400 kV line', 'Beta-Gamma 400 kV line'],
  },
]

export type Targets = {
  grid: string
  island: string
  /** The lines to open, each with its name and mRID. */
  lines: { mrid: string; name: string }[]
}

/** The table whose every line the layout has, its names resolved; `null` for
 *  a grid none of them fits. */
export function pickTargets(layout: LayoutLike): Targets | null {
  const byName = new Map(layout.branches.map((branch) => [branch.name, branch]))
  for (const table of GRIDS) {
    const lines = table.lines.map((name) => byName.get(name))
    if (lines.every((line) => line !== undefined)) {
      return {
        grid: table.grid,
        island: table.island,
        lines: lines.map(({ mrid, name }) => ({ mrid, name })),
      }
    }
  }
  return null
}
