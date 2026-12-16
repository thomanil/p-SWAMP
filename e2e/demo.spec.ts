import { test, expect, type Page } from '@playwright/test'

// The self-running demo (`/?demo=1`): a round is prepared on the server (the
// grid reset, the history cleared), then the tour plays in the page. It drives
// the shared grid, so it runs alone, and the grid is put back afterwards.
test.describe.configure({ mode: 'serial' })

/** A client id for the commands this spec sends itself. */
const SPEC_CLIENT = '990101'

/** The tour's first words, once its round may begin. */
const FIRST_CAPTION = 'p-SWAMP monitors a power grid as it runs'

async function playDemo(page: Page) {
    await page.goto('/?demo=1')
    await expect(page.getByText('Preparing the demo…')).toBeVisible()
    // The server waits at least ten seconds for the grid to settle after its reset.
    await expect(page.getByText(FIRST_CAPTION)).toBeVisible({ timeout: 120_000 })
}

test.describe('Demo', () => {
    test.afterAll(async ({ request }) => {
        await request.post(`/api/cim-graph/reset?client_id=${SPEC_CLIENT}`)
    })

    test('plays from a cleared grid, pauses on a click, and the latest page drives it', async ({ browser }) => {
        test.setTimeout(300_000)
        const first = await (await browser.newContext()).newPage()
        await playDemo(first)
        await expect(first.getByRole('region', { name: 'Alarms' })).toContainText('No alarms raised.')
        await expect(first).toHaveURL(/[?&]demo=1/)

        // A second page takes the demo over; the first stops, and says so.
        const second = await (await browser.newContext()).newPage()
        await playDemo(second)
        await expect(first.getByTestId('demo-notice')).toHaveText(/played by another window/)

        // A visitor's click pauses it.
        await second.mouse.click(400, 400)
        await expect(second.getByTestId('demo-notice')).toHaveText(/Demo paused/)
        await expect(second.getByText(FIRST_CAPTION)).toHaveCount(0)

        await first.context().close()
        await second.context().close()
    })

    test('without the parameter, a page is an ordinary page', async ({ page }) => {
        await page.goto('/')
        await expect(page.getByRole('region', { name: 'Grid view' })).toBeVisible()
        await expect(page.getByText('Preparing the demo…')).toHaveCount(0)
        await expect(page.getByText(FIRST_CAPTION)).toHaveCount(0)
    })
})
