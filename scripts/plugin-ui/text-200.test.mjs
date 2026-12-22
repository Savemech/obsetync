// Lightweight synthetic check: node scripts/plugin-ui/text-200.test.mjs <playwright-core-dir>
// Text sizes are doubled from computed CSS values; this is not native iOS text scaling.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { buildFixture, installFixtureRoutes } from "./host.mjs";

const [playwright] = process.argv.slice(2);
assert(playwright && isAbsolute(playwright), "expected absolute Playwright Core directory");
const { chromium } = createRequire(import.meta.url)(playwright);
const states = ["onboarding", "normal", "local-check-running", "interrupted-move", "scan-review", "first-sync-conflict", "rollback", "activity", "first-note", "history", "incoming-files"];
const actions = { onboarding: "Connect", normal: "Open activity", "local-check-running": "Open activity", "interrupted-move": "Open activity", "scan-review": "Next",
    "first-sync-conflict": "Cancel", rollback: "Cancel", activity: "Find deleted files", "first-note": "Find deleted files", history: "Search recent revisions", "incoming-files": "Search" };
const fixture = await buildFixture();
const screenshots = await mkdtemp(join(tmpdir(), "obsetync-incoming-ui-"));
const browser = await chromium.launch({ headless: true });
try {
    const context = await browser.newContext({ viewport: { width: 320, height: 844 }, serviceWorkers: "block" });
    const network = await installFixtureRoutes(context, fixture, states);
    const page = await context.newPage();
    for (const state of states) for (const theme of state === "incoming-files" ? ["light", "dark"] : ["light"]) {
        await page.goto(`http://fixture.invalid/${state}.html?theme=${theme}`, { waitUntil: "domcontentloaded" });
        await page.waitForFunction(() => document.documentElement.dataset.fixtureReady || document.documentElement.dataset.fixtureError);
        assert.equal(await page.locator("html").getAttribute("data-fixture-error"), null);
        if (state === "history") await page.locator(".obsetync-history-preview").first().waitFor();
        if (state === "incoming-files") await page.locator(".obsetync-incoming-row").first().waitFor();
        if (state === "local-check-running") await page.getByRole("checkbox", { name: "Show sync details" }).check();
        await page.evaluate(() => {
            const nodes = [...document.querySelectorAll("body *")];
            const sizes = nodes.map(node => parseFloat(getComputedStyle(node).fontSize));
            nodes.forEach((node, i) => { if (sizes[i]) node.style.setProperty("font-size", `${sizes[i] * 2}px`, "important"); });
        });
        const geometry = await page.evaluate(() => ({ client: document.documentElement.clientWidth, scroll: document.documentElement.scrollWidth }));
        assert(geometry.scroll <= geometry.client + 1, `${state}: horizontal document overflow`);
        if (state === "local-check-running") {
            const panel = page.locator(".obsetync-sync-progress");
            assert.match(await panel.innerText(), /Hash workers/);
            assert(await panel.evaluate(el => el.scrollWidth <= el.clientWidth + 1), "progress overflow");
            const box = await panel.locator("label").boundingBox();
            assert(box && box.height >= 44 && box.x >= -1 && box.x + box.width <= 321, "details tap target");
        }
        // The synthetic host owns the outer heading. Check plugin modal headings
        // without assigning a missing host title to the plugin.
        const levels = await page.locator(".obsetync-modal h1, .obsetync-modal h2, .obsetync-modal h3, .obsetync-modal h4, .obsetync-modal h5, .obsetync-modal h6")
            .evaluateAll(nodes => nodes.filter(node => node.textContent.trim()).map(node => Number(node.tagName[1])));
        assert(levels.every((level, index) => index === 0 || level <= levels[index - 1] + 1), `${state}: skipped modal heading level`);
        if (state === "incoming-files") {
            const rows = page.locator(".obsetync-incoming-row");
            assert(await rows.count() > 0);
            assert(await rows.evaluateAll(nodes => nodes.every(node => {
                const r = node.getBoundingClientRect();
                return r.width >= 44 && r.height >= 44 && r.x >= -1 && r.right <= innerWidth + 1;
            })), `${state} ${theme}: row target outside viewport`);
            await page.screenshot({ path: join(screenshots, `incoming-320-200-${theme}.png`), fullPage: true });
        }
        if (state === "onboarding") await page.locator('input[type="password"]').first().fill("TEST-CODE");
        const action = page.getByRole("button", { name: actions[state], exact: true }).first();
        await action.scrollIntoViewIfNeeded();
        const bounds = await action.boundingBox();
        assert(bounds && bounds.x >= -1 && bounds.x + bounds.width <= 321, `${state}: action outside viewport`);
        await action.click({ timeout: 5000 });
        if (state === "onboarding") assert.deepEqual(await page.evaluate(() => window.__fixtureEvents), ["connect"]);
        if (state === "scan-review") assert.match(await page.locator('[role="status"]').first().textContent(), /26–50/);
        if (state === "first-sync-conflict") assert.equal(await page.getByLabel("This device version").count(), 0);
    }
    assert.equal(network.blocked, 0);
    await context.close();
    console.log(`320px / 200% text: ${states.length} synthetic plugin states passed; incoming screenshots: ${screenshots}`);
} finally { await browser.close(); }
