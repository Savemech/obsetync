// Inspect incomplete axe contrast checks in the synthetic dark-theme rescan.
// Run from the repository root with the same four dependency paths as test.mjs:
// rtk proxy node scripts/plugin-ui/contrast.mjs <chromium-core> <webkit-core> <webkit-executable> <axe.min.js>
// The route is fulfilled locally, other requests are blocked; output is synthetic and written to the system temporary directory.
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { browserDependencies, buildFixture, installFixtureRoutes } from "./host.mjs";

const { chromium, webkit, webkitBinary, axePath } = browserDependencies(process.argv.slice(2));
const fixture = await buildFixture();
const output = await mkdtemp(join(tmpdir(), "obsetync-plugin-contrast-")), rows = [];
for (const [name, launcher, options] of [["chromium", chromium, { headless: true }],
    ["webkit", webkit, { headless: true, executablePath: webkitBinary }]]) {
    const browser = await launcher.launch(options);
    try {
        for (const width of [320, 390, 1280]) {
            const context = await browser.newContext({ viewport: { width, height: width === 1280 ? 800 : 844 }, colorScheme: "dark",
                serviceWorkers: "block", reducedMotion: "reduce" });
            const network = await installFixtureRoutes(context, fixture, ["scan-review"]);
            try {
                const page = await context.newPage();
                await page.goto("http://fixture.invalid/scan-review.html?theme=dark", { waitUntil: "domcontentloaded" });
                await page.waitForFunction(() => document.documentElement.dataset.fixtureReady === "true");
                await page.addScriptTag({ path: axePath });
                const result = await page.evaluate(async () => {
                    const axe = await window.axe.run(document, { runOnly: { type: "rule", values: ["color-contrast"] } });
                    const collect = tests => tests.flatMap(test => test.nodes.map(node => {
                        const el = document.querySelector(node.target[0]);
                        const rect = el?.getBoundingClientRect();
                        const style = el && getComputedStyle(el);
                        const chain = [];
                        for (let parent = el; parent && chain.length < 8; parent = parent.parentElement) {
                            const s = getComputedStyle(parent);
                            chain.push({ tag: parent.tagName.toLowerCase(), className: parent.className,
                                color: s.color, background: s.backgroundColor, backgroundImage: s.backgroundImage,
                                opacity: s.opacity, overflow: s.overflow });
                        }
                        const at = rect && rect.width && rect.height && rect.top < innerHeight && rect.bottom > 0
                            ? document.elementFromPoint(Math.min(innerWidth - 1, Math.max(0, rect.left + rect.width / 2)),
                                Math.min(innerHeight - 1, Math.max(0, rect.top + rect.height / 2))) : null;
                        return { target: node.target, html: node.html, failureSummary: node.failureSummary,
                            any: node.any, all: node.all, none: node.none, text: el?.textContent?.trim().slice(0, 100),
                            rect: rect ? { x: rect.x, y: rect.y, width: rect.width, height: rect.height } : null,
                            color: style?.color, fontSize: style?.fontSize, fontWeight: style?.fontWeight,
                            topAtCenter: at ? { tag: at.tagName.toLowerCase(), className: at.className, text: at.textContent?.trim().slice(0, 80) } : null,
                            ancestors: chain };
                    }));
                    return { incomplete: collect(axe.incomplete), violations: collect(axe.violations), pass: axe.passes.length };
                });
                const screenshot = `${name}-${width}-dark-scan-review.png`;
                await page.screenshot({ path: join(output, screenshot), fullPage: true });
                const scrolled = [];
                for (const [index, node] of result.incomplete.entries()) {
                    const selector = node.target[0];
                    await page.locator(selector).scrollIntoViewIfNeeded();
                    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
                    const measurement = await page.evaluate(async selector => {
                        const el = document.querySelector(selector), list = el.closest(".obsetync-history-list");
                        const rect = el.getBoundingClientRect(), outer = list.getBoundingClientRect();
                        const axe = await window.axe.run(el, { runOnly: { type: "rule", values: ["color-contrast"] } });
                        const top = document.elementFromPoint(Math.min(innerWidth - 1, rect.left + rect.width / 2),
                            Math.min(innerHeight - 1, Math.max(0, rect.top + rect.height / 2)));
                        return { visible: rect.top >= Math.max(0, outer.top) && rect.bottom <= Math.min(innerHeight, outer.bottom),
                            topIsElement: top === el || el.contains(top), scrollTop: list.scrollTop,
                            rect: { top: rect.top, bottom: rect.bottom }, list: { top: outer.top, bottom: outer.bottom },
                            passed: axe.passes.some(rule => rule.id === "color-contrast"),
                            incomplete: axe.incomplete.map(rule => rule.nodes.flatMap(n => n.any.map(c => c.data?.messageKey))),
                            violations: axe.violations.map(rule => rule.id) };
                    }, selector);
                    let evidence = null;
                    if (index === 0 || index === result.incomplete.length - 1) {
                        evidence = `${name}-${width}-dark-row-${index === 0 ? "first" : "last"}.png`;
                        await page.screenshot({ path: join(output, evidence) });
                    }
                    scrolled.push({ selector, evidence, ...measurement });
                }
                rows.push({ browser: name, width, blocked: network.blocked, screenshot, scrolled, ...result });
            } finally { await context.close(); }
        }
    } finally { await browser.close(); }
}
await writeFile(join(output, "report.json"), JSON.stringify(rows, null, 2));
console.log(JSON.stringify({ output, rows: rows.map(row => ({ browser: row.browser, width: row.width,
    incomplete: row.incomplete.length, violations: row.violations.length, blocked: row.blocked,
    scrolled: row.scrolled.length, scrolledPassed: row.scrolled.filter(item => item.passed && item.topIsElement &&
        !item.incomplete.length && !item.violations.length).length })) }));
if (rows.some(row => row.blocked || row.violations.length || row.scrolled.some(item =>
    !item.passed || !item.topIsElement || item.incomplete.length || item.violations.length))) process.exitCode = 1;
