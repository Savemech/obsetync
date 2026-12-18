// Optional, file-only design check. Point NODE_PATH at a separate playwright-core + axe-core installation.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { join } from "node:path";
import { mkdtemp } from "node:fs/promises";

const require = createRequire(import.meta.url);
const engine = process.argv[2] ?? "chromium";
assert(["chromium", "webkit"].includes(engine));
const preview = new URL("preview.html", import.meta.url).href;
const output = process.argv.includes("--capture") ? await mkdtemp("/tmp/obsetync-mock-") : null;
const axe = require("axe-core");
const browser = await require("playwright-core")[engine].launch({ executablePath: process.env.AUDIT_BROWSER_BINARY });
const issues = [];
let checks = 0, audits = 0;
try {
    for (const colorScheme of ["light", "dark"]) {
        for (const [width, height] of [[320, 690], [390, 844], [768, 1024], [1024, 768], [1366, 920]]) {
            const context = await browser.newContext({ viewport: { width, height }, colorScheme,
                isMobile: width <= 768, hasTouch: width <= 768, locale: "ru-RU", deviceScaleFactor: 1 });
            const page = await context.newPage();
            page.setDefaultTimeout(5000);
            page.on("pageerror", e => issues.push(e.message));
            await page.route("**/*", route => {
                if (route.request().url().split("#")[0] === preview) return route.continue();
                issues.push("unexpected request");
                return route.abort();
            });
            await page.goto(preview);
            await page.evaluate(axe.source);
            async function checkLayout() {
                const overflow = await page.evaluate(() => [...document.querySelectorAll("html, header, main, main *, footer")]
                    .filter(e => e.clientWidth > 0 && e.scrollWidth > e.clientWidth + 1)
                    .map(e => e.id || e.className || e.tagName));
                assert.deepEqual(overflow, [], [page.url(), width, colorScheme, overflow].join(" "));
            }
            const names = await page.locator("#scene option").evaluateAll(nodes => nodes.map(n => n.value));
            assert.equal(names.length, 9);
            for (const name of names) {
                await page.locator("#scene").selectOption(name);
                const scene = page.locator('[data-screen="' + name + '"]');
                await scene.waitFor({ state: "visible" });
                assert.equal(await page.locator("main section:visible").count(), 1);
                await checkLayout();
                if (output && (width === 390 || width === 1366)) {
                    await page.screenshot({ path: join(output, [name, width, colorScheme].join("-") + ".png") });
                }
                async function audit() {
                    audits++;
                    const findings = await page.evaluate(async () => {
                        const targets = document.querySelectorAll("summary,select,a,.setting,button,label");
                        const small = [...targets].filter(e => e.getBoundingClientRect().height > 0 &&
                            Math.min(e.getBoundingClientRect().width, e.getBoundingClientRect().height) < 44);
                        const rules = ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa", "wcag22aa"];
                        const { violations } = await axe.run(document, { runOnly: { type: "tag", values: rules } });
                        return [...small.map(e => e.tagName), ...violations.map(v => v.id)];
                    });
                    if (findings.length) issues.push({ name, width, colorScheme, findings });
                }
                await audit();
                if (width <= 390) {
                    await page.evaluate(() => { document.documentElement.style.fontSize = "200%"; });
                    await checkLayout();
                    await page.evaluate(() => { document.documentElement.style.fontSize = ""; });
                }
                for (const summary of await scene.locator("summary").all()) {
                    await summary.focus();
                    const open = () => summary.evaluate(e => e.parentElement.open);
                    const before = await open();
                    await page.keyboard.press("Enter");
                    assert.notEqual(await open(), before);
                    await checkLayout();
                    if (width === 390) await audit();
                    await page.keyboard.press("Enter");
                    assert.equal(await open(), before);
                }
                for (const box of await scene.locator("[data-show]").all()) {
                    const content = page.locator("#" + await box.getAttribute("data-show"));
                    await box.check();
                    assert(await content.isVisible());
                    await checkLayout();
                    if (width === 390) await audit();
                    await box.uncheck();
                    assert(!await content.isVisible());
                }
                if (name === "explorer") {
                    for (const [version, count] of [["today", 5], ["prior", 2]]) {
                        await scene.locator('input[value="' + version + '"]').check();
                        const files = await scene.locator("button").all();
                        assert.equal(files.length, count);
                        for (const button of files) {
                            await button.focus();
                            await page.keyboard.press("Enter");
                            assert.equal(await scene.locator('[aria-pressed="true"]').count(), 1);
                            assert.equal(await scene.locator("#filename").textContent(), await button.locator("span").textContent());
                            assert((await scene.locator("#change").textContent()).trim());
                            await checkLayout();
                        }
                    }
                    // Select a non-default snapshot, then leave via the last link and return.
                    await scene.locator('input[value="today"]').check();
                    const selected = scene.locator("button").last();
                    await selected.click();
                    const name = await selected.locator("span").textContent();
                    const link = scene.locator('a[href="#rollback"]');
                    await link.evaluate(e => e.scrollIntoView({ block: "center" }));
                    await link.focus();
                    const y = await page.evaluate(() => scrollY);
                    if (width <= 390) assert(y > 0);
                    await page.keyboard.press("Enter");
                    await page.locator('[data-screen="rollback"]').waitFor({ state: "visible" });
                    await page.goBack();
                    await scene.waitFor({ state: "visible" });
                    assert(await scene.locator('input[value="today"]').isChecked());
                    assert.equal(await scene.locator("#filename").textContent(), name);
                    assert(await link.evaluate(e => e === document.activeElement));
                    assert(Math.abs(await page.evaluate(() => scrollY) - y) <= 1);
                }
                checks++;
            }
            await page.locator('[data-screen="rollback"] a[href="#history"]').click();
            await page.locator('[data-screen="history"]').waitFor({ state: "visible" });
            await page.goBack();
            await page.locator('[data-screen="rollback"]').waitFor({ state: "visible" });
            await context.close();
        }
    }
    console.log({ engine, version: browser.version(), axe: axe.version, checks, audits, output });
    assert.equal(checks, 90);
    assert.deepEqual(issues, []);
} finally { await browser.close(); }
