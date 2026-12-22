// Reproducible, network-free synthetic Obsidian host. Run from repository root:
// rtk proxy node scripts/plugin-ui/test.mjs <chromium-playwright-core-dir>
//   <webkit-playwright-core-dir> <webkit-executable> <axe.min.js> [--quick] [--incoming-only]
// Dependencies are supplied by the caller; this script installs nothing.
// --quick runs only Chromium at 390 px in the light synthetic theme.
// Outputs are written to a new system-temporary directory. All pages,
// paths, names and contents are synthetic. This does not launch Obsidian.
import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { browserDependencies, buildFixture, installFixtureRoutes } from "./host.mjs";

const argv = process.argv.slice(2), quick = argv.includes("--quick"), incomingOnly = argv.includes("--incoming-only");
const args = argv.filter(value => value !== "--quick" && value !== "--incoming-only");
const { chromium, webkit, webkitBinary, axePath, versions } = browserDependencies(args);
const artifacts = await mkdtemp(join(tmpdir(), "obsetync-plugin-ui-"));
const fixture = await buildFixture();
const allStates = ["onboarding", "enrollment-review", "first-sync-overlimit", "normal", "offline-38d", "interrupted-move", "recovery-review", "memory-hold",
    "file-limit", "incoming-limit", "merge-limit", "queue", "scan-review",
    "conflict", "first-sync-conflict", "first-sync-equal", "rollback", "debug", "activity", "first-note", "search", "history", "settings-filters", "settings-timing", "settings-support", "local-report", "disconnect",
    "local-check-running", "local-check-offline-changed", "local-check-failed", "local-check-failed-activity", "local-check-failed-debug", "incoming-files"];
const states = incomingOnly ? ["incoming-files"] : allStates;
const viewports = incomingOnly ? [[320, 844]] : quick ? [[390, 844]] : [[320, 844], [390, 844], [768, 1024], [1280, 800]];
const themes = incomingOnly ? ["light", "dark"] : quick ? ["light"] : ["light", "dark"];
const expectedPages = states.length * viewports.length * themes.length * (quick ? 1 : 2);
const report = { schema: 1, mode: incomingOnly ? (quick ? "incoming-quick" : "incoming") : quick ? "quick" : "full", fixture: "actual TypeScript components in a synthetic Obsidian DOM/CSS host",
    limitations: ["no Obsidian/Electron or real device; host DOM, CSS and all data are synthetic",
        "dark theme approximates Obsidian variables; it is not a native theme",
        "axe label and contrast findings can originate in the synthetic host; inspect before assigning to the plugin",
        "network is intercepted and external requests are blocked; callbacks never access a real vault"],
    versions: { ...versions, browsers: {} },
    sourceIdentity: fixture.identity,
    pages: [], failures: [] };
const browsers = [];

function safeTarget(target) {
    const text = Array.isArray(target) ? target[0] : "";
    if (typeof text !== "string") return "element";
    const allowed = new Set([".setting-item", ".setting-item-name", ".setting-item-description", ".setting-item-control",
        ".obsetync-overview", ".obsetync-status-label", ".obsetync-status-error", ".obsetync-actions",
        ".obsetync-modal-actions", ".obsetync-history-list", ".obsetync-debug-pre", ".obsetync-conflict-preview"]);
    return (text.match(/\.[a-zA-Z][a-zA-Z0-9_-]*/g) ?? []).reverse().find(value => allowed.has(value)) ??
        (text.match(/(?:^|[>\s])(?:html|body|main|h1|h2|h3|p|a|button|input|textarea|select|pre)(?=$|[.#:\s>])/)?.[0].trim() ?? "element");
}
async function modalMetrics(page) {
    return page.evaluate(() => {
        const modal = document.querySelector(".obsetync-modal");
        const controls = modal ? [...modal.querySelectorAll("button, input:not([type=checkbox]), select, textarea")]
            .filter(el => { const r = el.getBoundingClientRect(); return r.width > 0 && r.height > 0 &&
                getComputedStyle(el).visibility !== "hidden" && !el.disabled; }) : [];
        const undersized = controls.map(el => {
            const r = el.getBoundingClientRect();
            return { tag: el.tagName.toLowerCase(), name: (el.getAttribute("aria-label") ||
                el.getAttribute("placeholder") || el.textContent || "").trim().slice(0, 80),
                width: Math.round(r.width * 10) / 10, height: Math.round(r.height * 10) / 10 };
        }).filter(target => target.width < 44 || target.height < 44);
        return { modalPresent: !!modal, mobile: document.body.classList.contains("is-mobile"),
            modalControls: controls.length, modalTargetsUnder44px: undersized };
    });
}
async function tabSequence(page) {
    await page.evaluate(() => document.activeElement?.blur());
    const steps = [];
    for (let i = 0; i < 18; i++) {
        await page.keyboard.press("Tab");
        const read = () => page.evaluate(() => {
            const el = document.activeElement;
            if (!el || el === document.body) return { tag: "body" };
            const style = getComputedStyle(el), r = el.getBoundingClientRect();
            return { tag: el.tagName.toLowerCase(), role: el.getAttribute("role"),
                focusVisible: el.matches(":focus-visible"),
                outline: style.outlineStyle !== "none" && parseFloat(style.outlineWidth) > 0,
                inViewport: r.width > 0 && r.height > 0 && r.bottom > 0 && r.top < innerHeight };
        });
        let step = await read();
        if (step.tag !== "body" && !step.inViewport) {
            // WebKit can finish a keyboard scroll one frame after focus.
            await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
            step = { ...await read(), settledAfterFrames: true };
        }
        steps.push(step);
    }
    return steps;
}
async function interact(page, state, initialRollback, initialLocalReport, initialFirstConflict) {
    if (state === "incoming-files") {
        const list = page.locator(".obsetync-incoming-list");
        const rows = list.locator(".obsetync-incoming-row");
        await rows.first().waitFor();
        const labels = await list.locator(".obsetync-incoming-availability").allTextContents();
        const initialMarkupIsText = await list.locator("draft").count() === 0 &&
            (await list.textContent()).includes("<draft>.md");
        const targets = await rows.evaluateAll(nodes => nodes.every(node => {
            const r = node.getBoundingClientRect(); return r.width >= 44 && r.height >= 44;
        }));
        const liveStatus = await page.evaluate(() => {
            const state = window.__fixtureIncoming;
            const labels = document.querySelectorAll(".obsetync-incoming-availability");
            const before = state.calls.length;
            const stable = labels[0].firstChild;
            state.saved.push("Projects/Design/Sketches.md");
            state.progress.dispatchEvent(new Event("progress"));
            return labels[1].textContent === "Available" && labels[0].firstChild === stable && state.calls.length === before;
        });
        await rows.first().click();
        const opened = await page.evaluate(() => window.__fixtureIncoming.opens);
        const nav = page.getByRole("navigation", { name: "Incoming file pages" });
        await nav.getByRole("button", { name: "Next", exact: true }).click();
        const advanced = await page.locator(".obsetync-incoming-page").textContent() === "Page 2" &&
            (await list.textContent()).includes("Synthetic 01.md");
        await nav.getByRole("button", { name: "Previous", exact: true }).click();
        const returned = await page.locator(".obsetync-incoming-page").textContent() === "Page 1" &&
            (await list.textContent()).includes("Reading list.md");
        const input = page.getByRole("searchbox", { name: "Search incoming files and folders" });
        await input.fill("design"); await input.press("Enter");
        const searchAll = (await list.textContent()).includes("Projects/Design/Sketches.md") && await rows.count() === 1;
        await input.fill("Attachment.zip"); await input.press("Enter");
        await rows.first().click();
        const downloaded = await page.locator(".obsetync-incoming-status").textContent() === "File saved to vault." &&
            await rows.first().locator(".obsetync-incoming-availability").textContent() === "Available" &&
            await page.evaluate(() => window.__fixtureIncoming.saved.includes("Attachment.zip") && window.__fixtureIncoming.opens.length === 1);
        await input.fill("fail"); await input.press("Enter");
        const retry = page.getByRole("button", { name: "Retry", exact: true });
        await retry.waitFor();
        const safeError = (await page.locator(".obsetync-incoming-status").textContent()).includes("Could not load") &&
            !(await page.locator("body").textContent()).includes("synthetic private error");
        await retry.click();
        const retried = (await page.locator(".obsetync-incoming-status").textContent()).includes("No files found");
        await input.fill("slow"); await input.press("Enter");
        await page.waitForFunction(() => !!window.__fixtureIncoming.releaseSlow);
        await page.evaluate(() => {
            window.__fixtureIncomingSwitch();
            window.__fixtureIncoming.releaseSlow();
        });
        await page.locator(".obsetync-incoming-row").first().waitFor();
        const scopeChanged = await page.evaluate(() => window.__fixtureIncoming.scope === 1 &&
            window.__fixtureIncoming.slowSignal.aborted && !document.body.textContent.includes("Old scope/stale.md"));
        return { firstTapOpensOnce: opened.length === 1 && opened[0].path === "Notes/Reading list.md",
            availableAndPending: labels.includes("Available") && labels.includes("Pending"), initialMarkupIsText,
            mobileTargets: targets, liveStatus, advanced, returned, searchAll, downloaded, safeError, retried, staleScopeIgnored: scopeChanged };
    }
    if (state === "local-check-failed-activity") {
        const list = page.getByRole("list", { name: "Local files that could not be checked" });
        const items = await list.locator("li").allTextContents();
        return { listVisible: await list.isVisible(), limitedToEight: items.length === 8,
            longUnicodeAndMarkupAreText: items[0]?.includes("研究/") && items[0]?.includes("<b>draft</b>") && await list.locator("b").count() === 0,
            omittedNinth: !items.some(path => /unreadable (9|10)\.md/.test(path)),
            noAutomaticWork: (await page.evaluate(() => window.__fixtureEvents.length)) === 0 };
    }
    if (state === "local-check-failed-debug") {
        const before = await page.evaluate(() => [...window.__fixtureEvents]);
        await page.getByRole("button", { name: "Copy summary" }).click();
        const copied = await page.evaluate(() => window.__fixtureCopied);
        return { noAutomaticWork: before.length === 0, explicitCopyOnly: (await page.evaluate(() => window.__fixtureEvents.join())) === "copy",
            failedPathsNotCopied: typeof copied === "string" && !/研究|unreadable|failedPaths|<b>draft/.test(copied) };
    }
    if (state.startsWith("local-check-")) {
        const overview = page.locator(".obsetync-overview"), text = await overview.innerText();
        const title = await overview.locator("h3").innerText();
        const cues = state === "local-check-running" ? /check/i.test(title) && /250/.test(text)
            : state === "local-check-offline-changed" ? /local changes need review/i.test(title) && /3/.test(text) && /review/i.test(text)
            : /2 local files unverified/i.test(title) && /3 queued locally/.test(text) && /retry|access/i.test(text);
        const result = { statusExplained: cues, notFalselyInSync: !/in sync/i.test(title) && await overview.locator(".obsetync-confirmed").count() === 0,
            activityAvailable: await overview.getByRole("button", { name: "Open activity" }).isVisible(),
            noAutomaticWork: (await page.evaluate(() => window.__fixtureEvents.length)) === 0 };
        if (state === "local-check-running") {
            const toggle = overview.getByRole("checkbox", { name: "Show sync details" });
            result.checkProgress = /750 of 1,000 files · 250 left/.test(text) && /2 min left in this step/.test(text) &&
                /Keep Obsidian on screen/.test(text) && !/can close Obsidian/.test(text) &&
                await overview.getByRole("progressbar").evaluate(el => el.max === 1000 && el.value === 750);
            result.compactByDefault = !(await toggle.isChecked()) && !text.includes("Hash workers");
            await toggle.focus();
            await page.keyboard.press("Space");
            const expanded = await overview.innerText();
            result.liveDetails = await toggle.isChecked() && expanded.includes("2 files/s") && expanded.includes("1/1 ready") &&
                await overview.evaluate(el => el.scrollWidth <= el.clientWidth + 1);
            result.noSyncOnToggle = (await page.evaluate(() => window.__fixtureEvents.length)) === 0;
        }
        if (state === "local-check-offline-changed") {
            const review = overview.getByRole("button", { name: "Review changes", exact: true });
            result.reviewAvailable = await review.isVisible() && await review.isEnabled();
            result.noSyncBypass = await overview.getByRole("button", { name: "Sync Now", exact: true }).count() === 0;
            await review.focus(); await page.keyboard.press("Enter");
            result.reviewOpenedByKeyboard = await page.getByRole("heading", { name: "Review full rescan" }).isVisible();
            result.noImplicitConsent = (await page.evaluate(() => window.__fixtureEvents.join())) === "review-scan";
        }
        return result;
    }
    if (state === "first-sync-overlimit") {
        const message = page.getByText(/65,537 entries and this version supports up to 65,536/);
        const start = page.getByRole("button", { name: "Start first sync", exact: true });
        return { capacityExplained: await message.isVisible(), startHidden: !(await start.isVisible()),
            recoveryExplained: /compatible version.*verified smaller archive/.test(await message.textContent() ?? ""),
            noDuplicatePause: /^First sync paused\./.test((await message.textContent() ?? "").trim()),
            noStart: (await page.evaluate(() => [...window.__fixtureEvents])).join() === "capacity-review" };
    }
    if (state === "first-sync-conflict" || state === "first-sync-equal") {
        const cancel = page.getByRole("button", { name: "Cancel", exact: true });
        const versionsVisible = await page.getByLabel("This device version").isVisible() && await page.getByLabel("Server version").isVisible();
        const firstEvents = await page.evaluate(() => [...window.__fixtureEvents]);
        const actionGap = await page.evaluate(() => {
            const review = document.querySelector(".obsetync-first-sync-review"), buttons = [...review.querySelectorAll("button")];
            const confirm = buttons.at(-1), next = [...document.querySelectorAll("button")]
                .find(button => button.textContent.trim() === "Find deleted files");
            return { mobile: document.body.classList.contains("is-mobile"),
                gap: next.getBoundingClientRect().top - confirm.getBoundingClientRect().bottom };
        });
        await cancel.focus(); await page.keyboard.press("Enter");
        const cancelled = await page.getByLabel("This device version").count() === 0;
        const afterCancel = await page.evaluate(() => [...window.__fixtureEvents]);
        await page.getByRole("button", { name: "Compare first sync conflict", exact: true }).click();
        const confirm = state === "first-sync-equal" ? "Confirm match and sync" : "Keep both and sync";
        await page.getByRole("button", { name: confirm, exact: true }).click();
        return { cancelInitiallyFocused: initialFirstConflict?.cancelFocused === true, versionsVisible,
            mobileActionsSeparated: !actionGap.mobile || actionGap.gap >= 7.5, actionGapPx: actionGap.gap,
            noAutomaticConfirm: firstEvents.join() === "review-conflict",
            cancelClears: cancelled && afterCancel.join() === "review-conflict",
            explicitConfirmAndSync: (await page.evaluate(() => [...window.__fixtureEvents])).join() ===
                "review-conflict,review-conflict,confirm-conflict,sync-now",
            previewsCleared: await page.getByLabel("This device version").count() === 0 };
    }
    if (state === "local-report") {
        const report = page.locator("pre.obsetync-debug-pre");
        const content = await report.textContent();
        return { reportFocused: initialLocalReport?.focused === true, reportVisible: initialLocalReport?.visible === true,
            formattedCounters: /Pending journal records · 7/.test(content ?? "") && /Files tracked by the sync base · 33807/.test(content ?? ""),
            partialViewExplained: /Disk use and free space are unknown/.test(content ?? ""),
            explicitLocalOnly: (await page.evaluate(() => [...window.__fixtureEvents])).join() === "local-report" };
    }
    if (state === "settings-support") {
        const expanded = await page.locator("html").getAttribute("data-fixture-section") === "expanded";
        if (!expanded) return { sectionExpanded: false };
        await page.getByRole("button", { name: "View summary", exact: true }).click();
        return { sectionExpanded: true, summaryOpened: await page.getByLabel("Shareable support summary").isVisible(),
            noNetwork: !(await page.evaluate(() => window.__fixtureEvents.includes("network-check"))) };
    }
    if (state.startsWith("settings-")) return { sectionExpanded: await page.locator("html").getAttribute("data-fixture-section") === "expanded" };
    if (state === "onboarding") {
        const before = await page.evaluate(() => [...window.__fixtureEvents]);
        await page.locator('input[type="password"]').first().fill("TEST-CODE");
        await page.getByRole("button", { name: "Connect", exact: true }).click();
        return { noAutomaticConnect: before.length === 0,
            explicitConnect: (await page.evaluate(() => [...window.__fixtureEvents])).join() === "connect",
            reviewFollowsConnect: await page.getByText("Review first sync", { exact: true }).isVisible() };
    }
    if (state === "first-note") {
        const panel = page.locator(".obsetync-note-preview");
        const layout = await panel.evaluate(view => {
            const pre = view.querySelector("pre"), summary = view.querySelector("summary");
            return { plain: !pre.children.length && pre.textContent.startsWith('<img src="local">\n![[image]]'),
                wraps: pre.clientWidth > 0 && pre.scrollWidth <= pre.clientWidth + 1,
                scrollable: pre.scrollHeight > pre.clientHeight && pre.tabIndex === 0,
                fullPath: view.lastElementChild.textContent === "Notes/" + "Заметка".repeat(22) + ".md",
                tapTarget: summary.getBoundingClientRect().height >= 44 && summary.offsetHeight <= 64 };
        });
        await panel.locator("summary").click();
        return { ...layout, closed: await panel.locator("pre").isHidden(),
            inProgress: await page.getByRole("heading", { name: "Sync in progress" }).isVisible() };
    }
    if (state === "normal") return { activityAvailable: await page.getByRole("button", { name: "Open activity" }).isVisible() };
    if (state === "offline-38d") return { offlineVisible: await page.getByText("Some files could not be received").isVisible() };
    if (state === "interrupted-move") {
        const panel = page.locator(".obsetync-overview");
        return { recoveryShown: await panel.getByText("How to check the files").isVisible(),
            pathsAreHints: await panel.getByText(/hints only/).isVisible(),
            retryVisible: await panel.getByRole("button", { name: "Retry sync" }).isVisible(),
            noPrematureScan: await page.getByRole("button", { name: /Review changes|Reconcile with server/, includeHidden: true }).count() === 0 };
    }
    const capacityTitle = {
        "file-limit": "Local file limit reached",
        "incoming-limit": "Incoming changes exceed an index limit",
        "merge-limit": "Combined changes exceed the file limit",
    }[state];
    if (capacityTitle) {
        const panel = page.locator(".obsetync-overview");
        return { reason: await panel.getByRole("heading", { name: capacityTitle, exact: true }).isVisible(),
            queueRetained: await panel.getByText(/3 queued locally/).isVisible(),
            incoming: await panel.getByText(state === "file-limit" ? /0 incoming/ : /Incoming changes unverified/).isVisible(),
            action: state !== "merge-limit" || await panel.getByText(/Retry sync to check/).isVisible(),
            noConfirmation: await panel.locator(".obsetync-confirmed").count() === 0,
            retry: await panel.getByRole("button", { name: state === "file-limit" ? "Sync Now" : "Retry sync", exact: true }).isVisible() };
    }
    if (state === "memory-hold" || state === "recovery-review") {
        const name = state === "memory-hold" ? "Sync paused at the memory limit" : "Local recovery stopped";
        return { recoveryVisible: await page.getByRole("heading", { name, exact: true }).isVisible(),
            retryAvailable: await page.getByRole("button", { name: "Retry sync", exact: true }).isVisible(),
            noPrematureScan: await page.getByRole("button", { name: /Review changes|Reconcile with server/, includeHidden: true }).count() === 0 };
    }
    if (state === "disconnect") {
        const area = page.locator(".obsetync-connection");
        const before = await page.evaluate(() => [...window.__fixtureEvents]);
        const cancel = area.getByRole("button", { name: "Cancel", exact: true });
        const reviewVisible = await area.getByText(/This stops sync and removes the local credentials/).isVisible();
        await cancel.focus(); await page.keyboard.press("Enter");
        return { reviewVisible, noAutomaticDisconnect: !before.includes("disconnect"),
            cancelledWithoutDisconnect: !(await page.evaluate(() => window.__fixtureEvents.includes("disconnect"))),
            reviewClosed: await area.getByRole("button", { name: "Review disconnection" }).isEnabled() };
    }
    if (state === "scan-review") {
        const next = page.getByRole("button", { name: "Next", exact: true });
        await next.focus(); await page.keyboard.press("Enter");
        const range = await page.locator('[role="status"]').first().textContent();
        return { nextPage: /26.?50 of 62/.test(range ?? ""), focused: await next.evaluate(node => document.activeElement === node),
            noSubmit: !(await page.evaluate(() => window.__fixtureEvents.includes("confirm-scan"))) };
    }
    if (state === "enrollment-review") return { startVisible: await page.getByRole("button", { name: "Start first sync" }).isVisible(),
        noStart: (await page.evaluate(() => window.__fixtureEvents.length)) === 0 };
    if (state === "rollback") {
        const summary = page.locator('[role="status"]').filter({ hasText: /^Changes to / }).first();
        await summary.focus();
        let cancelAt = -1, restoreAt = -1;
        for (let tab = 0; tab < 16 && restoreAt < 0; tab++) {
            await page.keyboard.press("Tab");
            const active = await page.evaluate(() => document.activeElement?.tagName === "BUTTON"
                ? document.activeElement.textContent?.trim() : "");
            if (active === "Cancel" && cancelAt < 0) cancelAt = tab;
            if (active === "Restore entire vault") restoreAt = tab;
        }
        return { confirmationVisible: await page.getByRole("button", { name: "Restore entire vault" }).isVisible(),
            summaryInitiallyFocused: initialRollback?.summaryFocused === true,
            summaryInitiallyVisible: initialRollback?.summaryVisible === true,
            cancelBeforeRestore: cancelAt >= 0 && restoreAt > cancelAt,
            noRestore: !(await page.evaluate(() => window.__fixtureEvents.includes("restore-vault"))) };
    }
    if (state === "conflict") return { comparisonVisible: await page.getByLabel("Conflict comparison").isVisible(),
        noWrites: (await page.evaluate(() => window.__fixtureEvents.length)) === 0 };
    if (state === "debug") {
        const before = await page.evaluate(() => [...window.__fixtureEvents]);
        await page.getByRole("button", { name: "Copy summary" }).click();
        const afterCopy = await page.evaluate(() => [...window.__fixtureEvents]);
        await page.getByRole("button", { name: "Show local details" }).click();
        await page.getByLabel("Local diagnostic details").waitFor({ state: "visible", timeout: 5000 });
        await page.getByRole("button", { name: "Run connection check", exact: true }).click();
        const afterPrompt = await page.evaluate(() => [...window.__fixtureEvents]);
        const confirmation = await page.getByRole("button", { name: "Run connection check now" }).isVisible();
        await page.getByRole("button", { name: "Run connection check now" }).click();
        const afterConfirmation = await page.evaluate(() => [...window.__fixtureEvents]);
        return { initiallyIdle: before.length === 0, copyOnly: afterCopy.join() === "copy",
            localOnly: afterPrompt.join() === "copy,local-details",
            noNetworkBeforeConfirmation: !afterPrompt.includes("network-check"), confirmationVisible: confirmation,
            explicitNetworkCallbackOnly: afterConfirmation.join() === "copy,local-details,network-check" };
    }
    if (state === "queue") {
        const input = page.getByLabel("Find a queued file by name or exact path");
        const target = "Projects/Example/Note 1042.md";
        await input.fill(target);
        const exact = await page.locator("li").allTextContents();
        await input.fill("Note 3");
        const rows = await page.locator("li").allTextContents();
        return { exactPath: exact.length === 1 && exact[0] === target,
            filtered: rows.length === 30 && rows.every(row => row.includes("Note 3")) };
    }
    if (state === "search") return { hasResults: await page.locator(".obsetync-history-row").count() > 0 };
    if (state === "history") return { previewVisible: await page.locator(".obsetync-history-preview").count() > 0 };
    return null;
}

try {
    const engines = [["chromium", chromium, { headless: true }],
        ...(quick ? [] : [["webkit", webkit, { headless: true, executablePath: webkitBinary }]])];
    for (const [name, engine, launch] of engines) {
        let browser;
        try { browser = await engine.launch(launch); browsers.push(browser); }
        catch (error) { report.failures.push({ browser: name, stage: "launch", name: error?.name ?? "Error" }); continue; }
        report.versions.browsers[name] = browser.version();
        for (const [width, height] of viewports) for (const theme of themes) {
            const context = await browser.newContext({ viewport: { width, height }, colorScheme: theme,
                serviceWorkers: "block", reducedMotion: "reduce" });
            const network = await installFixtureRoutes(context, fixture, states);
            const page = await context.newPage();
            for (const state of states) {
                let stage = "render";
                try {
                    await page.goto(`http://fixture.invalid/${state}.html?theme=${theme}`, { waitUntil: "domcontentloaded", timeout: 10000 });
                    await page.waitForFunction(() => document.documentElement.dataset.fixtureReady || document.documentElement.dataset.fixtureError,
                        null, { timeout: 10000 });
                    assert.equal(await page.locator("html").getAttribute("data-fixture-error"), null);
                    if (state === "conflict") await page.getByLabel("Conflict comparison").waitFor({ state: "visible", timeout: 5000 });
                    if (state === "history") await page.locator(".obsetync-history-preview").first().waitFor({ state: "visible", timeout: 5000 });
                    if (state === "rollback") await page.evaluate(() =>
                        new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
                    const initialRollback = state === "rollback" ? await page.evaluate(() => {
                        const container = document.querySelector(".obsetync-history-list");
                        const summary = [...document.querySelectorAll('[role="status"]')]
                            .find(node => node.textContent?.startsWith("Changes to "));
                        const outer = container?.getBoundingClientRect(), inner = summary?.getBoundingClientRect();
                        const style = summary && getComputedStyle(summary);
                        return { summaryFocused: !!summary && document.activeElement === summary,
                            summaryFocusVisible: !!summary && summary.matches(":focus-visible"),
                            summaryOutline: !!style && style.outlineStyle !== "none" && parseFloat(style.outlineWidth) > 0,
                            summaryVisible: !!outer && !!inner && inner.top >= outer.top && inner.bottom <= outer.bottom &&
                                inner.top >= 0 && inner.bottom <= innerHeight,
                            summaryBounds: inner ? { top: inner.top, bottom: inner.bottom } : null,
                            containerBounds: outer ? { top: outer.top, bottom: outer.bottom } : null,
                            viewportHeight: innerHeight,
                            containerScrollTop: container?.scrollTop ?? 0 };
                    }) : null;
                    const initialLocalReport = state === "local-report" ? await page.evaluate(() => {
                        const el = document.querySelector("pre.obsetync-debug-pre"), rect = el?.getBoundingClientRect();
                        return { focused: !!el && document.activeElement === el,
                            visible: !!rect && rect.width > 0 && rect.height > 0 && rect.top < innerHeight && rect.bottom > 0 };
                    }) : null;
                    const initialFirstConflict = ["first-sync-conflict", "first-sync-equal"].includes(state) ? await page.evaluate(() => ({
                        cancelFocused: document.activeElement?.tagName === "BUTTON" && document.activeElement.textContent?.trim() === "Cancel"
                    })) : null;
                    stage = "geometry";
                    const geometry = await page.evaluate(() => {
                        const root = document.documentElement, body = document.body;
                        const controls = [...document.querySelectorAll("button, input, select, textarea")].filter(el => {
                            const rect = el.getBoundingClientRect(), style = getComputedStyle(el);
                            return rect.width > 0 && rect.height > 0 && style.visibility !== "hidden" && !el.disabled;
                        });
                        return { viewportWidth: innerWidth, rootClient: root.clientWidth, rootScroll: root.scrollWidth,
                            bodyScroll: body.scrollWidth, visibleControls: controls.length,
                            controlsUnder44px: controls.filter(el => el.getBoundingClientRect().height < 44).length };
                    });
                    Object.assign(geometry, await modalMetrics(page));
                    stage = "axe"; await page.addScriptTag({ path: axePath });
                    const axe = await page.evaluate(async () => {
                        const rows = collection => collection.map(v => ({ id: v.id, impact: v.impact,
                            targets: v.nodes.map(node => node.target) }));
                        const result = await window.axe.run(document, { runOnly: { type: "rule", values: ["color-contrast", "label",
                            "button-name", "link-name", "document-title", "html-has-lang", "landmark-one-main", "region",
                            "meta-viewport", "scrollable-region-focusable"] } });
                        return { violations: rows(result.violations), incomplete: rows(result.incomplete) };
                    });
                    const summarize = items => items.map(v => ({ id: v.id, impact: v.impact, count: v.targets.length,
                        targets: v.targets.slice(0, 6).map(safeTarget) }));
                    stage = "screenshot";
                    const screenshot = `${name}-${width}-${theme}-${state}.png`;
                    const sensitive = page.locator('input[type="password"]');
                    await page.screenshot({ path: join(artifacts, screenshot), fullPage: true,
                        mask: await sensitive.count() ? [sensitive] : [] });
                    stage = "keyboard"; const keyboard = await tabSequence(page);
                    stage = "interaction"; const interaction = await interact(page, state, initialRollback, initialLocalReport, initialFirstConflict);
                    const afterModal = await modalMetrics(page);
                    let afterInteraction = null;
                    if (["onboarding", "scan-review", "queue", "debug", "settings-support", "disconnect", "first-sync-conflict", "first-sync-equal", "local-check-offline-changed"].includes(state)) {
                        stage = "interaction-screenshot";
                        afterInteraction = `${name}-${width}-${theme}-${state}-after.png`;
                        await page.screenshot({ path: join(artifacts, afterInteraction), fullPage: true });
                    }
                    report.pages.push({ browser: name, width, height, theme, state, geometry, afterModal, keyboard,
                        violations: summarize(axe.violations), incomplete: summarize(axe.incomplete), interaction, initialRollback, initialLocalReport, initialFirstConflict,
                        screenshot, afterInteraction, blocked: network.blocked });
                } catch (error) {
                    report.failures.push({ browser: name, width, theme, state, stage, name: error?.name ?? "Error" });
                }
            }
            await context.close();
        }
        await browser.close(); browsers.splice(browsers.indexOf(browser), 1);
    }
} finally {
    for (const browser of browsers) await browser.close().catch(() => {});
    const issues = {};
    for (const page of report.pages) for (const violation of page.violations) issues[violation.id] = (issues[violation.id] ?? 0) + 1;
    report.summary = { pages: report.pages.length, expectedPages,
        documentOverflow: report.pages.filter(page => page.geometry.rootScroll > page.geometry.rootClient + 1).length,
        incompleteAxe: report.pages.filter(page => page.incomplete.length > 0).length,
        falseInteractionChecks: report.pages.flatMap(page => Object.entries(page.interaction ?? {})
            .filter(([, value]) => value === false).map(([key]) => ({ browser: page.browser, width: page.width,
                theme: page.theme, state: page.state, check: key }))),
        blockedRequests: Math.max(0, ...report.pages.map(page => page.blocked)), axeRulesWithViolations: issues,
        mobileModalTargetsUnder44px: report.pages.flatMap(page => [["initial", page.geometry], ["afterInteraction", page.afterModal]]
            .filter(([, metrics]) => metrics.mobile && metrics.modalTargetsUnder44px.length)
            .map(([stage, metrics]) => ({ browser: page.browser, width: page.width, theme: page.theme, state: page.state,
                stage, targets: metrics.modalTargetsUnder44px }))),
        missingModalClass: report.pages.filter(page => ["queue", "scan-review", "conflict", "first-sync-conflict", "first-sync-equal", "debug", "activity", "first-note", "search", "history", "local-check-failed-activity", "local-check-failed-debug"]
            .includes(page.state) && !page.geometry.modalPresent).map(page => ({ browser: page.browser, width: page.width,
                theme: page.theme, state: page.state })) };
    report.checks = { complete: !report.failures.length && report.pages.length === expectedPages,
        noExternalRequests: report.summary.blockedRequests === 0,
        noDocumentHorizontalOverflow: report.pages.length === expectedPages && report.summary.documentOverflow === 0,
        noSelectedAxeViolations: report.pages.length === expectedPages && Object.keys(issues).length === 0,
        interactions: report.pages.length === expectedPages && report.summary.falseInteractionChecks.length === 0,
        mobileModalTargets: report.pages.length === expectedPages && report.summary.mobileModalTargetsUnder44px.length === 0 &&
            report.summary.missingModalClass.length === 0 };
    await writeFile(join(artifacts, "report.json"), JSON.stringify(report, null, 2));
    console.log(JSON.stringify({ report: join(artifacts, "report.json"), pages: report.pages.length,
        failures: report.failures.length, checks: report.checks, artifacts }));
}
if (Object.values(report.checks).some(value => !value)) process.exitCode = 1;
