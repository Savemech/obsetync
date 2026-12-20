// Reuse the historical DOM port without changing it; these two names are
// required by current modules. This remains a synthetic host, not Obsidian.
export * from "../../docs/audit-1.13.1/fixture/obsidian.js";
export class TFile {}
export const Platform = { isDesktop: true, isMobile: false, isIosApp: false };

// Current components also use Obsidian's createEl attr/href options, which
// the historical port predates. Preserve the underlying port and fill those
// two omissions without modifying the archived fixture.
const historicalCreate = HTMLElement.prototype.createEl;
HTMLElement.prototype.createEl = function(tag, options = {}) {
    const element = historicalCreate.call(this, tag, options);
    if (options && typeof options === "object") {
        if (typeof options.href === "string") element.setAttribute("href", options.href);
        if (options.attr && typeof options.attr === "object") {
            for (const [name, value] of Object.entries(options.attr)) element.setAttribute(name, String(value));
        }
    }
    return element;
};
