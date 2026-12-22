import * as dom from "/fixture-obsidian.mjs";
const files = new Map(), refs = new Set(), workspaceRefs = new Set();
const bytes64 = (bytes) => {
  let s = "";
  const a = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  for (let i = 0; i < a.length; i += 16384) s += String.fromCharCode(...a.subarray(i, i + 16384));
  return btoa(s);
};
const from64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0)).buffer;
const call = async (op, ...args) => {
  const r = await window.__fixtureIO(op, args);
  if (!r.ok) throw Object.assign(new Error("fixture adapter error"), { code: r.code });
  return r.value;
};
const adapter = {
  process: (p, fn) => vault.process(files.get(p), fn),
  exists: (p) => call("exists", p),
  stat: (p) => call("stat", p),
  mkdir: (p) => call("mkdir", p),
  read: (p) => call("read", p),
  write: (p, s) => call("write", p, s),
  readBinary: async (p) => from64(await call("readBinary", p)),
  writeBinary: (p, b) => call("writeBinary", p, bytes64(b)),
  appendBinary: (p, b) => call("appendBinary", p, bytes64(b)),
  rename: (a, b) => call("rename", a, b),
  copy: (a, b) => call("copy", a, b),
  remove: (p) => call("remove", p),
  list: (p) => call("list", p),
  trashLocal: async (p) => {
    await call("mkdir", ".trash");
    await call("rename", p, ".trash/" + p.replaceAll("/", "_"));
    return true;
  }
};
class TAbstractFile {}
class TFile extends TAbstractFile {
  constructor(path, stat) {
    super();
    this.path = path;
    this.name = path.split("/").at(-1);
    this.extension = this.name.split(".").at(-1);
    this.stat = stat;
  }
}
const events = [];
const emit = (event, ...args) => {
  for (const r of refs) {
    if (r.event === event) events.push(Promise.resolve(r.cb(...args)).then(() => true, () => false));
  }
};
const vault = {
  adapter,
  configDir: ".obsidian",
  getFiles: () => [...files.values()],
  getRoot: () => ({ children: files.values() }),
  on: (event, cb) => {
    const r = { event, cb };
    refs.add(r);
    return r;
  },
  offref: (r) => refs.delete(r),
  getAbstractFileByPath: (p) => files.get(p) ?? null,
  async createBinary(path, data2) {
    if (await adapter.exists(path)) throw Error("exists");
    await adapter.writeBinary(path, data2);
    let f = new TFile(path, await adapter.stat(path));
    files.set(path, f);
    emit("create", f);
    return f;
  },
  async create(path, text) {
    return this.createBinary(path, new TextEncoder().encode(text).buffer);
  },
  async read(f) {
    return adapter.read(f.path);
  },
  async cachedRead(f) {
    return adapter.read(f.path);
  },
  async modify(f, text) {
    await adapter.write(f.path, text);
    f.stat = await adapter.stat(f.path);
    emit("modify", f);
    emit("changed", f, text, {});
  },
  async modifyBinary(f, data2) {
    await adapter.writeBinary(f.path, data2);
    f.stat = await adapter.stat(f.path);
    emit("modify", f);
  },
  async process(f, fn) {
    let before = await adapter.read(f.path);
    await adapter.write(f.path, fn(before));
    f.stat = await adapter.stat(f.path);
    emit("modify", f);
  },
  async trash(f) {
    await adapter.trashLocal(f.path);
    files.delete(f.path);
    emit("delete", f);
  }
};
class ItemView {
  constructor(leaf) {
    this.app = app;
    this.leaf = leaf;
    this.containerEl = document.createElement("section");
    this.containerEl.createDiv("view-header");
    this.contentEl = this.containerEl.createDiv("view-content");
  }
}
const filesLeaf = { view: { getViewType: () => "file-explorer" } };
const leftLeaf = {
  async setViewState({ type }) {
    await this.detach();
    this.view = window.plugin._views.get(type)(this);
    await this.view.onOpen();
  },
  async detach() {
    const view = this.view;
    this.view = null;
    if (!view) return;
    await view.onClose?.();
    view.containerEl.remove();
  }
};
const reader = {
  async openFile(file, options) {
    if (!(file instanceof TFile) || file !== files.get(file.path) || !options?.active) throw Error("invalid file open");
    this.file = file;
    for (const r of workspaceRefs) if (r.event === "file-open") r.cb(file);
  }
};
const workspace = {
  on: (event, cb) => {
    const r = { event, cb };
    workspaceRefs.add(r);
    return r;
  },
  offref: (r) => workspaceRefs.delete(r),
  leftSplit: { collapsed: true, collapse() { this.collapsed = true; } },
  getLeavesOfType: type => [filesLeaf, leftLeaf].filter(leaf => leaf.view?.getViewType() === type),
  getLeftLeaf: split => {
    if (split !== false || leftLeaf.view) throw Error("expected a new sidebar tab");
    return leftLeaf;
  },
  getLeaf: () => reader,
  revealLeaf: async leaf => {
    workspace.leftSplit.collapsed = false;
    document.body.append(leaf.view.containerEl);
  },
  getActiveFile: () => reader.file ?? null,
  onLayoutReady: (fn) => fn(),
  openLinkText: async () => {
  }
};
// Settings owns its own container. Closing the page must call the actual
// tab.hide() without unloading the plugin or clearing Activity/status DOM.
class PluginSettingTab extends dom.PluginSettingTab {
  constructor(...args) {
    super(...args);
    if (window.__fixtureOnboarding)
      this.containerEl = document.querySelector("main").createEl("section", { cls: "fixture-settings" });
  }
  hide() {
    super.hide();
    if (window.__fixtureOnboarding) {
      this.containerEl.hidden = true;
      this.containerEl.empty();
    }
  }
}
const local = new Map();
const app = { vault, workspace, metadataCache: { on: vault.on, offref: vault.offref },
  loadLocalStorage: (k) => local.get(k), saveLocalStorage: (k, v) => local.set(k, v) };
let data = null;
class Plugin {
  constructor(app2, manifest) {
    this.app = app2;
    this.manifest = manifest;
    this._unsubs = [];
    this._commands = new Map();
    this._views = new Map();
  }
  async loadData() {
    return data ? structuredClone(data) : null;
  }
  async saveData(v) {
    data = structuredClone(v);
  }
  addStatusBarItem() {
    return document.querySelector("main").createDiv();
  }
  addSettingTab(tab) {
    this.settingTab = tab;
  }
  addCommand(command) {
    this._commands.set(command.id, command);
  }
  registerView(type, create) {
    this._views.set(type, create);
  }
  addRibbonIcon(_icon, title, action) {
    const button = document.createElement("button");
    button.title = title;
    button.addEventListener("click", action);
    return button;
  }
  registerEvent(ref) {
    this._unsubs.push(() => ref?.off?.());
  }
  registerDomEvent(t, e, fn) {
    t.addEventListener(e, fn);
    this._unsubs.push(() => t.removeEventListener(e, fn));
  }
  registerInterval(id) {
    this._unsubs.push(() => clearInterval(id));
  }
  register(fn) {
    this._unsubs.push(fn);
  }
}
function requestUrl(params) {
  if (typeof params === "string") params = { url: params };
  const op = (async () => {
    let u = new URL(params.url);
    if (u.origin !== location.origin || u.search || u.hash || !u.pathname.startsWith("/api/v1/") && u.pathname !== "/health") throw Error("blocked URL");
    const headers = new Headers(params.headers);
    if (params.contentType && !headers.has("content-type")) headers.set("content-type", params.contentType);
    const res = await fetch(u, { method: params.method ?? "GET", headers, body: params.body, redirect: "error" });
    const buf = await res.arrayBuffer();
    const txt = new TextDecoder().decode(buf);
    if (params.throw !== false && res.status >= 400) throw Error("HTTP " + res.status);
    return { status: res.status, headers: Object.fromEntries(res.headers), arrayBuffer: buf, text: txt, get json() {
      return JSON.parse(txt);
    } };
  })();
  for (const field of ["text", "json", "arrayBuffer"]) Object.defineProperty(op, field, { get: () => op.then((x) => x[field]) });
  return op;
}
// The desktop fixture still rejects worker_threads and all native modules.
const desktop = window.__fixtureDesktop === true;
if (desktop) window.process = Object.freeze({ arch: "x64", platform: "linux" });
const Platform = {
  isDesktop: desktop, isDesktopApp: desktop, isMobileApp: !desktop,
  isIosApp: !desktop, isAndroidApp: false, isMobile: !desktop,
};
const RealWebSocket = window.WebSocket;
window.WebSocket = class extends RealWebSocket {
  constructor(url, ...rest) {
    const u = new URL(url);
    if (u.hostname !== "127.0.0.1" || u.port !== location.port || u.protocol !== "ws:" || u.username || u.password || u.search || u.hash || !["/api/v1/ws", "/api/v1/ws-data"].includes(u.pathname)) throw Error("blocked websocket");
    super(url, ...rest);
  }
};
window.require = (name) => {
  if (name === "obsidian") return { ...dom, Plugin, PluginSettingTab, ItemView, TFile, TAbstractFile, Platform, requestUrl, normalizePath: (p) => p };
  throw Error("unsupported module");
};
window.module = { exports: {} };
window.exports = window.module.exports;
window.__fixture = {
  app,
  vault,
  files,
  // Only test-host preferences survive the page replacement. Recreate the index from the adapter.
  snapshot: () => ({ settings: data, storage: [...local] }),
  async restore({ settings, storage }, paths) {
    data = settings;
    for (const [k, v] of storage) local.set(k, v);
    for (const path of paths) {
      if (await adapter.exists(path)) files.set(path, new TFile(path, await adapter.stat(path)));
    }
    return files.size;
  },
  async start(version) {
    const PluginClass = window.module.exports.default;
    window.plugin = new PluginClass(app, { id: "obsetync", version });
    await window.plugin.onload();
    return { loaded: true, hasSettings: !!window.plugin.settings, hasTab: !!window.plugin.settingTab };
  },
  openSettings() {
    window.plugin.settingTab.containerEl.hidden = false;
    window.plugin.settingTab.display();
  },
  closeSettings() {
    window.plugin.settingTab.hide();
  },
  async close() {
    if (!window.plugin) return;
    if (window.__fixtureOnboarding) {
      window.plugin.settingTab?.hide();
      window.plugin.settingTab?.containerEl.remove();
    }
    await leftLeaf.detach();
    reader.file = null;
    window.plugin.onunload();
    await window.plugin.retirement;
    for (const fn of window.plugin._unsubs) fn();
    window.plugin = null;
    if (refs.size || workspaceRefs.size) throw Error("fixture listeners remain");
    if (!(await Promise.all(events.splice(0))).every(Boolean)) throw Error("fixture event failed");
  },
  async restart() {
    const version = window.plugin.manifest.version;
    await this.close();
    await this.start(version);
  },
  async seed() {
    await vault.create("Synthetic.md", "Synthetic browser fixture\n");
  },
  draft(text = "Unsaved draft") {
    const lines = text.split("\n");
    this.editor = { lineCount: () => lines.length, getLine: n => lines[n] };
    for (const r of workspaceRefs) if (r.event === "editor-change") r.cb(this.editor, { file: files.get("Synthetic.md") });
  },
  async edit(value) {
    this.draft(value);
    await vault.modify(files.get("Synthetic.md"), value);
  },
  data: () => data
};
document.documentElement.dataset.hostReady = "1";
