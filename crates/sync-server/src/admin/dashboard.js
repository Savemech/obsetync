(() => {
  if (!window.EventSource) return;
  const byId = id => document.getElementById(id);
  const list = byId("devices"), stream = byId("stream"), rows = new Map();
  const text = (node, value) => { if (node.textContent !== value) node.textContent = value; };
  const phases = { pull: "Pulling", push: "Pushing", check: "Checking", scan: "Scanning", reconcile: "Reconciling" };
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  function bytes(value) {
    let n = 0;
    while (value >= 1024 && n < units.length - 1) { n++; value /= 1024; }
    return value.toFixed(n && value < 10 ? 1 : 0) + " " + units[n];
  }
  function age(ms) {
    const m = Math.floor(ms / 60000);
    if (!m) return "<1 min";
    if (m < 60) return m + " min";
    if (m < 1440) return Math.floor(m / 60) + " h " + m % 60 + " min";
    return Math.floor(m / 1440) + " d " + Math.floor(m / 60) % 24 + " h";
  }
  const states = {
    ready: "In sync", pull: "Receiving files", push: "Uploading a batch", verify: "Checking saved files",
    scan: "Scanning this device", reconcile: "Reconciling files", syncing: "Sync in progress",
    queued: "Changes pending", saving: "Waiting for Obsidian to save", attention: "Sync needs attention",
    error: "Sync stopped", starting: "Starting sync", paused: "Sync paused", waiting: "Awaiting verification"
  };
  const reasons = {
    memory: "Memory limit", input: "Index limit", merge: "Merge limit", review: "Review changes on device",
    enrollment: "Reconnect device", recovery: "Local recovery", local_check: "Local file check",
    incoming: "Incomplete download or verification", excluded: "Files excluded", root: "Publication",
    pull: "Download", push: "Upload", scan: "Scan", reconcile: "Reconciliation"
  };
  const phaseNames = {
    root_commit: "Waiting for server confirmation", tree_index_upload: "Uploading the file index",
    pull_echo: "Verifying saved files", mkdir: "Preparing folders", write: "Saving files",
    apply: "Applying remote files", scheduler_wait: "Waiting for scheduler", fastcdc: "Chunking files"
  };
  const duration = ms => ms < 1000 ? ms + " ms" : ms < 60000 ? (ms / 1000).toFixed(1) + "s" : age(ms);
  const files = new Intl.NumberFormat("en").format;
  const join = parts => parts.filter(Boolean).join(" · ");
  function deviceReport(el, sync, fallback) {
    const put = (selector, value) => text(el.querySelector(selector), value);
    const title = el.querySelector(".client-state"), bar = el.querySelector(".work progress");
    const state = sync?.state;
    text(title, states[state] || fallback);
    title.classList.toggle("ready", state === "ready");
    title.classList.toggle("issue", state === "attention" || state === "error");
    const metrics = el.querySelector(".metrics");
    metrics.hidden = !sync;
    if (!sync) {
      bar.hidden = true;
      for (const key of [".client-progress", ".estimate", ".queue", ".reported", ".resources"]) put(key, "");
      el.querySelector(".timings").hidden = true;
      for (const cell of el.querySelectorAll("[data-time]")) text(cell, "");
      return;
    }
    const { completed, total, phase, workers, eta_ms, quiet_ms } = sync;
    const publishing = phase === "root_commit" || phase === "tree_index_upload";
    bar.hidden = publishing || completed == null || !total || completed >= total;
    if (!bar.hidden) {
      if (bar.max !== total) bar.max = total;
      if (!bar.hasAttribute("value") || bar.value !== completed) bar.value = completed;
    }
    put(".client-progress", completed == null ? "" : total == null ? files(completed) + " processed · total unknown" :
      files(completed) + " of " + files(total) + (total === 1 ? " file" : " files") +
      (bar.hidden ? " processed" : " · " + files(total - completed) + " left"));
    const estimate = quiet_ms >= 10000 ? "No progress for " + duration(quiet_ms) : bar.hidden ?
      (total != null && !publishing ? "Finishing this step" : "") : eta_ms == null ? "Estimating time…" :
      (eta_ms < 10000 ? "Under 10 sec" : "About " + (eta_ms < 60000 ? Math.ceil(eta_ms / 5000) * 5 + " sec" :
        Math.round(eta_ms / 60000) + " min")) + (state === "push" ? " left in this batch" : " left in this step");
    const doing = phase && (phaseNames[phase] || phase.replaceAll("_", " ")) +
      (sync.phase_count > 1 ? " ×" + sync.phase_count : "");
    put(".estimate", join([reasons[sync.reason], doing, estimate]));
    put(".queue", join([sync.queued == null ? "Local queue unknown" : files(sync.queued) + " queued locally",
      sync.deferred && files(sync.deferred) + " deferred", sync.incoming == null ? "Incoming unverified" : files(sync.incoming) + " incoming"]));
    const speed = join([sync.file_rate != null && sync.file_rate.toFixed(1) + " files/s",
      sync.byte_rate != null && bytes(Math.round(sync.byte_rate)) + "/s", sync.bytes != null && bytes(sync.bytes) + " transferred",
      sync.elapsed_ms != null && duration(sync.elapsed_ms) + " elapsed"]);
    let timed = false;
    for (const cell of el.querySelectorAll("[data-time]")) {
      const value = sync[cell.dataset.time + "_ms"];
      text(cell, value == null ? "—" : duration(value));
      if (value != null) timed = true;
    }
    el.querySelector(".timings").hidden = !timed;
    const last = sync.recent;
    put(".resources", [last && join(["Last " + last.kind, last.outcome, files(last.files) + " processed", duration(last.age_ms) + " before report"]),
      speed, sync.accepted != null && "Files accepted " + sync.accepted + " · Paths published " + sync.published,
      "Hash workers · " + (workers.limit ? workers.busy + " busy · " + workers.ready + "/" + workers.limit +
        " ready · " + workers.queued + " queued" : "0 · main thread fallback"),
      "Parallel limits · read " + sync.read_limit + " · network " + sync.network_limit + " · apply " + sync.apply_limit,
      sync.lag_ms != null && "UI lag p95 · ≤" + sync.lag_ms + " ms",
      sync.since_confirm_ms == null ? "No confirmed match yet" : "Last match " + age(sync.since_confirm_ms) + " before report"
    ].filter(Boolean).join("\n"));
  }
  let source, frame, received, timer, seconds;
  function refresh() {
    clearTimeout(timer);
    const elapsed = performance.now() - received;
    const now = frame.now_ms + elapsed;
    let wait = 60000, online = 0, active = 0, revoked = 0, down = 0, up = 0;
    let pull = 0, push = 0;
    function recent(at, ttl) {
      const remaining = Math.min(ttl, at + ttl - now);
      if (!at || remaining <= 0) return false;
      wait = Math.min(wait, remaining);
      return true;
    }
    const measuring = seconds > 0 && seconds < 5 && recent(frame.now_ms, 2500);
    for (const [id, row] of rows) {
      const d = row.device, el = row.el;
      const connected = !d.revoked && (d.realtime || d.data_ws || recent(d.last_seen, 300000));
      if (connected) online++;
      if (d.revoked) revoked++;
      if (d.sample && (!connected || !recent(d.sample.at_ms, 10000))) d.sample = null;
      if (d.sync && (!connected || !recent(d.sync.at_ms, 10000))) d.sync = null;
      const s = d.sample;
      const transfer = recent(d.last_transfer_ms, 5000) && phases[d.activity];
      const current = s && recent(s.at_ms, 5000) && (!transfer || s.operation === d.activity || s.at_ms >= d.last_transfer_ms);
      const phase = connected && d.sync?.state !== "ready" &&
        (current ? phases[s.operation] : transfer || (recent(d.last_activity_ms, 2500) && "Checking"));
      if (phase) active++;
      const status = el.querySelector(".status");
      text(status, d.revoked ? "Revoked" : phase || (connected ? "Online" : "Offline"));
      status.classList.toggle("active", Boolean(phase));
      const sockets = [d.realtime && "Realtime", d.data_ws && "Data WS"].filter(Boolean);
      const carrier = d.channel && ("Last transfer via " + d.channel.toUpperCase());
      text(el.querySelector(".connection"), [s?.vault_id || d.vault, ...sockets, carrier].filter(Boolean).join(" · "));
      const progress = el.querySelector(".transfer");
      progress.hidden = !!d.sync || !s?.total;
      if (!progress.hidden) { progress.max = s.total; progress.value = s.completed; }
      const report = d.sync, fallback = connected ? "Waiting for device report" : "No recent device report";
      if (row.reported !== report?.at_ms || row.fallback !== fallback) {
        deviceReport(el, report, fallback);
        row.reported = report?.at_ms;
        row.fallback = fallback;
      }
      if (report) {
        const since = Math.max(0, now - report.at_ms);
        text(el.querySelector(".reported"), "Device report · " + Math.floor(since / 1000) + "s ago");
        wait = Math.min(wait, 1000 - since % 1000);
      }
      text(el.querySelector(".progress"), s ? "Recent " + s.operation + " · " +
        s.completed + (s.total == null ? "" : " / " + s.total) +
        ((s.total ?? s.completed) === 1 ? " file · " : " files · ") + bytes(s.bytes) : "");
      const files = el.querySelector(".files");
      files.hidden = !s?.paths.length;
      const paths = el.querySelector("ul");
      if (s?.paths !== row.paths && (!s || !row.paths || s.paths.length !== row.paths.length ||
          s.paths.some((path, i) => row.paths[i] !== path) || s.operation !== row.operation)) {
        row.paths = s?.paths;
        row.operation = s?.operation;
        text(el.querySelector(".files .meta"), s ? "Recent " + s.operation + " paths" : "");
        paths.replaceChildren(...(row.paths || []).map(path => {
          const line = document.createElement("li"); line.textContent = path; return line;
        }));
      }
      const rate = key => measuring && row.previous ? Math.max(0, d[key] - row.previous[key]) / seconds : 0;
      const pulled = rate("pull_bytes"), pushed = rate("push_bytes");
      down += pulled; up += pushed; pull += d.pull_bytes; push += d.push_bytes;
      const traffic = (total, speed) => bytes(total) + (speed ? " · " + bytes(speed) + "/s" : "");
      text(el.querySelector(".down"), "↓ " + traffic(d.pull_bytes, pulled));
      text(el.querySelector(".up"), "↑ " + traffic(d.push_bytes, pushed));
    }
    text(byId("online"), online + " / " + rows.size);
    text(byId("activity"), active + " active · " + revoked + " revoked");
    text(byId("pull-rate"), !measuring && active ? "—" : bytes(down) + "/s");
    text(byId("push-rate"), !measuring && active ? "—" : bytes(up) + "/s");
    text(byId("pull-total"), bytes(pull) + " total");
    text(byId("push-total"), bytes(push) + " total");
    text(byId("uptime"), age(frame.uptime_ms + elapsed));
    timer = setTimeout(refresh, Math.ceil(wait));
  }
  function render(next) {
    let target;
    seconds = frame && frame.commit === next.commit ? (next.uptime_ms - frame.uptime_ms) / 1000 : 0;
    received = performance.now();
    frame = next;
    const revision = frame.commit === "unknown" ? "Local build" : frame.commit.slice(0, 8);
    text(byId("build"), "v" + frame.version + " · " + revision + " · Wire " + frame.wire);
    if (!rows.size) list.replaceChildren();
    const seen = new Set();
    for (const d of frame.devices) {
      seen.add(d.id);
      let row = rows.get(d.id);
      if (!row) {
        const el = byId("row").content.firstElementChild.cloneNode(true);
        el.id = "device-" + d.id;
        if (location.hash === "#device-" + encodeURIComponent(d.id)) {
          target = el;
          el.classList.add("selected");
          el.querySelector(".metrics").open = true;
        }
        el.querySelector("a").href = "/admin/devices/" + encodeURIComponent(d.id);
        list.append(el);
        rows.set(d.id, row = { el });
      }
      text(row.el.querySelector("a"), d.name || d.id);
      const old = row.device;
      if (!old || old.last_seen !== d.last_seen)
        text(row.el.querySelector(".seen"), d.last_seen ? "Seen " + new Date(d.last_seen).toLocaleString() : "Never seen");
      if (!old || old.client_version !== d.client_version || old.enrolled_at !== d.enrolled_at)
        text(row.el.querySelector(".version"), (d.client_version ? "Plugin v" + d.client_version : "Version not reported") +
          " · Enrolled " + new Date(d.enrolled_at).toLocaleDateString());
      row.previous = old && { pull_bytes: old.pull_bytes, push_bytes: old.push_bytes };
      row.device = d;
    }
    for (const [id, row] of rows) if (!seen.has(id)) { row.el.remove(); rows.delete(id); }
    if (!rows.size) text(list, "No devices yet. Add a device to start syncing.");
    refresh();
    target?.scrollIntoView();
    stream.classList.add("live");
    text(stream, "Live");
  }
  function pause(message) {
    clearTimeout(timer);
    frame = null;
    stream.classList.remove("live");
    text(stream, message);
    text(byId("activity"), "Last snapshot");
    text(byId("pull-rate"), "—"); text(byId("push-rate"), "—");
    for (const row of rows.values()) {
      row.paths = row.device.sample = row.device.sync = null;
      row.reported = row.fallback = undefined;
      deviceReport(row.el, null, "No live report");
      row.el.querySelector("ul").replaceChildren();
      row.el.querySelector(".files").hidden = true;
      row.el.querySelector(".status").classList.remove("active");
      text(row.el.querySelector(".status"), "Last snapshot");
      text(row.el.querySelector(".progress"), "");
      row.el.querySelector(".transfer").hidden = true;
      text(row.el.querySelector(".down"), "↓ " + bytes(row.device.pull_bytes));
      text(row.el.querySelector(".up"), "↑ " + bytes(row.device.push_bytes));
    }
  }
  function stop() {
    source?.close();
    source = null;
    pause("Paused");
  }
  function connect() {
    if (document.hidden) return stop();
    if (source) return;
    text(stream, "Connecting…");
    const feed = source = new EventSource("/admin/api/live");
    feed.onmessage = event => {
      if (source !== feed) return;
      try { render(JSON.parse(event.data)); }
      catch { feed.close(); pause("Invalid update · refresh dashboard"); }
    };
    feed.onerror = () => {
      if (source === feed) pause(feed.readyState === EventSource.CLOSED ?
        "Live updates stopped · refresh dashboard" : "Last snapshot · reconnecting…");
    };
  }
  document.addEventListener("visibilitychange", connect);
  window.addEventListener("pagehide", stop);
  window.addEventListener("pageshow", connect);
  connect();
})();
