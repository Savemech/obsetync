use crate::devices::valid_plugin_vault_id;
use crate::enrollment;
use crate::enrollment_qr;
use crate::state::SharedState;
use axum::{
    extract::{Form, Path, State},
    http::StatusCode,
    response::{Html, IntoResponse, Redirect},
    routing::{get, post},
    Json, Router,
};
use sync_core::hash::hash_to_hex;

mod live;

pub fn admin_router(state: SharedState) -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::permanent("/admin") }))
        .route("/admin", get(dashboard))
        .route("/admin/maintenance", get(maintenance))
        .route("/admin/maintenance/scan", post(maintenance_scan))
        .route("/admin/devices", get(device_list))
        .route(
            "/admin/devices/new",
            get(new_device_form).post(create_device),
        )
        .route("/admin/devices/{device_id}", get(device_detail))
        .route("/admin/devices/{device_id}/revoke", post(revoke_device))
        .route(
            "/admin/devices/{device_id}/approve-deletion",
            post(approve_deletion),
        )
        .route("/admin/vaults", get(vault_list))
        .route("/admin/api/performance", get(api_performance))
        .route("/admin/api/live", live::route())
        .route("/admin/vaults/{vault_id}", get(vault_detail))
        .route("/admin/vaults/{vault_id}/rollback", post(rollback_vault))
        .route(
            "/admin/vaults/{vault_id}/rollback/{root_hash}",
            get(preview_rollback),
        )
        .route(
            "/admin/vaults/{vault_id}/tree-v2/activate",
            post(activate_tree_v2),
        )
        .route(
            "/admin/vaults/{vault_id}/tree-v2/downgrade",
            post(downgrade_tree_v2),
        )
        .route("/admin/vaults/{vault_id}/purge", post(purge_vault))
        .route(
            "/admin/vaults/{vault_id}/purge/confirm",
            post(confirm_purge),
        )
        .route("/admin/vaults/{vault_id}/explorer", get(explorer))
        .route(
            "/admin/vaults/{vault_id}/copy/{root_hash}/{content_hash}",
            get(download_history_copy),
        )
        .route(
            "/admin/vaults/{vault_id}/api/diff/{from_hash}/{to_hash}",
            get(api_diff),
        )
        .route(
            "/admin/vaults/{vault_id}/api/filediff/{old_hash}/{new_hash}",
            get(api_filediff),
        )
        .route(
            "/admin/vaults/{vault_id}/export/{root_hash}",
            get(export_vault),
        )
        .with_state(state)
}

/// Aggregate process telemetry only. The snapshot schema has no identifier,
/// path, hash, token, or payload fields, so it is safe to copy into a debug
/// report without exposing vault contents.
async fn api_performance(
    State(state): State<SharedState>,
) -> Json<crate::perf::ServerPerfSnapshot> {
    Json(state.perf.snapshot())
}

// --- Dashboard ---

async fn maintenance() -> Html<String> {
    Html(format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Storage and maintenance</title>{CSS}</head><body><main>
<h1>Storage and maintenance</h1>
<p>This page does not delete or change data. A storage scan reads the object directories and may take a long time. It does not run automatically.</p>
<form method="POST" action="/admin/maintenance/scan"><button type="submit" class="btn">Measure object storage</button></form>
<p>Free filesystem space and backup health are not available here. Check them with your host tools and verify a separate backup before maintenance.</p>
<p>Historical objects, unfinished transfers and conflict copies may still be needed. No automatic cleanup is available.</p>
<p><a href="/admin">Back to dashboard</a></p></main></body></html>"#
    ))
}

static STORAGE_SCAN_PERMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

async fn maintenance_scan(State(state): State<SharedState>) -> (StatusCode, Html<String>) {
    maintenance_scan_with_permit(state, &STORAGE_SCAN_PERMIT).await
}

async fn maintenance_scan_with_permit(
    state: SharedState,
    permits: &'static tokio::sync::Semaphore,
) -> (StatusCode, Html<String>) {
    let permit = match permits.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            return storage_scan_message(
                StatusCode::TOO_MANY_REQUESTS,
                "A storage scan is already running. Wait for it to finish before retrying.",
            )
        }
    };
    let layout = state.layout.clone();
    let scan_state = state.clone();
    let result = state
        .storage_writer
        .run_blocking(move |_| {
            // Keep ownership in the blocking task even if the request is cancelled.
            let _permit = permit;
            let content = layout.base.join("content");
            let rows = [
                (
                    "Packed segments and indexes",
                    dir_stats(&layout.object_segments_dir()),
                ),
                (
                    "Loose index (Merkle tree)",
                    dir_stats(&layout.base.join("index")),
                ),
                (
                    "Small-file blobs",
                    dir_stats_except(&content, &["manifests", "chunks"]),
                ),
                (
                    "Large-file manifests",
                    dir_stats(&content.join("manifests")),
                ),
                ("Large-file sub-chunks", dir_stats(&content.join("chunks"))),
            ];
            let vaults = dashboard_vault_names(&layout.base.join("vaults")).map(|names| {
                names
                    .into_iter()
                    .map(|name| {
                        let stats = current_root_stats(&scan_state, &name);
                        (name, stats)
                    })
                    .collect::<Vec<_>>()
            });
            (rows, vaults)
        })
        .await;
    let (rows, vaults) = match result {
        Ok(result) => result,
        Err(_) => {
            return storage_scan_message(
                StatusCode::SERVICE_UNAVAILABLE,
                "Storage scan unavailable. Try again later.",
            )
        }
    };
    let mut total = Some(0u64);
    let mut html = String::new();
    for (name, value) in rows {
        let (files, bytes) = match value {
            Ok((bytes, files)) => {
                total = total.and_then(|sum| sum.checked_add(bytes));
                (files.to_string(), format_bytes(bytes))
            }
            Err(_) => {
                total = None;
                ("Unavailable".into(), "Unavailable".into())
            }
        };
        html.push_str(&format!(
            "<tr><td>{name}</td><td>{files}</td><td>{bytes}</td></tr>"
        ));
    }
    let total = total
        .map(format_bytes)
        .unwrap_or_else(|| "Unavailable".into());
    let vault_rows: String = match vaults {
        Ok(vaults) if vaults.is_empty() => {
            "<tr><td colspan=\"3\">No vaults found.</td></tr>".into()
        }
        Ok(vaults) => vaults
            .into_iter()
            .map(|(name, stats)| {
                let (size, modified) = match stats {
                    CurrentRootStats::Empty => ("Empty".into(), "Never".into()),
                    CurrentRootStats::Available { bytes, modified_ms } => (
                        format_bytes(bytes),
                        modified_ms
                            .map(format_time)
                            .unwrap_or_else(|| "Unavailable".into()),
                    ),
                    CurrentRootStats::ReadError => ("Unavailable".into(), "Unavailable".into()),
                };
                format!(
                    "<tr><td>{}</td><td>{size}</td><td>{modified}</td></tr>",
                    html_escape(&name)
                )
            })
            .collect(),
        Err(_) => "<tr><td colspan=\"3\">Vault list unavailable.</td></tr>".into(),
    };
    (
        StatusCode::OK,
        Html(format!(
            r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Storage measurement</title>{CSS}</head><body><main>
<h1>Storage measurement</h1><p>Observed total: {total}. This is not a snapshot: files may change during the scan. Unreadable or missing directories are unavailable; symbolic links are not followed.</p>
<table tabindex="0"><tr><th>Category</th><th>Files</th><th>Bytes</th></tr>{html}</table>
<h2>Vault root objects</h2><p>These are root object sizes, not the sizes of vault contents.</p>
<table tabindex="0"><tr><th>Vault</th><th>Root object</th><th>Object modified</th></tr>{vault_rows}</table>
<p><a href="/admin/maintenance">Back to storage and maintenance</a></p></main></body></html>"#
        )),
    )
}

fn storage_scan_message(status: StatusCode, message: &str) -> (StatusCode, Html<String>) {
    (
        status,
        Html(format!(
            r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Storage measurement</title>{CSS}</head><body><main>
<h1>Storage measurement</h1><p>{message}</p><p><a href="/admin/maintenance">Back to storage and maintenance</a></p></main></body></html>"#
        )),
    )
}

fn dashboard_vault_names(path: &std::path::Path) -> std::io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            names.push(entry.file_name().to_string_lossy().to_string());
        }
    }
    names.sort();
    Ok(names)
}

async fn dashboard(State(state): State<SharedState>) -> Html<String> {
    let build = crate::build_identity::current();
    let devices = state.devices.live_snapshot();
    let online = devices
        .iter()
        .filter(|d| !d.revoked && (d.realtime || d.data_ws || is_recent(d.last_seen)))
        .count();
    let revoked = devices.iter().filter(|d| d.revoked).count();

    // Read directory names once. The live feed never visits storage.
    let path = state.layout.base.join("vaults");
    let vaults = state
        .control_io
        .run(move || dashboard_vault_names(&path))
        .await
        .unwrap_or_else(|_| Err(std::io::Error::other("Vault list unavailable")));
    let vault_count = vaults
        .as_ref()
        .map(|v| v.len().to_string())
        .unwrap_or_else(|_| "Unavailable".into());

    let uptime = format_duration(state.started_at.elapsed());

    let device_rows: String = devices
        .iter()
        .map(|d| {
            let status = if d.revoked {
                "Revoked"
            } else if d.realtime || d.data_ws || is_recent(d.last_seen) {
                "Online"
            } else {
                "Offline"
            };
            format!(
                "<tr><td><a href='/admin/devices/{}'>{}</a></td><td>{}</td>\
                 <td>{status}</td><td>{}</td><td>{}</td></tr>",
                path_segment(&d.id),
                html_escape(&d.name),
                html_escape(d.client_version.as_deref().unwrap_or("Unknown")),
                format_time(d.last_seen),
                format_time(d.enrolled_at),
            )
        })
        .collect();

    let vault_rows: String = match &vaults {
        Ok(names) if names.is_empty() => "<li>No vaults found.</li>".into(),
        Ok(names) => names
            .iter()
            .map(|name| {
                format!(
                    "<li><a href='/admin/vaults/{}'>{}</a></li>",
                    path_segment(name),
                    html_escape(name)
                )
            })
            .collect(),
        Err(_) => "<li>Vault list unavailable.</li>".into(),
    };

    Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head>
<title>ObsetyNC Admin</title>
{CSS}
<style>{styles}</style></head>
<body><main>
<header>
  <div><h1>ObsetyNC Server</h1>
    <div class="meta"><span id="build">v{version} · {commit:.8} · Wire {wire}</span> · Up <span id="uptime">{uptime}</span></div>
  </div>
  <a href="/admin/devices/new" class="btn">+ Add Device</a>
</header>
<div class="kpi-grid">
  <div class="kpi"><div class="kpi-label">Online</div><div class="kpi-val" id="online">{online} / {count}</div>
    <span class="kpi-sub" id="activity">{revoked} revoked</span></div>
  <div class="kpi"><div class="kpi-label">Pull ↓</div><div class="kpi-val" id="pull-rate">—</div>
    <span class="kpi-sub" id="pull-total">To devices</span></div>
  <div class="kpi"><div class="kpi-label">Push ↑</div><div class="kpi-val" id="push-rate">—</div>
    <span class="kpi-sub" id="push-total">From devices</span></div>
  <div class="kpi"><div class="kpi-label">Vaults</div><div class="kpi-val">{vault_count}</div>
    <a class="kpi-sub" href='#vaults'>View vaults</a></div>
</div>
<div class="section"><h2>Device activity</h2><span id="stream" role="status">Snapshot</span></div>
<div id="devices">
<table tabindex="0">
<tr><th>Device</th><th>Plugin</th><th>Status</th><th>Last seen</th><th>Enrolled</th></tr>
{device_rows}
</table>
</div>
<template id="row">
<article>
  <div class="identity"><a class="device"></a><div class="meta connection"></div>
    <div class="meta version"></div><div class="meta seen"></div></div>
  <div class="work">
    <strong class="client-state"></strong>
    <div class="client-progress"></div><progress hidden aria-label="Files processed on device in this step"></progress>
    <div class="estimate"></div><div class="meta queue"></div><div class="meta reported"></div>
  </div>
  <div class="traffic"><strong class="status"></strong><div class="down"></div><div class="up"></div>
    <div class="meta progress"></div><progress class="transfer" hidden aria-label="Recent file transfer"></progress></div>
  <details class="metrics" hidden><summary>Sync details</summary>
    <div class="resources"></div>
    <div class="timings" hidden><div class="meta">Time by phase · phases can overlap</div>
      <dl>
        <div><dt>Download</dt><dd data-time="download"></dd></div>
        <div><dt>Folders</dt><dd data-time="mkdir"></dd></div>
        <div><dt>Write</dt><dd data-time="write"></dd></div>
        <div><dt>Verify</dt><dd data-time="verify"></dd></div>
        <div><dt>Checkpoint</dt><dd data-time="checkpoint"></dd></div>
        <div><dt>Scheduler wait</dt><dd data-time="scheduler_wait"></dd></div>
      </dl>
    </div>
  </details>
  <details class="files" open hidden><summary class="meta"></summary><ul tabindex="0"></ul></details>
</article>
</template>
<details class="about"><summary>How to read activity</summary>
<p>Rates use recent object transfers. Totals start at server launch. A dash means there are too few samples to measure speed.</p>
<p>Device reports expire after ten seconds. “In sync” means the device confirmed a match at its last report. Check the device before closing Obsidian. Online alone does not confirm a match.</p>
<p>Time remaining covers the current step or upload batch. File counts include verified local copies. Phase times can overlap. Up to five recent paths are visible for ten seconds.</p>
<p>Online means an open connection or a request in the last five minutes. Devices report their plugin version when they connect.</p></details>
<nav><a href="/admin/devices">All devices</a><a href="/admin">Refresh dashboard</a></nav>
<h2 id="vaults">Vaults</h2>
<ul class="vault-links">{vault_rows}</ul>
<p><a href="/admin/maintenance">Storage and maintenance</a> <span class="meta">· Not measured until requested</span></p>
</main><script>{script}</script></body></html>"#,
        count = devices.len(),
        version = html_escape(build.semver),
        commit = html_escape(build.git_commit),
        wire = build.protocol.secure_transport_wire,
        styles = include_str!("admin/dashboard.css"),
        script = include_str!("admin/dashboard.js"),
    ))
}

// --- Device List ---

async fn device_list(State(state): State<SharedState>) -> Html<String> {
    let devices = state.devices.list();
    let rows: String = devices
        .iter()
        .map(|d| {
            let revoked = state.devices.is_revoked(&d.device_id);
            let status = if revoked {
                "Revoked"
            } else if is_recent(d.last_seen) {
                "Online"
            } else {
                "Offline"
            };
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
                 <td><a href='/admin/devices/{id}'>details</a> · <a href='/admin#device-{id}'>live sync</a></td></tr>",
                html_escape(&d.name),
                status,
                format_time(d.last_seen),
                format_time(d.enrolled_at),
                if d.vaults.is_empty() {
                    "—".into()
                } else {
                    html_escape(&d.vaults.join(", "))
                },
                id = path_segment(&d.device_id)
            )
        })
        .collect();

    Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><title>Devices - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / Devices</h1>
<table tabindex="0">
<tr><th>Name</th><th>Status</th><th>Last Seen</th><th>Enrolled</th><th>Vaults</th><th></th></tr>
{rows}
</table>
<p><a href="/admin/devices/new" class="btn">+ Add Device</a></p>
</main></body></html>"#
    ))
}

// --- New Device ---

#[derive(Clone)]
pub(crate) struct SyncUrlHint(pub String);

#[derive(Default, serde::Deserialize)]
struct NewDeviceForm {
    device_name: String,
    #[serde(default)]
    sync_url: String,
    #[serde(default)]
    vault_id: String,
    setup: Option<String>,
}

async fn new_device_form(
    State(state): State<SharedState>,
    hint: Option<axum::Extension<SyncUrlHint>>,
) -> Html<String> {
    let url = hint
        .map(|axum::Extension(SyncUrlHint(url))| html_escape(&url))
        .unwrap_or_default();
    let vaults_path = state.layout.base.join("vaults");
    let mut vaults = state
        .control_io
        .run(move || dashboard_vault_names(&vaults_path))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    vaults.retain(|name| valid_plugin_vault_id(name));
    let vault = match vaults.as_slice() {
        [id] => html_escape(id),
        _ => String::new(),
    };
    let choices: String = vaults
        .iter()
        .map(|id| format!(r#"<option value="{}"></option>"#, html_escape(id)))
        .collect();
    Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Add Device - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / <a href="/admin/devices">Devices</a> / Add</h1>
<form method="POST" class="enrollment" autocomplete="off">
    <label for="device-name">Device name</label>
    <input id="device-name" type="text" name="device_name" placeholder="e.g. iPhone, Desktop Home" required aria-describedby="name-help">
    <p id="name-help">Use up to 128 UTF-8 bytes. Leave out spaces at the ends.</p>
    <fieldset>
        <legend>Pair by QR code</legend>
        <label for="sync-url">Sync server URL</label>
        <input id="sync-url" type="text" inputmode="url" name="sync_url" value="{url}" placeholder="http://server:27182" autocapitalize="none" spellcheck="false" aria-describedby="url-help">
        <p id="url-help">Use the sync address the new device can reach. Include the path if you use a proxy.</p>
        <label for="vault-id">Vault ID</label>
        <input id="vault-id" type="text" name="vault_id" value="{vault}" list="known-vaults" placeholder="e.g. notes" autocapitalize="none" spellcheck="false" aria-describedby="vault-help">
        <datalist id="known-vaults">{choices}</datalist>
        <p id="vault-help">Choose an existing vault or enter a new ID.</p>
        <button type="submit" class="btn" name="setup" value="qr">Create QR code</button>
    </fieldset>
    <p>Prefer to type the details on the device? Only the device name is needed here.</p>
    <button type="submit" class="btn-small" name="setup" value="manual">Create enrollment code only</button>
</form>
</main></body></html>"#
    ))
}

async fn create_device(
    State(state): State<SharedState>,
    Form(form): Form<NewDeviceForm>,
) -> axum::response::Result<Html<String>> {
    let layout = state.layout.clone();
    let device_name = form.device_name;
    if !enrollment::valid_device_name(&device_name) {
        return Err((
            StatusCode::BAD_REQUEST,
            ServerErrorHtml("Choose a device name of up to 128 UTF-8 bytes. Remove any spaces at the ends and control characters.".into()),
        )
            .into());
    }
    // Older clients submit just device_name. The explicit manual button
    // ignores the QR fields, including any suggested values.
    let issue_qr = match form.setup.as_deref() {
        Some("manual") => false,
        Some("qr") => true,
        None => !form.sync_url.is_empty() || !form.vault_id.is_empty(),
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                ServerErrorHtml("Choose a setup method.".into()),
            )
                .into())
        }
    };
    let target = if issue_qr {
        let Some(server) = enrollment_qr::sync_url(&form.sync_url) else {
            return Err((StatusCode::BAD_REQUEST, ServerErrorHtml(
                "Enter a sync URL starting with http:// or https://, up to 512 characters. Remove credentials, query strings and fragments. You can also create an enrollment code only.".into()
            )).into());
        };
        if !valid_plugin_vault_id(&form.vault_id) {
            return Err((StatusCode::BAD_REQUEST, ServerErrorHtml(
                "Use 1–128 ASCII letters, numbers, dots, underscores or hyphens for the Vault ID. Start with a letter or number.".into()
            )).into());
        }
        Some((server, form.vault_id, state.server_box_pub.clone()))
    } else {
        None
    };
    let (info, qr) = state
        .control_io
        .run(move || {
            let info = enrollment::create_enrollment(&layout, &device_name)
                .map_err(|error| error.to_string())?;
            let qr = target.map(|(server, vault, key)| {
                let setup = enrollment_qr::render(
                    &server,
                    &vault,
                    &info.device_name,
                    &info.code,
                    &key,
                    info.expires_at,
                );
                (server, vault, setup)
            });
            Ok::<_, String>((info, qr))
        })
        .await
        .map_err(|e| ServerErrorHtml(format!("enrollment unavailable: {e}")))?
        .map_err(|e| ServerErrorHtml(format!("enrollment failed: {e}")))?;

    tracing::info!(
        device_name = %info.device_name,
        device = %&info.device_id[..info.device_id.len().min(12)],
        "enrollment: code issued"
    );

    let pairing = if let Some((server, vault, setup)) = qr {
        let instructions = match setup {
            Some(setup) => format!(
                r#"<section class="pairing" aria-labelledby="setup-title">
{}
<div>
<h2 id="setup-title">Set up {}</h2>
<p>On your phone, paste the setup text or QR image in ObsetyNC, then confirm the details.</p>
<button type="button" class="btn" id="copy-setup">Copy setup</button>
<span role="status" id="copy-status"></span>
<p>Keep this private. The code works once and expires in 10 minutes.</p>
</div>
</section>
<details id="manual-setup">
<summary>Copy setup text manually</summary>
<label for="enrollment-setup">Setup text</label>
<textarea id="enrollment-setup" readonly spellcheck="false" autocomplete="off" rows="5">{}</textarea>
</details>
{COPY_SETUP_SCRIPT}"#, setup.svg, html_escape(&info.device_name), html_escape(&setup.json)
            ),
            None => "<h2>Enter the details manually</h2><p>These details do not fit in a QR code. Use the enrollment code below.</p>".into(),
        };
        format!(
            r#"{instructions}
<dl class="enrollment-details">
<dt>Sync server URL</dt><dd><code>{}</code></dd>
<dt>Vault ID</dt><dd><code>{}</code></dd>
</dl>"#,
            html_escape(&server),
            html_escape(&vault),
        )
    } else {
        String::new()
    };
    Ok(Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Enrollment code - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / Enrollment code</h1>
{pairing}
<div class="success">
    <p>Enrollment code created for <strong>{}</strong></p>
    <p>Enrollment code: <code class="code">{}</code></p>
    <p>Expires in 10 minutes.</p>
    <p>Device ID: <code>{}</code></p>
</div>
<h2>Manual setup</h2>
<ol>
    <li>On the device, open Obsidian → Settings → ObsetyNC.</li>
    <li>Enter the server URL, Vault ID, the exact Device Name shown above, and the Enrollment Code. Select Connect within 10 minutes.</li>
    <li>Under Review first sync, open Verify the server key. Compare it with the operator's public key from <code>sync-server show-box-pub --data-dir DATA_DIR</code> before starting sync.</li>
</ol>
<p><a href="/admin/devices">Back to devices</a></p>
</main></body></html>"#,
        html_escape(&info.device_name),
        info.code,
        info.device_id
    )))
}

// Never interpolate the payload into JavaScript. LAN HTTP usually lacks the
// Clipboard API. Keep the text selected when both browser copy paths fail.
const COPY_SETUP_SCRIPT: &str = r#"<script>
(() => {
    const button = document.getElementById("copy-setup");
    const status = document.getElementById("copy-status");
    const details = document.getElementById("manual-setup");
    const text = document.getElementById("enrollment-setup");
    button.addEventListener("click", async () => {
        let copied = false;
        try {
            if (navigator.clipboard && navigator.clipboard.writeText) {
                await navigator.clipboard.writeText(text.value);
                copied = true;
            }
        } catch {}
        if (!copied) {
            const wasOpen = details.open;
            details.open = true;
            text.focus();
            text.select();
            text.setSelectionRange(0, text.value.length);
            try { copied = document.execCommand("copy"); } catch {}
            if (copied) {
                details.open = wasOpen;
                button.focus();
            }
        }
        status.textContent = copied ? "Setup copied." : "Use Copy on the selected text below.";
    });

    // A PNG supports the browser's Copy Image action. Rasterize only the
    // server-generated SVG, at whole pixels per module, entirely in memory.
    async function prepareImage() {
        const svg = document.querySelector(".pairing > svg.enrollment-qr");
        const modules = svg.viewBox.baseVal.width;
        const size = modules * Math.round(720 / modules);
        const source = svg.cloneNode(true);
        source.setAttribute("width", size);
        source.setAttribute("height", size);
        const vector = new Image();
        vector.src = "data:image/svg+xml;charset=utf-8," +
            encodeURIComponent(new XMLSerializer().serializeToString(source));
        await vector.decode();
        const canvas = document.createElement("canvas");
        canvas.width = canvas.height = size;
        const context = canvas.getContext("2d");
        context.imageSmoothingEnabled = false;
        context.drawImage(vector, 0, 0, size, size);
        const png = new Image();
        png.className = "enrollment-qr";
        png.alt = svg.getAttribute("aria-label");
        png.src = canvas.toDataURL("image/png");
        await png.decode();
        svg.replaceWith(png);
    }
    prepareImage().catch(() => { /* Keep the original SVG. */ });
})();
</script>"#;

// --- Device Detail ---

async fn device_detail(
    State(state): State<SharedState>,
    Path(device_id): Path<String>,
) -> Result<Html<String>, ServerErrorHtml> {
    let device = state
        .devices
        .get(&device_id)
        .ok_or_else(|| ServerErrorHtml("device not found".into()))?;

    let revoked = state.devices.is_revoked(&device_id);
    let status = if revoked {
        "Revoked"
    } else if is_recent(device.last_seen) {
        "Online"
    } else {
        "Offline"
    };

    let revoke_btn = if revoked {
        let ttl_days: u64 = std::env::var("OBSETYNC_REVOKED_TTL_DAYS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(30);
        let note = match state.devices.revoked_at(&device_id) {
            Some(ts) if ts > 0 => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let age_days = now.saturating_sub(ts) / (86_400 * 1000);
                let remaining = ttl_days.saturating_sub(age_days);
                format!(
                    "Access revoked {}. The device registration is eligible for cleanup in about {} day(s). Local files and vault history remain.",
                    format_time(ts),
                    remaining
                )
            }
            _ => format!(
                "Access revoked. Registration cleanup is scheduled about {} days after revocation. Local files and vault history remain.",
                ttl_days
            ),
        };
        format!("<p><em>{}</em></p>", note)
    } else {
        format!(
            r#"<h2>Revoke access</h2>
            <p>This device will need a new code. Its local files stay on the device.
            Pending edits may be stranded. For a planned replacement, finish sync and back up the vault first.</p>
            <form method="POST" action="/admin/devices/{}/revoke">
            <label><input type="checkbox" required> I want to disconnect this device.</label>
            <button type="submit" class="btn btn-danger">Revoke access</button>
            </form>"#,
            path_segment(&device_id)
        )
    };

    let approve_section = if revoked {
        String::new()
    } else if let Some(review) = state.guard_reviews.pending(&device_id) {
        let target = &review.target;
        let scan = &review.scan;
        let examples: String = scan
            .examples
            .iter()
            .map(|(action, path)| format!("<li>{action} <code>{}</code></li>", html_escape(path)))
            .collect();
        let decision = if admin_current_root(&state, &target.vault)? != Some(target.current) {
            "<p>The server version changed. Sync again before review.</p>".to_owned()
        } else if review.approved {
            "<p>Approved for one matching retry. The device must retry before the review expires.</p>".to_owned()
        } else {
            format!(
                r#"<form method="POST" action="/admin/devices/{}/approve-deletion">
<input type="hidden" name="review" value="{}">
<label><input type="checkbox" name="acknowledged" value="yes" required> I reviewed this change and have a backup.</label>
<button type="submit" class="btn btn-danger">Allow this change once</button></form>"#,
                path_segment(&device_id),
                review.id
            )
        };
        format!(
            r#"<h2>Review blocked changes</h2>
<p>Vault <strong>{}</strong> · {} removed · {} replaced · {} added. {} replacements have older timestamps.</p>
<p>Current <code>{}</code><br>Proposed <code>{}</code></p>
<p>Examples of removals and replacements. Long paths may be shortened.</p><ul>{examples}</ul>
<p>Other devices can lose local files on sync. Check the source device and back up the vault first.
To undo, review the previous version in vault history. Approval reads the current snapshot to verify its contents.</p>
<p>Valid only for this device and this change for up to 15 minutes. A different blocked request or server restart cancels this review.</p>
{decision}"#,
            html_escape(&target.vault),
            scan.deletions,
            scan.content_changes,
            scan.additions,
            scan.mtime_regressions,
            hash_to_hex(&target.current),
            hash_to_hex(&target.result),
        )
    } else if crate::guard::config().mode == crate::guard::GuardMode::Enforce {
        "<h2>Bulk changes</h2><p>No blocked change to review. After a blocked sync, reload this page within 15 minutes.</p>".to_owned()
    } else {
        "<h2>Bulk changes</h2><p>The server is not configured to block bulk changes.</p>".to_owned()
    };

    Ok(Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><title>{name} - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / <a href="/admin/devices">Devices</a> / {name}</h1>
<table tabindex="0">
<tr><td>Status</td><td>{status} · <a href="/admin#device-{}">View live sync</a></td></tr>
<tr><td>Device ID</td><td><code>{}</code></td></tr>
<tr><td>Enrolled</td><td>{}</td></tr>
<tr><td>Last Seen</td><td>{}</td></tr>
</table>
{revoke_btn}
{approve_section}
<p><a href="/admin/devices">Back to devices</a></p>
</main></body></html>"#,
        path_segment(&device_id),
        html_escape(&device_id),
        format_time(device.enrolled_at),
        format_time(device.last_seen),
        name = html_escape(&device.name),
    )))
}

// --- Revoke ---

async fn revoke_device(
    State(state): State<SharedState>,
    Path(device_id): Path<String>,
) -> Result<Redirect, ServerErrorHtml> {
    let registry = state.devices.clone();
    let revoke_id = device_id.clone();
    state
        .control_io
        .run(move || registry.revoke(&revoke_id))
        .await
        .map_err(|e| ServerErrorHtml(format!("revoke unavailable: {e}")))?
        .map_err(|e| ServerErrorHtml(format!("revoke failed: {e}")))?;
    tracing::info!(
        device = %format_args!("{device_id:.12}"),
        "devices: revoked"
    );
    Ok(Redirect::to(&format!(
        "/admin/devices/{}",
        path_segment(&device_id)
    )))
}

// A bulk action must leave a usable rollback point. The caller holds the vault lock.
async fn recoverable_source(
    state: &SharedState,
    vault: &str,
    hash: &sync_core::hash::FileHash,
) -> Result<sync_core::versioned_root::VersionedRoot, ServerErrorHtml> {
    let source = admin_history_root(state, vault, hash)?;
    crate::api::validate_rollback_snapshot(state, source.clone())
        .await
        .map_err(|_| {
            ServerErrorHtml(
                "Could not verify the current version for rollback. Check storage before retrying."
                    .into(),
            )
        })?;
    Ok(source)
}

// --- One-time bulk-deletion approval ---

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalForm {
    review: String,
    acknowledged: String,
}

async fn approve_deletion(
    State(state): State<SharedState>,
    Path(device_id): Path<String>,
    Form(form): Form<ApprovalForm>,
) -> Result<Redirect, ServerErrorHtml> {
    let stale = || ServerErrorHtml("Review expired or changed. Reload the device page.".into());
    let review = state.guard_reviews.pending(&device_id).ok_or_else(stale)?;
    let target = &review.target;
    let vault_lock = state.vault_lock(&target.vault);
    let _vault_guard = vault_lock.lock().await;
    if form.acknowledged != "yes"
        || form.review != review.id
        || review.approved
        || state.devices.get(&device_id).is_none()
        || state.devices.is_revoked(&device_id)
        || admin_current_root(&state, &target.vault)? != Some(target.current)
    {
        return Err(stale());
    }
    recoverable_source(&state, &target.vault, &target.current).await?;
    if state.devices.is_revoked(&device_id)
        || !state.guard_reviews.approve(&device_id, &form.review)
    {
        return Err(stale());
    }
    tracing::warn!(
        device = %format_args!("{device_id:.12}"),
        vault = %target.vault,
        "devices: approved one reviewed bulk change"
    );
    Ok(Redirect::to(&format!(
        "/admin/devices/{}",
        path_segment(&device_id)
    )))
}

// --- Vault List ---

async fn vault_list(State(state): State<SharedState>) -> Html<String> {
    let vaults_dir = state.layout.base.join("vaults");
    let mut vaults = Vec::new();

    if let Ok(entries) = std::fs::read_dir(&vaults_dir) {
        for entry in entries.filter_map(|e| e.ok()) {
            if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                let name = entry.file_name().to_string_lossy().to_string();
                let status = match state.vaults.try_get_current_root(&name) {
                    Ok(Some(_)) => "Active",
                    Ok(None) => "Empty",
                    Err(error) => {
                        tracing::warn!(vault = %name, error = %error, "admin inventory cannot read current root");
                        "Read error"
                    }
                };
                vaults.push((name, status));
            }
        }
    }
    vaults.sort();

    let rows: String = vaults
        .iter()
        .map(|(name, status)| {
            format!(
                "<tr><td><a href='/admin/vaults/{segment}'>{label}</a></td><td>{status}</td></tr>",
                segment = path_segment(name),
                label = html_escape(name)
            )
        })
        .collect();

    Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><title>Vaults - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / Vaults</h1>
<table tabindex="0">
<tr><th>Vault</th><th>Status</th></tr>
{rows}
</table>
<p><a href="/admin">Back</a></p>
</main></body></html>"#
    ))
}

// --- Vault Detail ---

async fn vault_detail(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
) -> Result<Html<String>, ServerErrorHtml> {
    let current = admin_current_root(&state, &vault_id)?;
    let current_hex = current
        .map(|h| hash_to_hex(&h))
        .unwrap_or_else(|| "none".into());

    // Load each root's metadata so history reads chronologically (roots are
    // stored by hash, not time) and we can offer per-revision "what changed"
    // diffs via parent_hash.
    struct RootMeta {
        hash: String,
        created_ms: u64,
        total_files: u64,
        tree_version: u32,
    }
    let roots_dir = state.layout.vault_roots_dir(&vault_id);
    let mut metas: Vec<RootMeta> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&roots_dir) {
        for entry in entries.filter_map(|e| e.ok()) {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(hash) = name.strip_suffix(".bin") else {
                continue;
            };
            let Ok(h) = sync_core::hash::hex_to_hash(hash) else {
                continue;
            };
            let Ok(r) = admin_history_root(&state, &vault_id, &h) else {
                continue;
            };
            metas.push(RootMeta {
                hash: hash.to_string(),
                created_ms: r.created_ms(),
                total_files: r.total_files(),
                tree_version: r.version(),
            });
        }
    }
    // Newest first; roots without a timestamp sink, tie-broken by hash for
    // stable ordering.
    metas.sort_by(|a, b| b.created_ms.cmp(&a.created_ms).then(a.hash.cmp(&b.hash)));

    let vault_path = path_segment(&vault_id);
    let root_rows: String = metas
        .iter()
        .map(|m| {
            let is_current = m.hash == current_hex;
            let marker = if is_current {
                " <strong>(current)</strong>"
            } else {
                ""
            };
            let rollback = if !is_current {
                format!(
                    r#"<a class="btn-small" href="/admin/vaults/{}/rollback/{}">Review rollback</a> "#,
                    vault_path, m.hash
                )
            } else {
                String::new()
            };
            format!(
                r#"<tr><td>{when}</td><td><code>{hash:.16}…</code>{marker}</td><td>v{version}</td><td>{files}</td><td>{rollback}<a class="btn-small" href="/admin/vaults/{vault}/export/{hash}">export</a></td></tr>"#,
                when = format_time(m.created_ms),
                hash = m.hash,
                marker = marker,
                version = m.tree_version,
                files = m.total_files,
                rollback = rollback,
                vault = vault_path,
            )
        })
        .collect();

    // Reuse the checked head identity rather than issuing a second lossy
    // current-root read while constructing the tree controls.
    let current_version = match current {
        Some(hash) => Some(admin_history_root(&state, &vault_id, &hash)?.version()),
        None => None,
    };
    let fleet = state.devices.fleet_capability("tree-v2");
    let tree_controls = match current_version {
        Some(1) if fleet.ready() => format!(
            r#"<p>Tree v1 · fleet ready ({}/{} devices).</p>
<p>Older sessions will pause until updated. To reverse this change, project the current snapshot back to Tree v1.</p>
<form method="POST" action="/admin/vaults/{vault_path}/tree-v2/activate">
<label><input type="checkbox" name="expected_current" value="{current_hex}" required> I reviewed this version and backed up the vault.</label>
<button type="submit" class="btn-small">Activate Tree v2</button></form>"#,
            fleet.ready_devices, fleet.enrolled_devices,
        ),
        Some(1) => format!(
            "<p>Tree v1 · activation blocked: {}/{} enrolled devices reported tree-v2.</p>",
            fleet.ready_devices, fleet.enrolled_devices,
        ),
        Some(2) => format!(
            r#"<p><strong>Tree v2 active</strong> · fleet readiness {}/{}.</p>
<p>Tree v1 keeps the content and history. Returning to v2 requires support from every enrolled device.</p>
<form method="POST" action="/admin/vaults/{vault_path}/tree-v2/downgrade">
<label><input type="checkbox" name="expected_current" value="{current_hex}" required> I reviewed this version and backed up the vault.</label>
<button type="submit" class="btn-small">Convert to Tree v1</button></form>"#,
            fleet.ready_devices, fleet.enrolled_devices,
        ),
        Some(version) => format!("<p>Unsupported current tree version {version}.</p>"),
        None => "<p>No current tree.</p>".to_owned(),
    };

    Ok(Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><title>{vault_id} - ObsetyNC</title>{CSS}</head>
<body><main>
<h1><a href="/admin">ObsetyNC</a> / <a href="/admin/vaults">Vaults</a> / {vault_id}</h1>
<p>Current root: <code>{:.16}...</code></p>
<h2>Tree format</h2>
{tree_controls}
<h2>Root History</h2>
<p><a class="btn" href="/admin/vaults/{vault_path}/explorer">🔍 Open version explorer</a> &nbsp; browse every version, see changed files (svn-style), and diff them inline — all on one page.</p>
<table tabindex="0">
<tr><th>When</th><th>Root</th><th>Tree</th><th>Files</th><th>Actions</th></tr>
{root_rows}
</table>
<h2>Purge ignored paths</h2>
<p>Preview a one-time removal from the shared snapshot. Other clients may delete local files
on their next sync. Check ignore rules on every device and back up local changes first.</p>
<p>Enter up to 64 patterns separated by lines or commas. For example, <code>target/</code>
matches directories anywhere and <code>*.tmp</code> matches file or directory names.</p>
<form method="POST" action="/admin/vaults/{vault_path}/purge">
<label for="patterns">Patterns to remove</label>
<textarea id="patterns" name="patterns" required maxlength="4096" rows="5" cols="48" placeholder="target/&#10;node_modules/&#10;.git/&#10;*.tmp"></textarea><br>
<button type="submit" class="btn-small">Preview purge</button>
</form>
<p><a href="/admin/vaults">Back to vaults</a></p>
</main></body></html>"#,
        current_hex,
        vault_id = html_escape(&vault_id),
    )))
}

// --- Rollback ---

/// Review the target against the current root; POST checks the same root again.
async fn preview_rollback(
    State(state): State<SharedState>,
    Path((vault_id, target_hex)): Path<(String, String)>,
) -> Result<Html<String>, ServerErrorHtml> {
    let target_hash = sync_core::hash::hex_to_hash(&target_hex)
        .map_err(|_| ServerErrorHtml("invalid target root".into()))?;
    let target_hex = hash_to_hex(&target_hash);
    let target = admin_history_root(&state, &vault_id, &target_hash)?;
    let current = admin_current_root(&state, &vault_id)?;
    let current_hex = current.map(|hash| hash_to_hex(&hash));
    let from = current_hex
        .clone()
        .unwrap_or_else(|| ZERO_HASH_HEX.to_string());
    crate::api::validate_rollback_snapshot(&state, target)
        .await
        .map_err(|_| {
            ServerErrorHtml(
                "Cannot review rollback: snapshot content is unavailable or invalid.".into(),
            )
        })?;
    let axum::Json(diff) = api_diff(
        State(state.clone()),
        Path((vault_id.clone(), from, target_hex.clone())),
    )
    .await?;
    if admin_current_root(&state, &vault_id)? != current {
        return Err(ServerErrorHtml(
            "Current root changed while preparing the review. Return and review again.".into(),
        ));
    }
    let changes = diff
        .get("changes")
        .and_then(|v| v.as_array())
        .ok_or_else(|| ServerErrorHtml("Could not prepare rollback review.".into()))?;
    let mut added = 0usize;
    let mut modified = 0usize;
    let mut deleted = 0usize;
    let mut rows = String::new();
    for change in changes {
        let status = match change.get("s").and_then(|v| v.as_str()) {
            Some("A") => {
                added += 1;
                "Add"
            }
            Some("M") => {
                modified += 1;
                "Change"
            }
            Some("D") => {
                deleted += 1;
                "Delete"
            }
            _ => return Err(ServerErrorHtml("Invalid rollback review.".into())),
        };
        let path = change
            .get("path")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ServerErrorHtml("Invalid rollback review.".into()))?;
        rows.push_str(&format!(
            "<li><strong>{status}</strong> {}</li>",
            html_escape(path)
        ));
    }
    let vault_path = path_segment(&vault_id);
    let current_label = current_hex.as_deref().unwrap_or("none");
    let action = if current == Some(target_hash) {
        "<p>This snapshot is already current.</p>".to_string()
    } else {
        format!(
            r#"<form method="POST" action="/admin/vaults/{vault_path}/rollback">
<input type="hidden" name="root_hash" value="{target_hex}">
<input type="hidden" name="expected_current" value="{current_label}">
<label><input type="checkbox" name="acknowledged" value="yes" required> I reviewed these changes and want to change the server snapshot.</label>
<p><button class="btn-danger btn" type="submit">Confirm rollback</button></p></form>"#
        )
    };
    Ok(Html(format!(
        r#"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Review rollback</title>{CSS}</head><body><main>
<h1>Review rollback</h1><p>Vault: {vault}</p>
<p>Current: <code>{current_label}</code><br>Target: <code>{target_hex}</code></p>
<p>This changes the server snapshot; connected devices may receive these changes on their next sync. Local pending edits may need conflict resolution.</p>
<p><strong>{added} added · {modified} changed · {deleted} deleted</strong></p>
<p>Paths below compare file content. Metadata-only changes are not listed; renames appear as a deletion and an addition.</p>
<ul>{rows}</ul>
<p><a href="/admin/vaults/{vault_path}">Cancel and return to history</a></p>{action}
</main></body></html>"#,
        vault = html_escape(&vault_id)
    )))
}

#[derive(serde::Deserialize)]
struct RollbackForm {
    root_hash: String,
    expected_current: String,
    acknowledged: String,
}

async fn rollback_vault(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    Form(form): Form<RollbackForm>,
) -> Result<Redirect, ServerErrorHtml> {
    if form.acknowledged != "yes" {
        return Err(ServerErrorHtml(
            "Review and acknowledge the rollback before continuing.".into(),
        ));
    }
    let hash = sync_core::hash::hex_to_hash(&form.root_hash)
        .map_err(|_| ServerErrorHtml("invalid hash".into()))?;

    // Same per-vault write lock as put_root — a rollback racing an in-flight
    // push is the same lost-update bug in admin clothing.
    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;
    let root = admin_history_root(&state, &vault_id, &hash)?;

    // An explicit rollback may replace a known current root (or an actually
    // absent one), but must not erase an unreadable root/receipt head.
    let expected = if form.expected_current == "none" {
        None
    } else {
        Some(
            sync_core::hash::hex_to_hash(&form.expected_current)
                .map_err(|_| ServerErrorHtml("invalid expected current root".into()))?,
        )
    };
    if admin_current_root(&state, &vault_id)? != expected {
        return Err(ServerErrorHtml(
            "current root changed; review rollback again".into(),
        ));
    }

    if root.version() == sync_core::versioned_root::TREE_V2 {
        let fleet = state.devices.fleet_capability("tree-v2");
        if !fleet.ready() {
            return Err(ServerErrorHtml(format!(
                "cannot roll back to Tree v2: only {}/{} enrolled devices are ready",
                fleet.ready_devices, fleet.enrolled_devices
            )));
        }
    }

    crate::api::validate_rollback_snapshot(&state, root)
        .await
        .map_err(|error| ServerErrorHtml(format!("rollback snapshot invalid: {error}")))?;

    state
        .vaults
        .set_current_root(&vault_id, &hash)
        .map_err(|e| ServerErrorHtml(format!("rollback failed: {}", e)))?;
    state.notify_root_changed(&vault_id, &hash_to_hex(&hash));

    Ok(Redirect::to(&format!(
        "/admin/vaults/{}",
        path_segment(&vault_id)
    )))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TreeChange {
    expected_current: String,
}

async fn activate_tree_v2(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    Form(form): Form<TreeChange>,
) -> Result<Redirect, ServerErrorHtml> {
    project_tree_version(
        state,
        vault_id,
        sync_core::versioned_root::TREE_V2,
        &form.expected_current,
    )
    .await
}

async fn downgrade_tree_v2(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    Form(form): Form<TreeChange>,
) -> Result<Redirect, ServerErrorHtml> {
    project_tree_version(
        state,
        vault_id,
        sync_core::versioned_root::TREE_V1,
        &form.expected_current,
    )
    .await
}

/// Explicit, copy-on-write tree-format transition. File entries and content
/// objects are preserved byte-for-byte; a new immutable index/root is linked
/// to the previous current root, so both activation and downgrade remain
/// visible and reversible in history.
async fn project_tree_version(
    state: SharedState,
    vault_id: String,
    target_version: u32,
    expected_current: &str,
) -> Result<Redirect, ServerErrorHtml> {
    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;

    if target_version == sync_core::versioned_root::TREE_V2 {
        let fleet = state.devices.fleet_capability("tree-v2");
        if !fleet.ready() {
            return Err(ServerErrorHtml(format!(
                "Tree v2 activation blocked: {}/{} enrolled devices reported support",
                fleet.ready_devices, fleet.enrolled_devices
            )));
        }
    }

    let current_hash = admin_current_root(&state, &vault_id)?
        .ok_or_else(|| ServerErrorHtml("vault has no current root".into()))?;
    if hash_to_hex(&current_hash) != expected_current {
        return Err(ServerErrorHtml(
            "Current root changed. Review the tree format again.".into(),
        ));
    }
    let current_root = recoverable_source(&state, &vault_id, &current_hash).await?;
    if current_root.version() == target_version {
        return Ok(Redirect::to(&format!(
            "/admin/vaults/{}",
            path_segment(&vault_id)
        )));
    }

    let mut projected = crate::bridge::run_project_root_version(
        state.storage_writer.clone(),
        current_root,
        target_version,
        "admin-tree-migration".into(),
    )
    .await
    .map_err(|error| ServerErrorHtml(format!("tree projection failed: {error}")))?;
    projected.set_history_metadata(
        admin_unix_time_ms(),
        Some(current_hash),
        "admin-tree-migration",
    );
    let projected_hash = projected.hash();
    let projected_bytes = projected
        .serialize()
        .map_err(|error| ServerErrorHtml(format!("serialize projected root: {error}")))?;
    state
        .vaults
        .store_root(&vault_id, &projected_hash, &projected_bytes)
        .map_err(|error| ServerErrorHtml(format!("store projected root: {error}")))?;
    state
        .vaults
        .set_current_root(&vault_id, &projected_hash)
        .map_err(|error| ServerErrorHtml(format!("set projected root current: {error}")))?;
    state.notify_root_changed(&vault_id, &hash_to_hex(&projected_hash));

    tracing::warn!(
        vault = %vault_id,
        from = %&hash_to_hex(&current_hash)[..16],
        to = %&hash_to_hex(&projected_hash)[..16],
        tree_version = target_version,
        "admin changed current tree format without changing file content"
    );
    Ok(Redirect::to(&format!(
        "/admin/vaults/{}",
        path_segment(&vault_id)
    )))
}

fn admin_unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

// --- Purge ignored paths (Slice 2b) ---

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PurgeForm {
    patterns: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfirmPurgeForm {
    review: String,
    acknowledged: String,
}

struct PendingPurge {
    vault: String,
    current: sync_core::hash::FileHash,
    patterns: Vec<String>,
    plan: crate::bridge::PurgePlan,
    expires: std::time::Instant,
}

// Keep the immutable inputs server-side. A restart invalidates all reviews.
type PurgeMap = std::collections::HashMap<String, PendingPurge>;

#[derive(Default)]
pub(crate) struct PurgeReviews(std::sync::Mutex<PurgeMap>);

impl PurgeReviews {
    fn active(&self) -> Result<std::sync::MutexGuard<'_, PurgeMap>, ServerErrorHtml> {
        let mut reviews = self
            .0
            .lock()
            .map_err(|_| ServerErrorHtml("Purge reviews unavailable.".into()))?;
        let now = std::time::Instant::now();
        reviews.retain(|_, review| review.expires > now);
        Ok(reviews)
    }
}

/// Read a pinned snapshot without holding up pushes during the scan.
async fn purge_vault(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    Form(form): Form<PurgeForm>,
) -> Result<Html<String>, ServerErrorHtml> {
    if form.patterns.len() > 4096 {
        return Err(ServerErrorHtml("Purge patterns exceed 4096 bytes.".into()));
    }
    let patterns: Vec<String> = form
        .patterns
        .split(['\n', ','])
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
        .map(str::to_owned)
        .collect();
    if patterns.is_empty()
        || patterns.len() > 64
        || patterns.iter().any(|s| s.chars().any(char::is_control))
    {
        return Err(ServerErrorHtml(
            "Enter 1 to 64 valid purge patterns.".into(),
        ));
    }

    let current_hash = admin_current_root(&state, &vault_id)?
        .ok_or_else(|| ServerErrorHtml("vault has no current root".into()))?;
    let current_root = admin_history_root(&state, &vault_id, &current_hash)?;
    let (plan, _) = crate::bridge::run_versioned_purge(
        state.storage_writer.clone(),
        current_root,
        patterns.clone(),
        None,
    )
    .await
    .map_err(ServerErrorHtml)?;
    if admin_current_root(&state, &vault_id)? != Some(current_hash) {
        return Err(ServerErrorHtml(
            "Current root changed. Preview again.".into(),
        ));
    }
    let vault_path = path_segment(&vault_id);
    let rules = html_escape(&patterns.join(", "));
    let removed = plan.removed;
    let kept = plan.kept;
    let shown = plan.examples.len();
    let rows: String = plan
        .examples
        .iter()
        .map(|path| format!("<li><code>{}</code></li>", html_escape(path)))
        .collect();
    let action = if removed == 0 {
        "<p>No matches. Nothing to remove.</p>".to_owned()
    } else {
        let mut reviews = state.purge_reviews.active()?;
        if reviews.len() >= 32 {
            return Err(ServerErrorHtml(
                "Too many pending purge reviews. Try again later.".into(),
            ));
        }
        let id = hex::encode(rand::random::<[u8; 16]>());
        reviews.insert(
            id.clone(),
            PendingPurge {
                vault: vault_id.clone(),
                current: current_hash,
                patterns,
                plan,
                expires: std::time::Instant::now() + std::time::Duration::from_secs(600),
            },
        );
        format!(
            r#"<form method="POST" action="/admin/vaults/{vault_path}/purge/confirm">
<input type="hidden" name="review" value="{id}">
<label><input type="checkbox" name="acknowledged" value="yes" required>
I reviewed the patterns and accept removal of all {removed} matching files, including any not shown.</label>
<button type="submit" class="btn-small btn-danger">Confirm purge</button>
<p>This review expires in 10 minutes.</p></form>"#
        )
    };
    Ok(Html(format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Review purge - ObsetyNC</title>{CSS}
<style>code {{ white-space: break-spaces }}</style></head>
<body><main>
<h1>Review purge</h1>
<p>Vault: {vault}<br>Current root: <code>{current}</code><br>Patterns: <code>{rules}</code></p>
<p><strong>Files to remove: {removed}</strong> · Files to keep: {kept}</p>
<p>This removes matching paths from the shared snapshot. The previous snapshot stays in server history.
<strong>Other clients may delete local files</strong> on their next sync. Back up local changes first.
Confirmation reads the current snapshot to check that it can be restored.</p>
<p>Showing {shown} of {removed} matching paths.</p><ul>{rows}</ul>
<p><a href="/admin/vaults/{vault_path}">Cancel and return to history</a></p>{action}
</main></body></html>"#,
        vault = html_escape(&vault_id),
        current = hash_to_hex(&current_hash),
    )))
}

async fn confirm_purge(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
    Form(form): Form<ConfirmPurgeForm>,
) -> Result<Redirect, ServerErrorHtml> {
    if form.acknowledged != "yes" {
        return Err(ServerErrorHtml(
            "Review and acknowledge the purge first.".into(),
        ));
    }
    // Serialize with put_root and rollback, including the final plan check.
    let vault_lock = state.vault_lock(&vault_id);
    let _vault_guard = vault_lock.lock().await;
    let review = state
        .purge_reviews
        .active()?
        .remove(&form.review)
        .filter(|review| review.vault == vault_id)
        .ok_or_else(|| ServerErrorHtml("Purge review missing or expired. Preview again.".into()))?;
    let current_hash = review.current;
    if admin_current_root(&state, &vault_id)? != Some(current_hash) {
        return Err(ServerErrorHtml(
            "Current root changed. Preview again.".into(),
        ));
    }
    let current_root = recoverable_source(&state, &vault_id, &current_hash).await?;
    let (plan, new_root) = crate::bridge::run_versioned_purge(
        state.storage_writer.clone(),
        current_root,
        review.patterns,
        Some(review.plan),
    )
    .await
    .map_err(ServerErrorHtml)?;
    let mut new_root = new_root.ok_or_else(|| ServerErrorHtml("Missing purge result.".into()))?;
    let removed = plan.removed;
    let kept = plan.kept;

    // Link the new root to the one it descends from so history stays a chain.
    // (parent_hash is metadata, not part of the content hash.)
    new_root.set_history_metadata(admin_unix_time_ms(), Some(current_hash), "admin-purge");
    let new_bytes = new_root
        .serialize()
        .map_err(|error| ServerErrorHtml(format!("serialize purged root: {error}")))?;
    let new_hash = new_root.hash();

    state
        .vaults
        .store_root(&vault_id, &new_hash, &new_bytes)
        .map_err(|e| ServerErrorHtml(format!("store root failed: {}", e)))?;

    state
        .vaults
        .set_current_root(&vault_id, &new_hash)
        .map_err(|e| {
            ServerErrorHtml(format!(
                "Purge publication uncertain. Check the current root and history before retrying. {e}"
            ))
        })?;
    state.notify_root_changed(&vault_id, &hash_to_hex(&new_hash));

    tracing::warn!(
        vault = %vault_id,
        removed,
        kept,
        root = %&hash_to_hex(&new_hash)[..16],
        parent = %&hash_to_hex(&current_hash)[..16],
        "admin purge: removed ignored paths from current root (reversible via rollback)"
    );

    Ok(Redirect::to(&format!(
        "/admin/vaults/{}",
        path_segment(&vault_id)
    )))
}

// --- Vault export ---

// The permit lives in the blocking task and then in the response stream. A
// disconnected client cannot free capacity while its archive is still built.
static EXPORT_PERMITS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
const EXPORT_FREE_RESERVE: u64 = 16 * 1024 * 1024;

fn estimate_export_bytes<'a>(entries: impl Iterator<Item = (&'a str, u64)>) -> Result<u64, String> {
    fn padded(value: u64) -> Option<u64> {
        value.checked_add(511).map(|size| size / 512 * 512)
    }
    let mut total = 1024u64; // tar end blocks
    for (path, size) in entries {
        // Conservatively allow a GNU long-name header for every entry.
        let name = u64::try_from(path.len()).map_err(|_| "export size overflow")?;
        total = total
            .checked_add(512)
            .and_then(|v| v.checked_add(padded(size)?))
            .and_then(|v| v.checked_add(512))
            .and_then(|v| v.checked_add(padded(name.checked_add(1)?)?))
            .ok_or("export size overflow")?;
    }
    Ok(total)
}

#[cfg(unix)]
fn export_available_bytes(path: &std::path::Path) -> Result<u64, String> {
    let stat = rustix::fs::statvfs(path).map_err(|_| "cannot verify free space for export")?;
    stat.f_bavail
        .checked_mul(stat.f_frsize)
        .ok_or_else(|| "cannot verify free space for export".into())
}

#[cfg(not(unix))]
fn export_available_bytes(_path: &std::path::Path) -> Result<u64, String> {
    Err("cannot verify free space for export on this platform".into())
}

/// Wire shape of a stored large-file manifest. The plugin serializes chunk
/// hashes as hex STRINGS and the server stores the JSON verbatim, so the export
/// must decode that — not `content_store::FileManifest`, whose `[u8;32]` hash
/// fields reject a hex string ("expected an array of length 32").
#[derive(serde::Deserialize)]
struct WireManifest {
    total_size: u64,
    chunks: Vec<WireChunk>,
}

#[derive(serde::Deserialize)]
struct WireChunk {
    hash: String,
    offset: u64,
    size: u32,
}

/// Verify the full file, copying it only when it fits the caller's limit.
fn copy_file_content(
    store: &crate::storage_writer::StorageWriter,
    hash: &sync_core::hash::FileHash,
    output: &mut impl std::io::Write,
    limit: u64,
) -> Result<u64, String> {
    use crate::storage_writer::StorageObjectKind;
    if let Some(data) = store
        .read(StorageObjectKind::Content, hash)
        .map_err(|error| error.to_string())?
    {
        let size = data.len() as u64;
        if size <= limit {
            output.write_all(&data).map_err(|e| e.to_string())?;
        }
        return Ok(size);
    }
    let manifest_json = store
        .read(StorageObjectKind::Manifest, hash)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "manifest missing".to_string())?;
    let manifest: WireManifest =
        serde_json::from_slice(&manifest_json).map_err(|e| format!("corrupt manifest: {}", e))?;
    let mut hasher = blake3::Hasher::new();
    let mut expected_offset = 0u64;
    for chunk in &manifest.chunks {
        if chunk.offset != expected_offset {
            return Err("manifest chunk offsets are not contiguous".into());
        }
        let chunk_hash = sync_core::hash::hex_to_hash(&chunk.hash)
            .map_err(|_| format!("bad chunk hash '{}'", chunk.hash))?;
        let bytes = store
            .read(StorageObjectKind::ContentChunk, &chunk_hash)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "chunk missing".to_string())?;
        if bytes.len() != chunk.size as usize {
            return Err("manifest chunk size mismatch".into());
        }
        expected_offset = expected_offset
            .checked_add(u64::from(chunk.size))
            .filter(|end| *end <= manifest.total_size)
            .ok_or_else(|| "manifest chunks exceed declared size".to_string())?;
        hasher.update(&bytes);
        if manifest.total_size <= limit {
            output.write_all(&bytes).map_err(|e| e.to_string())?;
        }
    }
    if expected_offset != manifest.total_size || hasher.finalize().as_bytes() != hash {
        return Err("manifest content does not match its file hash".into());
    }
    Ok(expected_offset)
}

/// GET /admin/vaults/{vault_id}/export/{root_hash} — download the vault as
/// it looked at any root in history, as a tar archive. Small files come
/// straight from the blob store; chunked large files are reassembled from
/// their FastCDC manifests one chunk at a time. The archive is streamed from
/// a temporary file after every entry has passed content verification.
async fn export_vault(
    State(state): State<SharedState>,
    Path((vault_id, root_hash)): Path<(String, String)>,
) -> Result<axum::response::Response, ServerErrorHtml> {
    export_vault_with_limit(
        state,
        vault_id,
        root_hash,
        &EXPORT_PERMITS,
        export_available_bytes,
    )
    .await
}

async fn export_vault_with_limit(
    state: SharedState,
    vault_id: String,
    root_hash: String,
    permits: &'static tokio::sync::Semaphore,
    available_bytes: fn(&std::path::Path) -> Result<u64, String>,
) -> Result<axum::response::Response, ServerErrorHtml> {
    use futures_util::StreamExt;
    let permit = permits
        .try_acquire()
        .map_err(|_| ServerErrorHtml("another export is in progress".into()))?;
    let hash = sync_core::hash::hex_to_hash(&root_hash)
        .map_err(|_| ServerErrorHtml("invalid root hash".into()))?;
    let root = admin_history_root(&state, &vault_id, &hash)?;

    let entries = crate::bridge::run_versioned_list_entries(state.storage_writer.clone(), root)
        .await
        .map_err(|e| ServerErrorHtml(format!("failed to list entries: {}", e)))?;

    let layout = state.layout.clone();
    let object_store = state.storage_writer.clone();
    let file_count = entries.len();
    let estimated = estimate_export_bytes(
        entries
            .iter()
            .map(|entry| (entry.path.as_str(), entry.size_bytes)),
    )
    .map_err(ServerErrorHtml)?;
    let (tar_file, permit) = object_store
        .run_blocking(move |object_store| -> Result<_, String> {
            use std::io::{Seek, Write};

            // Use the data filesystem. The anonymous file is removed by the OS
            // on task failure, disconnect, or process exit.
            let tmp_dir = layout.base.join(".export-tmp");
            std::fs::create_dir_all(&tmp_dir).map_err(|e| e.to_string())?;
            let required = estimated
                .checked_add(EXPORT_FREE_RESERVE)
                .ok_or("export size overflow")?;
            if available_bytes(&tmp_dir)? < required {
                return Err("insufficient free space for export".into());
            }
            let tmp = tempfile::tempfile_in(&tmp_dir).map_err(|e| e.to_string())?;
            let mut builder = tar::Builder::new(&tmp);

            for entry in &entries {
                let mut header = tar::Header::new_gnu();
                header.set_mode(0o644);
                header.set_mtime(entry.mtime_ms / 1000);
                let mut member = builder
                    .append_writer(&mut header, &entry.path)
                    .map_err(|e| format!("{}: tar header: {e}", entry.path))?;
                let actual =
                    copy_file_content(&object_store, &entry.hash, &mut member, entry.size_bytes)
                        .map_err(|e| format!("{}: {e}", entry.path))?;
                if actual != entry.size_bytes {
                    return Err(format!("{}: export entry size mismatch", entry.path));
                }
                member
                    .finish()
                    .map_err(|e| format!("{}: tar append: {e}", entry.path))?;
            }

            let mut inner = builder.into_inner().map_err(|e| e.to_string())?;
            inner.flush().map_err(|e| e.to_string())?;
            let mut file = tmp;
            file.seek(std::io::SeekFrom::Start(0))
                .map_err(|e| e.to_string())?;
            Ok((file, permit))
        })
        .await
        .map_err(|e| ServerErrorHtml(format!("export task failed: {e}")))?
        .map_err(ServerErrorHtml)?;

    tracing::info!(
        vault = %vault_id,
        root = %&root_hash[..root_hash.len().min(16)],
        files = file_count,
        "admin export served"
    );

    let stream =
        tokio_util::io::ReaderStream::new(tokio::fs::File::from_std(tar_file)).map(move |item| {
            let _keep_permit = &permit;
            item
        });
    let filename = format!("{}-{}.tar", vault_id, &root_hash[..root_hash.len().min(8)]);
    Ok((
        StatusCode::OK,
        [
            (
                axum::http::header::CONTENT_TYPE,
                "application/x-tar".to_string(),
            ),
            (
                axum::http::header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}\"", filename),
            ),
        ],
        axum::body::Body::from_stream(stream),
    )
        .into_response())
}

// --- Error type for HTML pages ---

#[derive(Debug)]
struct ServerErrorHtml(String);

impl IntoResponse for ServerErrorHtml {
    fn into_response(self) -> axum::response::Response {
        // Human-facing HTML, machine-truthful status: these pages used to
        // ship with 200 OK, which made scripted admin calls (export, curl'd
        // rollbacks) impossible to error-check.
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Html(format!(
                r#"<!DOCTYPE html>
<html lang="en"><head><title>Error - ObsetyNC</title>{CSS}</head>
<body><main>
<h1>Error</h1>
<p class="error">{}</p>
<p><a href="/admin">Back to dashboard</a></p>
</main></body></html>"#,
                html_escape(&self.0)
            )),
        )
            .into_response()
    }
}

// --- Helpers ---

fn is_recent(timestamp_ms: u64) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    now.saturating_sub(timestamp_ms) < 5 * 60 * 1000 // 5 minutes
}

fn format_time(timestamp_ms: u64) -> String {
    if timestamp_ms == 0 {
        return "never".into();
    }
    let secs = timestamp_ms / 1000;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let ago = now.saturating_sub(secs);
    if ago < 60 {
        "just now".into()
    } else if ago < 3600 {
        format!("{} min ago", ago / 60)
    } else if ago < 86400 {
        format!("{} hours ago", ago / 3600)
    } else {
        format!("{} days ago", ago / 86400)
    }
}

fn format_bytes(n: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;
    if n >= GB {
        format!("{:.2} GB", n as f64 / GB as f64)
    } else if n >= MB {
        format!("{:.1} MB", n as f64 / MB as f64)
    } else if n >= KB {
        format!("{} KB", n / KB)
    } else {
        format!("{} B", n)
    }
}

fn format_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    let days = secs / 86400;
    let hours = (secs % 86400) / 3600;
    let mins = (secs % 3600) / 60;
    let s = secs % 60;
    if days > 0 {
        format!("{}d {}h", days, hours)
    } else if hours > 0 {
        format!("{}h {}m", hours, mins)
    } else if mins > 0 {
        format!("{}m {}s", mins, s)
    } else {
        format!("{}s", s)
    }
}

/// Sum regular files for an explicitly requested storage measurement. Any
/// unreadable part makes the category unavailable instead of reporting zero.
fn dir_stats(path: &std::path::Path) -> std::io::Result<(u64, u64)> {
    dir_stats_except(path, &[])
}

fn dir_stats_except(path: &std::path::Path, skip_dirs: &[&str]) -> std::io::Result<(u64, u64)> {
    let mut bytes: u64 = 0;
    let mut count: u64 = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let (b, c) = if kind.is_file() {
            (entry.metadata()?.len(), 1)
        } else if kind.is_dir() {
            if skip_dirs.iter().any(|name| entry.file_name() == *name) {
                continue;
            }
            dir_stats(&entry.path())?
        } else {
            // Do not follow symlinks or special files.
            continue;
        };
        bytes = bytes
            .checked_add(b)
            .ok_or_else(|| std::io::Error::other("storage byte count overflow"))?;
        count = count
            .checked_add(c)
            .ok_or_else(|| std::io::Error::other("storage file count overflow"))?;
    }
    Ok((bytes, count))
}

fn admin_history_root(
    state: &SharedState,
    vault_id: &str,
    hash: &sync_core::hash::FileHash,
) -> Result<sync_core::versioned_root::VersionedRoot, ServerErrorHtml> {
    let bytes = state
        .vaults
        .try_get_root(vault_id, hash)
        .map_err(|error| ServerErrorHtml(format!("history root read failed: {error}")))?
        .ok_or_else(|| ServerErrorHtml("root not found in history".into()))?;
    let root = sync_core::versioned_root::VersionedRoot::deserialize(&bytes)
        .map_err(|error| ServerErrorHtml(format!("corrupt history root: {error}")))?;
    if root.vault_id() != vault_id || root.hash() != *hash {
        return Err(ServerErrorHtml("history root identity mismatch".into()));
    }
    Ok(root)
}

fn admin_current_root(
    state: &SharedState,
    vault_id: &str,
) -> Result<Option<sync_core::hash::FileHash>, ServerErrorHtml> {
    state
        .vaults
        .try_get_current_root(vault_id)
        .map_err(|error| ServerErrorHtml(format!("current root read failed: {error}")))
}

#[derive(Debug, PartialEq, Eq)]
enum CurrentRootStats {
    Empty,
    Available {
        bytes: u64,
        modified_ms: Option<u64>,
    },
    ReadError,
}

/// Only used in the explicitly requested blocking measurement.
fn current_root_stats(state: &SharedState, vault_id: &str) -> CurrentRootStats {
    let hash = match state.vaults.try_get_current_root(vault_id) {
        Ok(Some(hash)) => hash,
        Ok(None) => return CurrentRootStats::Empty,
        Err(_) => return CurrentRootStats::ReadError,
    };
    match std::fs::metadata(state.layout.vault_root_path(vault_id, &hash)) {
        Ok(metadata) if metadata.is_file() => CurrentRootStats::Available {
            bytes: metadata.len(),
            modified_ms: metadata
                .modified()
                .ok()
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .and_then(|duration| u64::try_from(duration.as_millis()).ok()),
        },
        _ => CurrentRootStats::ReadError,
    }
}

// --- Version diff viewer (svn-like: file summary + per-file drill-down) ---

const ZERO_HASH_HEX: &str = "0000000000000000000000000000000000000000000000000000000000000000";

fn path_segment(value: &str) -> percent_encoding::PercentEncode<'_> {
    const ESCAPED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(value, ESCAPED)
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// GET /admin/vaults/{vault}/api/diff/{from}/{to} — JSON list of file changes
/// (added / modified / deleted) between two roots. Diffing flattened entry maps
/// (not compute_deltas) yields BOTH the old and new hash per modified file, so
/// the explorer can diff each file directly. fetch()-driven; no navigation.
async fn api_diff(
    State(state): State<SharedState>,
    Path((vault_id, from_hex, to_hex)): Path<(String, String, String)>,
) -> Result<axum::Json<serde_json::Value>, ServerErrorHtml> {
    let load = |hex: &str| -> Result<sync_core::versioned_root::VersionedRoot, ServerErrorHtml> {
        let hash = sync_core::hash::hex_to_hash(hex)
            .map_err(|_| ServerErrorHtml("invalid root hash".into()))?;
        admin_history_root(&state, &vault_id, &hash)
    };
    let to_root = load(&to_hex)?;
    let from_entries = if from_hex == ZERO_HASH_HEX {
        Vec::new()
    } else {
        crate::bridge::run_versioned_list_entries(state.storage_writer.clone(), load(&from_hex)?)
            .await
            .map_err(|e| ServerErrorHtml(format!("list from-root: {e}")))?
    };
    let to_entries =
        crate::bridge::run_versioned_list_entries(state.storage_writer.clone(), to_root)
            .await
            .map_err(|e| ServerErrorHtml(format!("list to-root: {}", e)))?;

    use std::collections::BTreeMap;
    let from_map: BTreeMap<&str, &sync_core::chunk::FileEntry> =
        from_entries.iter().map(|e| (e.path.as_str(), e)).collect();
    let to_map: BTreeMap<&str, &sync_core::chunk::FileEntry> =
        to_entries.iter().map(|e| (e.path.as_str(), e)).collect();

    struct Change<'a> {
        status: char,
        path: &'a str,
        old: Option<&'a sync_core::chunk::FileEntry>,
        new: Option<&'a sync_core::chunk::FileEntry>,
    }
    let mut changes: Vec<Change> = Vec::new();
    for (path, to_e) in &to_map {
        match from_map.get(path) {
            None => changes.push(Change {
                status: 'A',
                path,
                old: None,
                new: Some(to_e),
            }),
            Some(from_e) if from_e.hash != to_e.hash => changes.push(Change {
                status: 'M',
                path,
                old: Some(from_e),
                new: Some(to_e),
            }),
            Some(_) => {}
        }
    }
    for (path, from_e) in &from_map {
        if !to_map.contains_key(path) {
            changes.push(Change {
                status: 'D',
                path,
                old: Some(from_e),
                new: None,
            });
        }
    }
    changes.sort_by(|a, b| a.path.cmp(b.path));

    // Reuse the selected pair's diff. Count new file sizes for additions
    // and modifications; a deletion has no new content. On overflow leave
    // the byte count unknown and keep the complete comparison available.
    let bytes = changes
        .iter()
        .filter_map(|c| c.new)
        .try_fold(0u64, |sum, entry| sum.checked_add(entry.size_bytes));
    let rows: Vec<serde_json::Value> = changes
        .iter()
        .map(|c| {
            serde_json::json!({
                "s": c.status.to_string(),
                "path": c.path,
                "old": c
                    .old
                    .map(|e| hash_to_hex(&e.hash))
                    .unwrap_or_else(|| ZERO_HASH_HEX.to_string()),
                "new": c
                    .new
                    .map(|e| hash_to_hex(&e.hash))
                    .unwrap_or_else(|| ZERO_HASH_HEX.to_string()),
            })
        })
        .collect();

    Ok(axum::Json(serde_json::json!({
        "total": rows.len(),
        "bytes": bytes,
        "changes": rows,
    })))
}

/// GET /admin/vaults/{vault}/api/filediff/{old}/{new} — JSON unified line diff
/// of one file between two content hashes. A zero hash = "absent on that side"
/// (add = all-inserts, delete = all-removes). Read BY HASH → no traversal; the
/// explorer supplies the display path itself.
async fn api_filediff(
    State(state): State<SharedState>,
    Path((_vault_id, old_hex, new_hex)): Path<(String, String, String)>,
) -> Result<axum::Json<serde_json::Value>, ServerErrorHtml> {
    const MAX_DIFF_BYTES: u64 = 2 * 1024 * 1024;
    let ((old_size, old), (new_size, new)) = state
        .storage_writer
        .run_blocking(move |store| {
            let read = |hex: &str| -> Result<(u64, Vec<u8>), String> {
                let mut data = Vec::new();
                let size = if hex == ZERO_HASH_HEX {
                    0
                } else {
                    let hash = sync_core::hash::hex_to_hash(hex)
                        .map_err(|_| "invalid hash".to_string())?;
                    copy_file_content(&store, &hash, &mut data, MAX_DIFF_BYTES)?
                };
                Ok((size, data))
            };
            Ok::<_, String>((read(&old_hex)?, read(&new_hex)?))
        })
        .await
        .map_err(|e| ServerErrorHtml(format!("diff task failed: {e}")))?
        .map_err(ServerErrorHtml)?;

    let val = if old_size > MAX_DIFF_BYTES || new_size > MAX_DIFF_BYTES {
        serde_json::json!({
            "kind": "toolarge",
            "msg": format!(
                "File too large to diff inline ({} → {}).",
                format_bytes(old_size),
                format_bytes(new_size)
            ),
        })
    } else {
        match (std::str::from_utf8(&old), std::str::from_utf8(&new)) {
            (Ok(a), Ok(b)) => {
                let unified = similar::TextDiff::from_lines(a, b)
                    .unified_diff()
                    .context_radius(3)
                    .header("before", "after")
                    .to_string();
                if unified.trim().is_empty() {
                    serde_json::json!({
                        "kind": "same",
                        "msg": "No textual differences (metadata-only change).",
                    })
                } else {
                    serde_json::json!({ "kind": "text", "unified": unified })
                }
            }
            _ => serde_json::json!({
                "kind": "binary",
                "msg": format!(
                    "Binary file — content not shown ({} → {}).",
                    format_bytes(old_size),
                    format_bytes(new_size)
                ),
            }),
        }
    };
    Ok(axum::Json(val))
}

/// Download a verified historical text copy without modifying the vault.
async fn download_history_copy(
    State(state): State<SharedState>,
    Path((vault_id, root_hex, content_hex)): Path<(String, String, String)>,
) -> Result<axum::response::Response, ServerErrorHtml> {
    const LIMIT: u64 = 65_536;
    let root_hash = sync_core::hash::hex_to_hash(&root_hex)
        .map_err(|_| ServerErrorHtml("Invalid snapshot.".into()))?;
    let content_hash = sync_core::hash::hex_to_hash(&content_hex)
        .map_err(|_| ServerErrorHtml("Invalid file.".into()))?;
    let root = admin_history_root(&state, &vault_id, &root_hash)?;
    let entries = crate::bridge::run_validate_versioned_root(state.storage_writer.clone(), root)
        .await
        .map_err(|_| ServerErrorHtml("Snapshot is unavailable.".into()))?;
    let entry = entries
        .iter()
        .find(|entry| {
            let path = entry.path.to_ascii_lowercase();
            entry.hash == content_hash
                && entry.size_bytes <= LIMIT
                && (path.ends_with(".md") || path.ends_with(".txt"))
        })
        .ok_or_else(|| ServerErrorHtml("Text copy is unavailable or exceeds 64 KiB.".into()))?;
    let expected_size = entry.size_bytes;
    let suffix = if entry.path.to_ascii_lowercase().ends_with(".md") {
        "md"
    } else {
        "txt"
    };
    let bytes = state
        .storage_writer
        .run_blocking(move |store| {
            let mut bytes = Vec::new();
            let size = copy_file_content(&store, &content_hash, &mut bytes, LIMIT)?;
            if size != expected_size
                || sync_core::hash::hash_bytes(&bytes) != content_hash
                || std::str::from_utf8(&bytes).is_err()
            {
                return Err("Historical text could not be verified.".to_string());
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| ServerErrorHtml("Text copy is unavailable.".into()))?
        .map_err(|_| ServerErrorHtml("Historical text could not be verified.".into()))?;
    Ok((
        [
            (axum::http::header::CONTENT_TYPE, "application/octet-stream"),
            (
                axum::http::header::CONTENT_DISPOSITION,
                if suffix == "md" {
                    "attachment; filename=\"restored-note.md\""
                } else {
                    "attachment; filename=\"restored-note.txt\""
                },
            ),
            (axum::http::header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (axum::http::header::CACHE_CONTROL, "no-store"),
        ],
        bytes,
    )
        .into_response())
}

/// GET /admin/vaults/{vault}/explorer — single-page, three-pane history + diff
/// browser: versions → changed files (svn A/M/D) → unified line diff, all in one
/// page (fetch-driven, no navigation). Monospace = Meslo Nerd Font.
async fn explorer(
    State(state): State<SharedState>,
    Path(vault_id): Path<String>,
) -> Result<Html<String>, ServerErrorHtml> {
    let current_hex = admin_current_root(&state, &vault_id)?
        .map(|h| hash_to_hex(&h))
        .unwrap_or_default();

    struct Meta {
        hash: String,
        created_ms: u64,
        total_files: u64,
        parent: Option<String>,
        tree_version: u32,
    }
    let roots_dir = state.layout.vault_roots_dir(&vault_id);
    let mut metas: Vec<Meta> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&roots_dir) {
        for entry in entries.filter_map(|e| e.ok()) {
            let name = entry.file_name().to_string_lossy().to_string();
            let Some(hash) = name.strip_suffix(".bin") else {
                continue;
            };
            let Ok(h) = sync_core::hash::hex_to_hash(hash) else {
                continue;
            };
            let Ok(r) = admin_history_root(&state, &vault_id, &h) else {
                continue;
            };
            metas.push(Meta {
                hash: hash.to_string(),
                created_ms: r.created_ms(),
                total_files: r.total_files(),
                parent: r.parent_hash().map(|p| hash_to_hex(&p)),
                tree_version: r.version(),
            });
        }
    }
    metas.sort_by(|a, b| b.created_ms.cmp(&a.created_ms).then(a.hash.cmp(&b.hash)));

    let versions: Vec<serde_json::Value> = metas
        .iter()
        .map(|m| {
            serde_json::json!({
                "hash": m.hash,
                "short": &m.hash[..m.hash.len().min(12)],
                "parent": m.parent,
                "files": m.total_files,
                "tree": m.tree_version,
                "when": format_time(m.created_ms),
                "current": m.hash == current_hex,
            })
        })
        .collect();
    let versions_json = serde_json::to_string(&versions).unwrap_or_else(|_| "[]".into());
    let page = EXPLORER_HTML
        .replace("__CSS__", CSS)
        .replace("__VERSIONS_JSON__", &versions_json)
        .replace("__ZERO__", ZERO_HASH_HEX)
        .split("__VAULT_H__")
        .map(|part| part.replace("__VAULT_PATH__", &path_segment(&vault_id).to_string()))
        .collect::<Vec<_>>()
        .join(&html_escape(&vault_id));
    Ok(Html(page))
}

const EXPLORER_HTML: &str = r##"<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>__VAULT_H__ — explorer</title>
__CSS__
<style>
html, body { height: 100%; }
main.browser { height: 100%; max-width: none; padding: 0; display: flex; flex-direction: column; font-size: .9375rem; }
.top { padding: .5rem 1rem; display: flex; align-items: center; flex-wrap: wrap; gap: .25rem 1rem; border-bottom: 1px solid var(--rule); }
.top h1 { margin: 0; font-size: 1.125rem; }
.explorer { flex: 1; display: flex; min-height: 0; }
.pane { overflow: auto; min-width: 0; scroll-padding-top: 3rem; border-right: 1px solid var(--rule); }
.pane.versions { flex: 0 0 min(28%, 23rem); }
.pane.files { flex: 0 0 min(30%, 27rem); }
.pane.diff { flex: 1; border-right: none; }
.ph, .fhead { margin: 0; padding: .6rem .875rem; background: var(--paper); border-bottom: 1px solid var(--rule); }
.ph { font-size: .9375rem; position: sticky; top: 0; }
.ver, .frow { display: flex; width: 100%; text-align: left; background: var(--bg); color: inherit; border: 0; border-bottom: 1px solid var(--rule); padding: .625rem .875rem; gap: .5rem; }
.ver { flex-direction: column; gap: .125rem; }
.frow { align-items: center; white-space: nowrap; }
.ver:hover, .frow:hover { background: var(--paper); }
.ver.sel, .frow.sel { background: var(--tint); box-shadow: inset 4px 0 var(--accent); }
.ver:focus-visible, .frow:focus-visible, .pane:focus-visible { outline-offset: -3px; }
.when, .chc, .hint, .count, .fhead, .vstat { font-size: .875rem; }
.when, .chc, .hint, .count, .l-m { color: var(--soft); }
.pane .hint, .count { padding: .625rem .875rem; }
.vhash { font: .8125rem/1.45 var(--mono); word-break: break-all; }
.vstat { color: var(--accent); }
.st, .cur { font-weight: 700; }
.cur, .s-A .st { color: var(--ok); }
.s-M .st { color: var(--warn); }
.s-D .st { color: var(--danger); }
.fp { overflow: hidden; text-overflow: ellipsis; }
.diffbox { padding-block: .375rem; font: .875rem/1.5 var(--mono); }
.diffbox span { display: block; white-space: pre; padding-inline: .875rem; }
.l-a { background: var(--green); color: var(--ok); }
.l-d { background: var(--red); color: var(--danger); }
.l-h { background: var(--tint); color: var(--accent); }
@media (max-width: 800px) {
  html, body, main.browser { height: auto; }
  .explorer { flex-direction: column; }
  .pane.versions, .pane.files, .pane.diff { flex: none; width: 100%; border-right: 0; border-bottom: 1px solid var(--rule); }
  .pane.versions, .pane.files { max-height: 18rem; }
  .pane.diff { min-height: 16rem; max-height: 70vh; }
}
</style></head><body><main class="browser">
<div class="top"><a id="vault-home" href="/admin/vaults/__VAULT_PATH__">← __VAULT_H__</a><h1>Version explorer</h1><span class="hint">Select a version, then a file</span></div>
<div class="explorer">
  <div class="pane versions"><h2 class="ph">Versions</h2><div id="versions"></div></div>
  <div class="pane files"><h2 class="ph">Changed files</h2><div id="files"><div class="hint">select a version</div></div></div>
  <div class="pane diff" tabindex="0" role="region" aria-label="File comparison"><h2 class="ph">Diff</h2><div id="diff"><div class="hint">select a file</div></div></div>
</div>
</main>
<script>
const vaultPath=document.getElementById("vault-home").getAttribute("href");
const VERSIONS=__VERSIONS_JSON__;
const ZERO="__ZERO__";
let cachedDiff,versionRequest,fileRequest,selectedVersion;
let CHANGES=[];
function E(id){return document.getElementById(id);}
function esc(s){return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");}
function api(p){return vaultPath+p;}
function renderVersions(){
  E("versions").innerHTML=VERSIONS.map(function(v,i){
    return '<button type="button" class="ver" aria-pressed="false" data-i="'+i+'"><span class="when">'+esc(v.when)+(v.current?' <span class="cur">(current)</span>':'')+
      '</span><span class="vhash">'+esc(v.hash)+'</span><span class="vstat" id="vs'+i+'">'+v.files+' files total</span></button>';
  }).join("");
  E("versions").addEventListener("click",function(ev){
    const d=ev.target.closest(".ver"); if(d) selectVersion(+d.dataset.i,d);
  });
}
async function selectVersion(i,node){
  document.querySelectorAll(".ver.sel").forEach(function(e){e.classList.remove("sel");e.setAttribute("aria-pressed","false");});
  node.classList.add("sel"); node.setAttribute("aria-pressed","true");
  versionRequest?.abort();
  fileRequest?.abort();
  const request=versionRequest=new AbortController();
  const v=selectedVersion=VERSIONS[i];
  E("diff").innerHTML='<div class="hint">select a file</div>';
  E("files").innerHTML='<div class="hint">loading…</div>';
  const from=v.parent||ZERO;
  try{
    const r=await fetch(api("/api/diff/"+from+"/"+v.hash),{signal:request.signal});
    if(request.signal.aborted)return;
    if(!r.ok){E("files").innerHTML='<div class="hint">failed to load changes</div>';return;}
    const changes=await r.json();
    if(request.signal.aborted)return;
    const bytes=Number.isSafeInteger(changes.bytes)?fmtBytes(changes.bytes)+" added or updated":"size unavailable";
    const changed=changes.total===1?"1 file changed":changes.total+" files changed";
    E("vs"+i).textContent=changed+" · "+bytes+" · "+v.files+" total";
    renderFiles(changes);
  }catch(e){if(!request.signal.aborted)E("files").innerHTML='<div class="hint">error loading changes</div>';}
}
function renderFiles(d){
  CHANGES=d.changes||[];
  if(!d.total){E("files").innerHTML='<div class="hint">no file changes in this version</div>';return;}
  let html='<div class="count">'+d.total+' changed files</div>';
  html+=CHANGES.map(function(c,i){
    return '<button type="button" class="frow s-'+esc(c.s)+'" aria-pressed="false" data-i="'+i+'"><span class="st">'+esc(c.s)+'</span><span class="fp" title="'+esc(c.path)+'">'+esc(c.path)+'</span></button>';
  }).join("");
  E("files").innerHTML=html;
}
function fileEvent(ev){
  const r=ev.target.closest(".frow"); if(!r) return;
  const c=CHANGES[+r.dataset.i]; if(c) showDiff(c,r);
}
async function showDiff(c,r){
  document.querySelectorAll(".frow.sel").forEach(function(e){e.classList.remove("sel");e.setAttribute("aria-pressed","false");});
  r.classList.add("sel"); r.setAttribute("aria-pressed","true");
  const key=c.old+"_"+c.new;
  fileRequest?.abort();
  const copyRoot=c.new===ZERO?selectedVersion?.parent:selectedVersion?.hash;
  const copyHash=c.new===ZERO?c.old:c.new;
  const canCopy=/\.(md|txt)$/i.test(c.path) && /^[0-9a-f]{64}$/.test(copyRoot||"") && /^[0-9a-f]{64}$/.test(copyHash||"") && copyHash!==ZERO;
  const copyLink=canCopy?' · <a target="_blank" rel="noopener" href="'+api("/copy/"+copyRoot+"/"+copyHash)+'">Download text copy (up to 64 KiB; opens a new tab on error)</a>':'';
  const header='<div class="fhead">'+esc(c.path)+copyLink;
  if(cachedDiff?.key===key){E("diff").innerHTML=header+cachedDiff.suffix;return;}
  const request=fileRequest=new AbortController();
  const plainHead=header+'</div>';
  E("diff").innerHTML=plainHead+'<div class="hint">loading…</div>';
  try{
    const rr=await fetch(api("/api/filediff/"+c.old+"/"+c.new),{signal:request.signal});
    if(request.signal.aborted)return;
    if(!rr.ok){E("diff").innerHTML=plainHead+'<div class="hint">failed to load diff</div>';return;}
    const d=await rr.json();
    if(request.signal.aborted)return;
    let chc='',body;
    if(d.kind==="text"){
      let add=0,del=0;
      const lines=d.unified.split("\n");
      for(let k=0;k<lines.length;k++){
        const l=lines[k];
        if(l.startsWith("+++")||l.startsWith("---"))continue;
        if(l.startsWith("+"))add+=l.length-1; else if(l.startsWith("-"))del+=l.length-1;
      }
      chc=' <span class="chc">+'+add+' / −'+del+' chars</span>';
      body=colorize(d.unified);
    }else{body='<div class="hint">'+esc(d.msg||d.kind)+'</div>';}
    cachedDiff={key,suffix:chc+'</div>'+body};
    E("diff").innerHTML=header+cachedDiff.suffix;
  }catch(e){if(!request.signal.aborted)E("diff").innerHTML=plainHead+'<div class="hint">error loading diff</div>';}
}
function colorize(u){
  let out='<div class="diffbox">';
  const lines=u.split("\n");
  for(let k=0;k<lines.length;k++){
    const line=lines[k];
    const cls=line.startsWith("@@")?"h":(line.startsWith("+++")||line.startsWith("---"))?"m":line.startsWith("+")?"a":line.startsWith("-")?"d":"c";
    out+='<span class="l-'+cls+'">'+esc(line.length?line:" ")+'</span>';
  }
  return out+"</div>";
}
function fmtBytes(n){if(n>=1048576)return (n/1048576).toFixed(1)+" MB";if(n>=1024)return (n/1024).toFixed(0)+" KB";return n+" B";}
E("files").addEventListener("click",fileEvent);
renderVersions();
</script></body></html>"##;

const CSS: &str = r#"<meta name="viewport" content="width=device-width, initial-scale=1"><style>
:root {
  color-scheme: light dark;
  --bg: #fff; --paper: #f5f5f8; --ink: #23212c; --soft: #59566b; --rule: #dedde5;
  --accent: #6241ba; --tint: #f0ebff; --warn: #8b440c;
  --ok: #14674d; --green: #e6f5ee; --danger: #a52c46; --red: #ffebef;
  --mono: ui-monospace, Menlo, Consolas, monospace;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #1d1d23; --paper: #26262f; --ink: #f1eff9; --soft: #c1bdce; --rule: #454451;
    --accent: #c8b7ff; --tint: #3a2f5c; --warn: #ffca86;
    --ok: #89e0bf; --green: #133b31; --danger: #ffb1bc; --red: #50222f;
  }
}
* { box-sizing: border-box; }
body {
  margin: 0; background: var(--bg); color: var(--ink);
  font: 100%/1.53 -apple-system, BlinkMacSystemFont, "Segoe UI", "Noto Sans", sans-serif;
  overflow-wrap: anywhere; font-variant-numeric: tabular-nums;
}
main { margin: auto; max-width: 62rem; padding: clamp(1rem, 3vw, 2rem); }
h1, h2 { line-height: 1.25; letter-spacing: -.025em; }
h1 { margin: 0 0 1rem; font-size: clamp(1.375rem, 4vw, 2rem); }
h2 { margin: 1.75rem 0 .75rem; font-size: 1.25rem; }
a { color: var(--accent); font-weight: 600; text-underline-offset: .2em; }
a, button { cursor: pointer; }
a, button, input, textarea { max-width: 100%; }
button, input, textarea { font: inherit; color: inherit; accent-color: var(--accent); }
label { display: block; font-weight: 600; }
input[type=text], textarea { width: min(100%, 32rem); padding: .625rem .75rem; background: var(--paper); border: 1px solid var(--soft); border-radius: .5rem; }
input::placeholder, textarea::placeholder { color: var(--soft); opacity: 1; }
input[type=checkbox] { width: 1.25rem; height: 1.25rem; vertical-align: middle; }
:focus-visible { outline: 3px solid var(--ink); outline-offset: 3px; }
table { display: block; width: 100%; overflow-x: auto; border-collapse: collapse; margin-block: 1rem; overflow-wrap: normal; }
th, td { padding: .625rem .75rem; text-align: left; border: 1px solid var(--rule); }
th { background: var(--paper); }
code { font: .9em var(--mono); background: var(--paper); padding: .125rem .375rem; border-radius: .25rem; overflow-wrap: anywhere; }
.code { font-size: 1.375rem; letter-spacing: .08em; }
.btn, .btn-small {
  display: inline-flex; align-items: center; justify-content: center; text-align: center;
  font-weight: 600; padding: .625rem 1rem; border-radius: .5rem; text-decoration: none;
  background: var(--accent); color: var(--bg); border: 1px solid transparent;
}
.btn-small { margin-block: .2rem; padding: .375rem .75rem; font-size: .9375rem; background: var(--tint); color: var(--accent); border-color: currentColor; }
.btn-danger { background: var(--danger); color: var(--bg); }
.btn:hover, .btn-small:hover { text-decoration: underline; text-underline-offset: .2em; }
.success { background: var(--green); color: var(--ok); padding: 1rem; border-radius: .5rem; }
.enrollment { max-width: 34rem; }
.enrollment input[type=text] { width: 100%; }
.enrollment p { margin: .4rem 0 1rem; color: var(--soft); }
.enrollment fieldset { min-width: 0; margin: 1.5rem 0; padding: 1rem; border: 1px solid var(--rule); border-radius: .5rem; }
.enrollment legend { font-weight: 650; font-size: 1.125rem; }
.pairing { display: grid; grid-template-columns: minmax(0, 20rem) minmax(0, 1fr); align-items: center; gap: 1.5rem; }
.pairing h2 { margin-top: 0; }
.pairing p:last-child { color: var(--soft); }
.enrollment-qr { display: block; width: min(100%, 20rem); height: auto; margin: auto; background: white; }
.enrollment-details dt { font-weight: 600; }
.enrollment-details dd { margin: 0 0 .75rem; }
#manual-setup { margin-block: 1rem; }
#manual-setup summary { padding-block: .625rem; color: var(--accent); font-weight: 600; cursor: pointer; }
#enrollment-setup { width: 100%; font-family: var(--mono); overflow-wrap: anywhere; }
#copy-status { margin-inline-start: .5rem; }
@media (max-width: 44rem) {
  .pairing { grid-template-columns: minmax(0, 1fr); gap: 1rem; }
}
.error { color: var(--danger); }
.kpi-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: .75rem; margin-block: 1rem; }
.kpi { border: 1px solid var(--rule); border-radius: .625rem; padding: .875rem; background: var(--paper); }
.kpi-label, .kpi-sub { color: var(--soft); font-size: .875rem; font-weight: 500; }
.kpi-val { font-size: 1.25rem; font-weight: 650; color: var(--accent); }
.kpi-sub { display: block; }
@media (max-width: 800px), (pointer: coarse) {
  a, button, input[type=text], label { min-height: 44px; }
  a, button { min-width: 44px; }
  a { display: inline-flex; align-items: center; }
  label { padding-block: .625rem; }
  .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
</style>"#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ServerConfig;
    use crate::state::AppState;
    use crate::storage::StorageLayout;
    use std::sync::Arc;
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn wire_manifest_decodes_plugin_hex_hashes() {
        // The exact shape the plugin uploads (hashes as hex strings) — the
        // strict content_store::FileManifest ([u8;32]) rejects this, which is
        // what broke the export. WireManifest must accept it, and each hex
        // chunk hash must convert back to a 32-byte hash for the chunk path.
        let json = br#"{
            "file_hash": "5142e2d80264df76ec6936a5ae124aa037f4303cceb705e76b096b2657e2d8c8",
            "total_size": 4096,
            "chunks": [
                {"hash": "5142e2d80264df76ec6936a5ae124aa037f4303cceb705e76b096b2657e2d8c8", "offset": 0, "size": 4096}
            ]
        }"#;
        let m: WireManifest = serde_json::from_slice(json).unwrap();
        assert_eq!(m.total_size, 4096);
        assert_eq!(m.chunks.len(), 1);
        assert!(sync_core::hash::hex_to_hash(&m.chunks[0].hash).is_ok());
    }

    #[tokio::test]
    async fn chunked_file_copy_verifies_all_bytes_even_when_output_is_skipped() {
        use crate::storage::write_blob;
        use sync_core::hash::hash_bytes;
        let (_dir, state, _) = current_root_fixture();
        let hash = hash_bytes(b"abcdef");
        let mut chunks = Vec::new();
        for (offset, bytes) in [(0, b"abc"), (3, b"def")] {
            let chunk_hash = hash_bytes(bytes);
            write_blob(&state.layout.content_chunk_path(&chunk_hash), bytes).unwrap();
            chunks.push(
                serde_json::json!({"hash": hash_to_hex(&chunk_hash), "offset": offset, "size": 3}),
            );
        }
        let path = state.layout.content_manifest_path(&hash);
        let mut manifest =
            serde_json::json!({"file_hash": hash_to_hex(&hash), "total_size": 6, "chunks": chunks});
        write_blob(&path, &serde_json::to_vec(&manifest).unwrap()).unwrap();
        let mut output = Vec::new();
        assert_eq!(
            copy_file_content(&state.storage_writer, &hash, &mut output, 5).unwrap(),
            6
        );
        assert!(output.is_empty());
        assert_eq!(
            copy_file_content(&state.storage_writer, &hash, &mut output, 6).unwrap(),
            6
        );
        assert_eq!(output, b"abcdef");
        manifest["total_size"] = u64::MAX.into();
        write_blob(&path, &serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert!(copy_file_content(&state.storage_writer, &hash, &mut std::io::sink(), 5).is_err());
    }

    #[test]
    fn html_escape_neutralizes_markup() {
        assert_eq!(
            html_escape("<a href=\"x\">&y"),
            "&lt;a href=&quot;x&quot;&gt;&amp;y"
        );
    }

    async fn submit_device(state: SharedState, body: &str) -> (StatusCode, String) {
        use axum::{body::Body, http::Request};
        use tower::ServiceExt;
        let response = admin_router(state)
            .oneshot(
                Request::post("/admin/devices/new")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Body::from(body.to_owned()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 512 * 1024)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn add_device_suggests_only_unambiguous_valid_vault_ids() {
        let (_dir, state, _) = current_root_fixture();
        state.layout.ensure_vault("historical/nonportable").unwrap();
        let hint = axum::Extension(SyncUrlHint("http://sync-home:37182".into()));
        let page = new_device_form(State(state.clone()), Some(hint)).await.0;
        assert!(page.contains(r#"name="sync_url" value="http://sync-home:37182""#));
        assert!(page.contains(r#"name="vault_id" value="read-error""#));
        assert!(!page.contains(r#"<option value="~"#));
        state.layout.ensure_vault("second.vault").unwrap();
        let page = new_device_form(State(state), None).await.0;
        assert!(page.contains(r#"name="sync_url" value="""#));
        assert!(page.contains(r#"name="vault_id" value="""#));
        assert!(page.contains(r#"<option value="second.vault">"#));
    }

    #[tokio::test]
    async fn manual_device_form_and_scripts_still_only_need_a_device_name() {
        let (_dir, state, _) = current_root_fixture();
        for body in [
            "device_name=Desktop",
            "device_name=Legacy&sync_url=&vault_id=",
            "device_name=Manual&setup=manual&sync_url=http://bad:pw@server&vault_id=invalid!",
        ] {
            let (status, page) = submit_device(state.clone(), body).await;
            assert_eq!(status, StatusCode::OK);
            let code = page
                .split_once(r#"<code class="code">"#)
                .unwrap()
                .1
                .split_once("</code>")
                .unwrap()
                .0;
            assert!(state.layout.enrollment_path(code).exists());
            assert!(!page.contains(r#"class="enrollment-qr""#));
            assert!(!page.contains(r#"id="enrollment-setup""#));
            assert!(!page.contains("bad:pw"));
        }
    }

    #[tokio::test]
    async fn invalid_qr_input_never_issues_a_code_or_echoes_credentials() {
        let (_dir, state, _) = current_root_fixture();
        for body in [
            "device_name=Phone&setup=qr",
            "device_name=Phone&sync_url=http://bad:pw@server&vault_id=notes",
            "device_name=Phone&sync_url=http://server&vault_id=../bad",
            "device_name=Phone&sync_url=http://server",
            "device_name=Phone&vault_id=notes",
            "device_name=Phone&setup=other",
        ] {
            let (status, page) = submit_device(state.clone(), body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(!page.contains("bad:pw"));
        }
        let path = state.layout.enrollment_path("ABCD-1234");
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            0
        );
    }

    #[tokio::test]
    async fn qr_and_copy_use_one_code_and_the_public_server_key_without_markup_injection() {
        let (_dir, state, _) = current_root_fixture();
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("device_name", "Ева </textarea><script>&\"")
            .append_pair("sync_url", "https://Notes.EXAMPLE/prefix/")
            .append_pair("vault_id", "read-error")
            .finish();
        let (status, page) = submit_device(state.clone(), &body).await;
        assert_eq!(status, StatusCode::OK);
        assert!(page.contains(r#"<svg class="enrollment-qr""#));
        assert!(page.contains(r#"id="copy-setup""#));
        assert!(page.contains(COPY_SETUP_SCRIPT));
        assert_eq!(page.matches("<script>").count(), 1);
        assert_eq!(page.matches("</textarea>").count(), 1);
        let text = page
            .split_once(r#"<textarea id="enrollment-setup" readonly"#)
            .unwrap()
            .1
            .split_once('>')
            .unwrap()
            .1
            .split_once("</textarea>")
            .unwrap()
            .0;
        let json = text
            .replace("&quot;", "\"")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&amp;", "&");
        let setup: serde_json::Value = serde_json::from_str(&json).unwrap();
        let code = setup["code"].as_str().unwrap();
        assert!(page.contains(&format!(r#"<code class="code">{code}</code>"#)));
        let stored: enrollment::EnrollmentInfo =
            serde_json::from_slice(&std::fs::read(state.layout.enrollment_path(code)).unwrap())
                .unwrap();
        assert_eq!(
            setup,
            serde_json::json!({
                "obsetync":1, "server":"https://notes.example/prefix", "vault":"read-error",
                "name":"Ева </textarea><script>&\"", "code":stored.code, "key":state.server_box_pub,
                "expires": stored.expires_at / 1000,
            })
        );
        assert_eq!(stored.expires_at - stored.created_at, 600_000);
        assert!(!page.contains(&stored.bearer_token));
        assert!(!page.contains("bearer_token"));
    }

    #[tokio::test]
    async fn setup_over_the_byte_limit_keeps_the_manual_code() {
        let (_dir, state, _) = current_root_fixture();
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("device_name", &"\"".repeat(128))
            .append_pair(
                "sync_url",
                &format!("https://example.org/{}", "a".repeat(492)),
            )
            .append_pair("vault_id", &"v".repeat(128))
            .append_pair("setup", "qr")
            .finish();
        let (status, page) = submit_device(state, &body).await;
        assert_eq!(status, StatusCode::OK);
        assert!(page.contains("Enter the details manually"));
        assert!(page.contains(r#"<code class="code">"#));
        assert!(!page.contains(r#"id="copy-setup""#));
    }

    #[tokio::test]
    async fn admin_rejects_invalid_names_before_issuing_codes() {
        let (_dir, state, _) = current_root_fixture();
        let form = new_device_form(State(state.clone()), None).await.0;
        assert!(form.contains("Create enrollment code"));
        for name in [" ", " iPhone", "iPhone ", "iPhone\n", "\u{feff}"] {
            let response = create_device(
                State(state.clone()),
                Form(NewDeviceForm {
                    device_name: name.into(),
                    ..Default::default()
                }),
            )
            .await
            .into_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let path = state.layout.enrollment_path("ABCD-1234");
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            0
        );
        let page = create_device(
            State(state.clone()),
            Form(NewDeviceForm {
                device_name: "iPad Paris".into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .0;
        for expected in [
            "Enrollment code created",
            "10 minutes",
            "Device Name",
            "Connect",
            "Verify the server key",
            "show-box-pub",
        ] {
            assert!(page.contains(expected), "{expected}");
        }
        assert!(!page.contains("Certificate"));
    }

    #[tokio::test]
    async fn admin_device_names_render_as_text_on_every_page() {
        let (_dir, state, _) = current_root_fixture();
        let name = "iPad <Paris> & bureau";
        state
            .devices
            .register("ipad", name, &"b".repeat(64))
            .unwrap();
        let pages = [
            create_device(
                State(state.clone()),
                Form(NewDeviceForm {
                    device_name: name.into(),
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
            dashboard(State(state.clone())).await,
            device_list(State(state.clone())).await,
            device_detail(State(state), Path("ipad".into()))
                .await
                .unwrap(),
        ];
        assert!(pages[2].0.contains("/admin#device-ipad"));
        assert!(pages[3].0.contains("/admin#device-ipad"));
        for Html(page) in pages {
            assert!(page.contains("iPad &lt;Paris&gt; &amp; bureau"));
            assert!(!page.contains(name));
        }
    }

    #[tokio::test]
    async fn vault_labels_and_links_preserve_the_original_identifier() {
        let (_dir, state, _) = current_root_fixture();
        let vault = "Paris & <A>#?__VAULT_H__";
        let escaped = "Paris &amp; &lt;A&gt;#?__VAULT_H__";
        let path = "/admin/vaults/Paris%20%26%20%3CA%3E%23%3F__VAULT_H__";
        for Html(page) in [
            vault_detail(State(state.clone()), Path(vault.into()))
                .await
                .unwrap(),
            explorer(State(state), Path(vault.into())).await.unwrap(),
        ] {
            assert!(page.contains(escaped));
            assert!(page.contains(path));
            assert!(!page.contains(vault));
        }
    }

    #[test]
    fn format_bytes_units() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1 KB");
        assert_eq!(format_bytes(2048), "2 KB");
        // 1.5 MB
        assert_eq!(format_bytes(1024 * 1024 + 512 * 1024), "1.5 MB");
        // 2 GB exact
        assert_eq!(format_bytes(2u64 * 1024 * 1024 * 1024), "2.00 GB");
    }

    #[test]
    fn format_bytes_boundary_kb_lower() {
        // 1023 B stays in bytes; 1024 B promotes to KB.
        assert_eq!(format_bytes(1023), "1023 B");
        assert_eq!(format_bytes(1024), "1 KB");
    }

    #[test]
    fn format_duration_buckets() {
        assert_eq!(format_duration(Duration::from_secs(5)), "5s");
        assert_eq!(format_duration(Duration::from_secs(75)), "1m 15s");
        assert_eq!(
            format_duration(Duration::from_secs(3 * 3600 + 14 * 60)),
            "3h 14m"
        );
        assert_eq!(
            format_duration(Duration::from_secs(2 * 86400 + 5 * 3600)),
            "2d 5h"
        );
    }

    #[test]
    fn format_time_zero_is_never() {
        assert_eq!(format_time(0), "never");
    }

    #[test]
    fn format_time_recent_is_just_now() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert_eq!(format_time(now_ms), "just now");
    }

    #[test]
    fn format_time_minutes_ago() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        // 5 minutes ago.
        let five_min = now_ms - 5 * 60 * 1000;
        let s = format_time(five_min);
        assert!(s.ends_with(" min ago"), "got: {}", s);
    }

    #[test]
    fn is_recent_threshold_is_five_minutes() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        assert!(is_recent(now_ms));
        assert!(is_recent(now_ms - 4 * 60 * 1000));
        // Older than 5 minutes — must be considered offline.
        assert!(!is_recent(now_ms - 10 * 60 * 1000));
    }

    #[tokio::test]
    async fn maintenance_is_read_only_and_states_missing_capacity_data() {
        let Html(page) = maintenance().await;
        assert!(page.contains("Free filesystem space and backup health are not available"));
        assert!(page.contains("No automatic cleanup"));
        assert!(page.contains("method=\"POST\" action=\"/admin/maintenance/scan\""));
    }

    #[test]
    fn dir_stats_returns_error_for_missing_dir() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("absent");
        assert!(dir_stats(&missing).is_err());
    }

    #[test]
    fn dir_stats_recurses_and_sums() {
        let dir = tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("a.bin"), b"hello").unwrap(); // 5
        std::fs::create_dir_all(root.join("sub/sub2")).unwrap();
        std::fs::write(root.join("sub/b.bin"), b"world!").unwrap(); // 6
        std::fs::write(root.join("sub/sub2/c.bin"), b"x").unwrap(); // 1

        let (bytes, count) = dir_stats(root).unwrap();
        assert_eq!(count, 3);
        assert_eq!(bytes, 5 + 6 + 1);
    }

    #[test]
    fn dir_stats_empty_dir_zero() {
        let dir = tempdir().unwrap();
        assert_eq!(dir_stats(dir.path()).unwrap(), (0, 0));
    }

    #[tokio::test]
    async fn dashboard_skips_and_explicit_scan_counts_object_storage() {
        let dir = tempdir().unwrap();
        let layout = StorageLayout::new(dir.path());
        layout.init_directories().unwrap();
        crate::box_key::init_box_keypair(&layout).unwrap();
        let state = Arc::new(AppState::new(ServerConfig::new(dir.path().to_path_buf())));
        let (initial_bytes, initial_files) = dir_stats(&layout.object_segments_dir()).unwrap();
        std::fs::write(layout.object_segment_path(91), [0; 64]).unwrap();
        std::fs::write(layout.object_segment_index_path(91), [0; 16]).unwrap();
        std::fs::write(dir.path().join("content/legacy"), [0; 20]).unwrap();
        std::fs::write(dir.path().join("content/manifests/large"), [0; 11]).unwrap();
        std::fs::write(dir.path().join("content/chunks/part"), [0; 13]).unwrap();
        let Html(page) = dashboard(State(state.clone())).await;
        assert!(page.contains("Refresh dashboard"));
        assert!(!page.contains("http-equiv=\"refresh\""));
        assert!(page.contains("Not measured"));
        assert!(!page.contains("Small-file blobs</td>"));
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let (status, Html(page)) = maintenance_scan_with_permit(state.clone(), permits).await;
        assert_eq!(status, StatusCode::OK);
        assert!(page.contains("Small-file blobs</td><td>1</td><td>20 B"));
        assert!(page.contains("Large-file manifests</td><td>1</td><td>11 B"));
        assert!(page.contains("Large-file sub-chunks</td><td>1</td><td>13 B"));
        assert!(page.contains(&format!(
            "Packed segments and indexes</td><td>{}</td><td>{}",
            initial_files + 2,
            format_bytes(initial_bytes + 80)
        )));
        assert!(page.contains(&format!(
            "Observed total: {}.",
            format_bytes(initial_bytes + 124)
        )));
        std::fs::remove_dir_all(dir.path().join("content/manifests")).unwrap();
        let (_, Html(partial)) = maintenance_scan_with_permit(state, permits).await;
        assert!(partial.contains("Observed total: Unavailable"));
        assert!(partial.contains("Large-file manifests</td><td>Unavailable</td><td>Unavailable"));
        assert!(partial.contains("Small-file blobs</td><td>1</td><td>20 B"));
    }

    #[tokio::test]
    async fn storage_scan_rejects_duplicate_and_releases_admission() {
        let (_dir, state, _) = current_root_fixture();
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let held = permits.try_acquire().unwrap();
        let (status, Html(page)) = maintenance_scan_with_permit(state.clone(), permits).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(page.contains("already running"));
        drop(held);
        let (status, _) = maintenance_scan_with_permit(state, permits).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(permits.available_permits(), 1);
    }

    #[tokio::test]
    async fn dashboard_reports_unavailable_vault_list() {
        let (dir, state, _) = current_root_fixture();
        std::fs::remove_dir_all(dir.path().join("vaults")).unwrap();
        let Html(page) = dashboard(State(state.clone())).await;
        assert!(page.contains("Vault list unavailable."));
        assert!(page.contains("Vaults</div><div class=\"kpi-val\">Unavailable"));
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let (_, Html(scan)) = maintenance_scan_with_permit(state, permits).await;
        assert!(scan.contains("Vault list unavailable."));
    }

    fn current_root_fixture() -> (tempfile::TempDir, SharedState, sync_core::hash::FileHash) {
        let dir = tempdir().unwrap();
        let layout = StorageLayout::new(dir.path());
        layout.init_directories().unwrap();
        crate::box_key::init_box_keypair(&layout).unwrap();
        crate::devices::register_device(&layout, "device", "Desktop", &"a".repeat(64)).unwrap();
        let state = Arc::new(AppState::new(ServerConfig::new(dir.path().to_path_buf())));
        let root = sync_core::versioned_root::empty_root(
            sync_core::versioned_root::TREE_V1,
            "read-error",
            "device",
        )
        .unwrap();
        let hash = root.hash();
        state
            .vaults
            .store_root("read-error", &hash, &root.serialize().unwrap())
            .unwrap();
        state.vaults.set_current_root("read-error", &hash).unwrap();
        state
            .devices
            .report_capabilities("device", [4; 32], Some("read-error"), &["tree-v2".into()])
            .unwrap();
        (dir, state, hash)
    }

    #[tokio::test]
    async fn device_approval_needs_a_current_exact_review() {
        let (_dir, state, hash) = current_root_fixture();
        let device = "device";
        let target = crate::guard::GuardTarget {
            vault: "read-error".into(),
            current: hash,
            result: [3; 32],
            merge_input: None,
        };
        let scan = crate::guard::GuardScan {
            deletions: 1,
            examples: vec![("Remove", "<x>.md".into())],
            ..Default::default()
        };
        let show = || device_detail(State(state.clone()), Path(device.into()));
        assert!(!show().await.unwrap().0.contains("approve-deletion"));
        assert!(!state.guard_reviews.allow_or_hold(device, &target, &scan));
        let page = show().await.unwrap().0;
        assert!(page.contains("approve-deletion") && page.contains("&lt;x&gt;.md"));
        assert!(page.contains(&hash_to_hex(&target.result)) && !page.contains("<x>"));
        let id = state.guard_reviews.pending(device).unwrap().id;
        let approve = |review: &str, acknowledged: &str| {
            approve_deletion(
                State(state.clone()),
                Path(device.into()),
                Form(ApprovalForm {
                    review: review.into(),
                    acknowledged: acknowledged.into(),
                }),
            )
        };
        assert!(approve("old", "yes").await.is_err());
        assert!(approve(&id, "no").await.is_err());
        assert!(approve(&id, "yes").await.is_ok());
        assert!(approve(&id, "yes").await.is_err());
        assert!(state.guard_reviews.allow_or_hold(device, &target, &scan));

        let stale = crate::guard::GuardTarget {
            current: [5; 32],
            ..target
        };
        assert!(!state.guard_reviews.allow_or_hold(device, &stale, &scan));
        let stale_id = state.guard_reviews.pending(device).unwrap().id;
        assert!(!show().await.unwrap().0.contains("approve-deletion"));
        assert!(approve(&stale_id, "yes").await.is_err());
        assert!(!state.guard_reviews.allow_or_hold(device, &stale, &scan));
    }

    #[tokio::test]
    async fn bulk_actions_require_a_readable_rollback_point() {
        let (_dir, state, _) = current_root_fixture();
        let vault = "read-error";
        let root = sync_core::versioned_root::build_root(
            &state.storage_writer,
            vec![sync_core::chunk::FileEntry::new(
                "gone.tmp".into(),
                [1; 32],
                1,
                1,
            )],
            1,
            vault,
            "device",
        )
        .await
        .unwrap();
        let head = root.hash();
        state
            .vaults
            .store_root(vault, &head, &root.serialize().unwrap())
            .unwrap();
        state.vaults.set_current_root(vault, &head).unwrap();
        let target = crate::guard::GuardTarget {
            vault: vault.into(),
            current: head,
            result: [9; 32],
            merge_input: None,
        };
        let reviews = &state.guard_reviews;
        assert!(!reviews.allow_or_hold("device", &target, &Default::default()));
        let result = approve_deletion(
            State(state.clone()),
            Path("device".into()),
            Form(ApprovalForm {
                review: reviews.pending("device").unwrap().id,
                acknowledged: "yes".into(),
            }),
        )
        .await;
        assert!(result.unwrap_err().0.contains("rollback"));
        assert!(!reviews.pending("device").unwrap().approved);
        let page = purge_vault(
            State(state.clone()),
            Path(vault.into()),
            Form(PurgeForm {
                patterns: "*.tmp".into(),
            }),
        )
        .await
        .unwrap()
        .0;
        let review = page
            .split_once("name=\"review\" value=\"")
            .unwrap()
            .1
            .split('"')
            .next()
            .unwrap();
        let result = confirm_purge(
            State(state.clone()),
            Path(vault.into()),
            Form(ConfirmPurgeForm {
                review: review.into(),
                acknowledged: "yes".into(),
            }),
        )
        .await;
        assert!(result.unwrap_err().0.contains("rollback"));
        assert_eq!(state.vaults.get_current_root(vault), Some(head));
    }

    #[tokio::test]
    async fn purge_requires_the_reviewed_head_and_all_matches_for_both_tree_formats() {
        use crate::storage_writer::{DurableObject, StorageObjectKind};
        use sync_core::{chunk::FileEntry, hash::hash_bytes, versioned_root::build_root};

        for version in [1, 2] {
            let (_dir, state, old) = current_root_fixture();
            let vault = "read-error";
            let hash = hash_bytes(b"x");
            let stored = state
                .storage_writer
                .store_batch(vec![DurableObject {
                    kind: StorageObjectKind::Content,
                    hash,
                    bytes: b"x".to_vec(),
                }])
                .await
                .unwrap();
            assert!(stored.into_iter().all(|result| result.is_ok()));
            let mut rows: Vec<_> = (0..20)
                .map(|i| FileEntry::new(format!("a&{i:02}.tmp"), hash, 1, 1))
                .collect();
            rows.push(FileEntry::new("x.tmp".into(), hash, 1, 1));
            rows.push(FileEntry::new("y.md".into(), hash, 1, 1));
            let root = build_root(&state.storage_writer, rows, version, vault, "device")
                .await
                .unwrap();
            let head = root.hash();
            state
                .vaults
                .store_root(vault, &head, &root.serialize().unwrap())
                .unwrap();
            state.vaults.set_current_root(vault, &head).unwrap();
            let roots = || {
                std::fs::read_dir(state.layout.vault_roots_dir(vault))
                    .unwrap()
                    .count()
            };
            let before = roots();
            let preview = |patterns: &str| {
                purge_vault(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(PurgeForm {
                        patterns: patterns.into(),
                    }),
                )
            };
            let confirm = |review: &str, ack: &str| {
                confirm_purge(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(ConfirmPurgeForm {
                        review: review.into(),
                        acknowledged: ack.into(),
                    }),
                )
            };
            let review_id = |html: &str| {
                html.split_once("name=\"review\" value=\"")
                    .unwrap()
                    .1
                    .split_once('"')
                    .unwrap()
                    .0
                    .to_owned()
            };

            let empty = preview("absent/").await.unwrap().0;
            assert!(empty.contains("No matches.") && !empty.contains("Confirm purge"));
            let html = preview("*.tmp").await.unwrap().0;
            assert!(html.contains(&hash_to_hex(&head)));
            assert!(html.contains("Files to remove: 21"));
            assert!(html.contains("Showing 20 of 21"));
            assert!(html.contains("Other clients may delete local files"));
            assert!(html.contains("a&amp;00.tmp") && !html.contains("x.tmp"));
            let id = review_id(&html);
            assert!(confirm(&id, "no").await.is_err());
            assert!(
                serde_json::from_value::<ConfirmPurgeForm>(serde_json::json!({
                    "review": id, "acknowledged": "yes", "patterns": "*.md"
                }))
                .is_err()
            );
            assert_eq!(roots(), before);
            assert_eq!(state.vaults.get_current_root(vault), Some(head));
            state.vaults.set_current_root(vault, &old).unwrap();
            assert!(confirm(&id, "yes")
                .await
                .unwrap_err()
                .0
                .contains("root changed"));
            assert_eq!(state.vaults.get_current_root(vault), Some(old));
            state.vaults.set_current_root(vault, &head).unwrap();
            assert!(confirm(&id, "yes").await.is_err());

            // Same sample and totals, but a different final file beyond the preview.
            let id = review_id(&preview("*.tmp").await.unwrap().0);
            state
                .purge_reviews
                .active()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .patterns = vec!["a*.tmp".into(), "y.md".into()];
            assert!(confirm(&id, "yes")
                .await
                .unwrap_err()
                .0
                .contains("plan changed"));
            assert_eq!(roots(), before);
            assert_eq!(state.vaults.get_current_root(vault), Some(head));

            let id = review_id(&preview("*.tmp").await.unwrap().0);
            let _ = confirm(&id, "yes").await.unwrap();
            assert_eq!(roots(), before + 1);
            let current = state.vaults.get_current_root(vault).unwrap();
            let result = admin_history_root(&state, vault, &current).unwrap();
            assert_eq!(result.version(), version);
            assert_eq!(result.parent_hash(), Some(head));
            let kept =
                crate::bridge::run_versioned_list_entries(state.storage_writer.clone(), result)
                    .await
                    .unwrap();
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].path, "y.md");
            assert!(confirm(&id, "yes").await.is_err());
        }
    }

    #[test]
    fn export_space_estimate_is_checked() {
        #[cfg(unix)]
        assert!(export_available_bytes(tempdir().unwrap().path()).is_ok());
        let name = format!("nested/{}", "я".repeat(80));
        let data = vec![3; 513];
        let estimate =
            estimate_export_bytes([(name.as_str(), data.len() as u64)].into_iter()).unwrap();
        let mut archive = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        archive
            .append_data(&mut header, &name, data.as_slice())
            .unwrap();
        assert!(archive.into_inner().unwrap().len() as u64 <= estimate);
        assert!(estimate_export_bytes([("a", u64::MAX)].into_iter()).is_err());
    }

    #[tokio::test]
    async fn export_limit_and_space_failure_release_owned_resources() {
        let (_dir, state, hash) = current_root_fixture();
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let root = hash_to_hex(&hash);
        fn ample(_: &std::path::Path) -> Result<u64, String> {
            Ok(u64::MAX)
        }
        fn full(_: &std::path::Path) -> Result<u64, String> {
            Ok(0)
        }
        fn unavailable(_: &std::path::Path) -> Result<u64, String> {
            Err("cannot verify free space for export".into())
        }
        for space in [
            full as fn(&std::path::Path) -> Result<u64, String>,
            unavailable,
        ] {
            let error = export_vault_with_limit(
                state.clone(),
                "read-error".into(),
                root.clone(),
                permits,
                space,
            )
            .await
            .unwrap_err();
            assert!(!error.0.contains("read-error"));
            assert_eq!(permits.available_permits(), 1);
        }
        let response = export_vault_with_limit(
            state.clone(),
            "read-error".into(),
            root.clone(),
            permits,
            ample,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "application/x-tar"
        );
        assert!(response
            .headers()
            .contains_key(axum::http::header::CONTENT_DISPOSITION));
        assert!(export_vault_with_limit(
            state.clone(),
            "read-error".into(),
            root.clone(),
            permits,
            ample
        )
        .await
        .is_err());
        drop(response); // Simulates a client abandoning the response body.
        assert_eq!(permits.available_permits(), 1);
        assert_eq!(
            std::fs::read_dir(state.layout.base.join(".export-tmp"))
                .unwrap()
                .count(),
            0
        );
        assert!(
            export_vault_with_limit(state, "read-error".into(), root, permits, ample)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn export_checks_object_size_before_returning_any_archive() {
        use crate::storage_writer::{DurableObject, StorageObjectKind};
        use http_body_util::BodyExt;
        use std::io::Read;
        use sync_core::{chunk::FileEntry, hash::hash_bytes, tree::build_tree};

        fn ample(_: &std::path::Path) -> Result<u64, String> {
            Ok(u64::MAX)
        }
        let (_dir, state, _) = current_root_fixture();
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let data = b"synthetic content".to_vec();
        let hash = hash_bytes(&data);
        let results = state
            .storage_writer
            .store_batch(vec![DurableObject {
                kind: StorageObjectKind::Content,
                hash,
                bytes: data.clone(),
            }])
            .await
            .unwrap();
        assert!(results.into_iter().all(|result| result.is_ok()));
        let name = format!("nested/{}.txt", "я".repeat(80));
        for declared in [
            data.len() as u64 - 1,
            data.len() as u64 + 1,
            data.len() as u64,
        ] {
            let root = build_tree(
                &state.storage_writer,
                vec![FileEntry::new(name.clone(), hash, 1, declared)],
                "read-error",
                "device",
            )
            .await
            .unwrap();
            let root_hash = root.hash();
            state
                .vaults
                .store_root("read-error", &root_hash, &root.serialize())
                .unwrap();
            let response = export_vault_with_limit(
                state.clone(),
                "read-error".into(),
                hash_to_hex(&root_hash),
                permits,
                ample,
            )
            .await;
            if declared != data.len() as u64 {
                assert!(
                    response.is_err(),
                    "mismatched size returned an HTTP archive"
                );
                assert_eq!(permits.available_permits(), 1);
                assert_eq!(
                    std::fs::read_dir(state.layout.base.join(".export-tmp"))
                        .unwrap()
                        .count(),
                    0
                );
                continue;
            }
            let bytes = response
                .unwrap()
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes();
            let mut tar = tar::Archive::new(bytes.as_ref());
            let mut entries = tar.entries().unwrap();
            let mut entry = entries.next().unwrap().unwrap();
            assert_eq!(entry.path().unwrap().to_string_lossy(), name);
            let mut actual = Vec::new();
            entry.read_to_end(&mut actual).unwrap();
            assert_eq!(actual, data);
            assert!(entries.next().is_none());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_export_builder_keeps_its_permit_until_it_finishes() {
        use std::sync::atomic::{AtomicBool, Ordering};
        static ENTERED: AtomicBool = AtomicBool::new(false);
        static RELEASE: AtomicBool = AtomicBool::new(false);
        struct ReleaseOnDrop;
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                RELEASE.store(true, Ordering::SeqCst);
            }
        }
        let _release_on_drop = ReleaseOnDrop;
        fn held(_: &std::path::Path) -> Result<u64, String> {
            ENTERED.store(true, Ordering::SeqCst);
            while !RELEASE.load(Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Ok(u64::MAX)
        }
        let (_dir, state, hash) = current_root_fixture();
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let task_state = state.clone();
        let task = tokio::spawn(async move {
            export_vault_with_limit(
                task_state,
                "read-error".into(),
                hash_to_hex(&hash),
                permits,
                held,
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !ENTERED.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        task.abort();
        let _ = task.await;
        assert_eq!(
            permits.available_permits(),
            0,
            "cancelled builder released capacity while still running"
        );
        RELEASE.store(true, Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while permits.available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_dir(state.layout.base.join(".export-tmp"))
                .unwrap()
                .count(),
            0
        );
    }

    fn assert_current_read_error<T>(result: Result<T, ServerErrorHtml>) {
        let error = match result {
            Ok(_) => panic!("unreadable current root was accepted"),
            Err(error) => error,
        };
        assert!(
            error.0.starts_with("current root read failed:"),
            "{}",
            error.0
        );
        assert_eq!(
            error.into_response().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[tokio::test]
    async fn unreadable_current_is_not_empty_and_blocks_admin_mutations() {
        // A valid checksum must not make an unknown schema writable. Include a
        // native read error (directory at the current path), not just bad JSON.
        for mode in ["corrupt", "unknown-schema", "read-error"] {
            let (_dir, state, hash) = current_root_fixture();
            let vault = "read-error";
            let current = state.layout.vault_current_path(vault);
            let original_root = state.vaults.get_root(vault, &hash).unwrap();
            let replacement = match mode {
                "corrupt" => b"not a current root".to_vec(),
                "unknown-schema" => {
                    let payload = serde_json::json!({
                        "schema": 999, "vault_id": vault,
                        "root_hash": hash_to_hex(&hash), "receipts": {}
                    })
                    .to_string();
                    let mut checksum = blake3::Hasher::new();
                    checksum.update(b"obsetync:root-head:v1\0");
                    checksum.update(payload.as_bytes());
                    format!(
                        "OBSETYNC_ROOT_HEAD_V1\n{}\n{payload}",
                        checksum.finalize().to_hex(),
                    )
                    .into_bytes()
                }
                _ => Vec::new(),
            };
            if mode == "unknown-schema" {
                let error = crate::root_head::decode(vault, &replacement).unwrap_err();
                assert!(error.to_string().contains("unsupported root head schema"));
            }
            if mode == "read-error" {
                std::fs::remove_file(&current).unwrap();
                std::fs::create_dir(&current).unwrap();
            } else {
                std::fs::write(&current, &replacement).unwrap();
            }

            assert_current_read_error(vault_detail(State(state.clone()), Path(vault.into())).await);
            assert_current_read_error(explorer(State(state.clone()), Path(vault.into())).await);
            assert_current_read_error(
                rollback_vault(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(RollbackForm {
                        acknowledged: "yes".into(),
                        expected_current: "none".into(),
                        root_hash: hash_to_hex(&hash),
                    }),
                )
                .await,
            );
            assert_current_read_error(
                purge_vault(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(PurgeForm {
                        patterns: "*.md".into(),
                    }),
                )
                .await,
            );
            assert_current_read_error(
                activate_tree_v2(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(TreeChange {
                        expected_current: "0".repeat(64),
                    }),
                )
                .await,
            );
            assert_current_read_error(
                downgrade_tree_v2(
                    State(state.clone()),
                    Path(vault.into()),
                    Form(TreeChange {
                        expected_current: "0".repeat(64),
                    }),
                )
                .await,
            );

            let inventory = vault_list(State(state.clone())).await.0;
            assert!(inventory.contains("<td>Read error</td>"), "{mode}");
            assert!(!inventory.contains("<td>Empty</td>"), "{mode}");
            let dashboard = dashboard(State(state.clone())).await.0;
            assert!(dashboard.contains("Not measured"), "{mode}");
            assert!(!dashboard.contains("<td>(empty)</td>"), "{mode}");

            if mode == "read-error" {
                assert!(current.is_dir());
            } else {
                assert_eq!(std::fs::read(&current).unwrap(), replacement, "{mode}");
            }
            assert_eq!(state.vaults.get_root(vault, &hash).unwrap(), original_root);
            assert_eq!(
                std::fs::read_dir(state.layout.vault_roots_dir(vault))
                    .unwrap()
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn explorer_compares_only_the_selected_pair_in_a_long_history() {
        use sync_core::chunk::FileEntry;
        use sync_core::hash::hash_bytes;
        use sync_core::tree::build_tree;

        let (_dir, state, initial) = current_root_fixture();
        let vault = "read-error";
        let file = |path: &str, content: &[u8]| {
            FileEntry::new(path.into(), hash_bytes(content), 1, content.len() as u64)
        };
        let mut parent = initial;
        let mut selected = Vec::new();
        for rows in [
            vec![
                file("keep", b"a"),
                file("edit", b"before"),
                file("delete", b"deleted"),
            ],
            vec![
                file("keep", b"a"),
                file("edit", b"after"),
                file("add", b"new"),
            ],
        ] {
            let mut root = build_tree(&state.storage_writer, rows, vault, "device")
                .await
                .unwrap();
            root.parent_hash = Some(parent);
            parent = root.hash();
            state
                .vaults
                .store_root(vault, &parent, &root.serialize())
                .unwrap();
            selected.push(hash_to_hex(&parent));
        }

        // The metadata-only tail needs no index chunks just to show a list.
        // Make the selected revision older than the former 300-result cutoff.
        for i in 1..=301u64 {
            let root = sync_core::chunk::RootNode {
                vault_id: vault.into(),
                created_ms: 2_000_000_000_000 + i,
                version: 1,
                children: vec![("".into(), hash_bytes(&i.to_le_bytes()))],
                total_files: 1,
                parent_hash: Some(parent),
                device_id: "device".into(),
            };
            parent = root.hash();
            std::fs::write(
                state.layout.vault_root_path(vault, &parent),
                root.serialize(),
            )
            .unwrap();
        }
        let before = state.perf.snapshot().storage;
        let Html(page) = explorer(State(state.clone()), Path(vault.into()))
            .await
            .unwrap();
        let listed = state.perf.snapshot().storage;
        assert_eq!(listed.loose_reads - before.loose_reads, 1 + 304); // current head + roots
        assert_eq!(listed.pack_reads, before.pack_reads);
        assert!(page.contains(&selected[1]));
        assert!(page.contains(&hash_to_hex(&initial)));
        assert!(!page.contains("/api/stats"));

        let Json(diff) = api_diff(
            State(state.clone()),
            Path((vault.into(), selected[0].clone(), selected[1].clone())),
        )
        .await
        .unwrap();
        let compared = state.perf.snapshot().storage;
        assert_eq!(compared.loose_reads - listed.loose_reads, 2);
        assert_eq!(compared.pack_reads - listed.pack_reads, 2);
        assert_eq!(diff["total"], 3);
        assert_eq!(diff["bytes"], 8); // "after" + "new"
        assert_eq!(diff["changes"][0]["s"], "A");
        assert_eq!(diff["changes"][1]["s"], "D");
        assert_eq!(diff["changes"][2]["s"], "M");
    }

    #[tokio::test]
    async fn export_and_diff_reject_misfiled_history() {
        let (_dir, state, hash) = current_root_fixture();
        let vault = "read-error";
        let bytes = state.vaults.get_root(vault, &hash).unwrap();
        for (directory, address) in [("other-vault", hash), (vault, [7; 32])] {
            state
                .vaults
                .store_root(directory, &address, &bytes)
                .unwrap();
            let hex = hash_to_hex(&address);
            let export =
                export_vault(State(state.clone()), Path((directory.into(), hex.clone()))).await;
            assert!(
                matches!(export, Err(ServerErrorHtml(message)) if message.contains("identity mismatch"))
            );
            let diff = api_diff(
                State(state.clone()),
                Path((directory.into(), hex.clone(), hex)),
            )
            .await;
            assert!(
                matches!(diff, Err(ServerErrorHtml(message)) if message.contains("identity mismatch"))
            );
        }
    }

    #[tokio::test]
    async fn absent_current_remains_empty_in_vault_inventory() {
        let (_dir, state, hash) = current_root_fixture();
        let vault = "actually-empty";
        state.layout.ensure_vault(vault).unwrap();
        assert_eq!(admin_current_root(&state, vault).unwrap(), None);
        assert!(vault_detail(State(state.clone()), Path(vault.into()))
            .await
            .is_ok());
        assert!(explorer(State(state.clone()), Path(vault.into()))
            .await
            .is_ok());
        let inventory = vault_list(State(state.clone())).await.0;
        assert!(inventory.contains("actually-empty</a></td><td>Empty</td>"));
        assert!(inventory.contains("read-error</a></td><td>Active</td>"));
        let permits: &'static tokio::sync::Semaphore =
            Box::leak(Box::new(tokio::sync::Semaphore::new(1)));
        let (_, Html(scan)) = maintenance_scan_with_permit(state.clone(), permits).await;
        assert!(scan.contains("actually-empty</td><td>Empty</td><td>Never"));
        assert!(scan.contains("read-error</td><td>"));
        std::fs::remove_file(state.layout.vault_root_path("read-error", &hash)).unwrap();
        let (_, Html(scan)) = maintenance_scan_with_permit(state, permits).await;
        assert!(scan.contains("read-error</td><td>Unavailable</td><td>Unavailable"));
    }

    #[tokio::test]
    async fn tree_projection_requires_fleet_then_roundtrips_without_identity_reset() {
        let dir = tempdir().unwrap();
        let layout = StorageLayout::new(dir.path());
        layout.init_directories().unwrap();
        crate::box_key::init_box_keypair(&layout).unwrap();
        let token = "a".repeat(64);
        crate::devices::register_device(&layout, "device", "Desktop", &token).unwrap();
        let state = Arc::new(AppState::new(ServerConfig::new(dir.path().to_path_buf())));
        let vault = "tree-admin";
        let v1 = sync_core::versioned_root::empty_root(
            sync_core::versioned_root::TREE_V1,
            vault,
            "device",
        )
        .unwrap();
        let v1_hash = v1.hash();
        state
            .vaults
            .store_root(vault, &v1_hash, &v1.serialize().unwrap())
            .unwrap();
        state.vaults.set_current_root(vault, &v1_hash).unwrap();

        let blocked = project_tree_version(
            state.clone(),
            vault.into(),
            sync_core::versioned_root::TREE_V2,
            &hash_to_hex(&v1_hash),
        )
        .await;
        assert!(blocked.is_err());
        assert_eq!(state.vaults.get_current_root(vault), Some(v1_hash));

        state
            .devices
            .report_capabilities("device", [4; 32], Some(vault), &["tree-v2".into()])
            .unwrap();
        let _ = project_tree_version(
            state.clone(),
            vault.into(),
            sync_core::versioned_root::TREE_V2,
            &hash_to_hex(&v1_hash),
        )
        .await
        .unwrap();
        let v2_hash = state.vaults.get_current_root(vault).unwrap();
        assert_ne!(v2_hash, v1_hash);
        let v2 = sync_core::versioned_root::VersionedRoot::deserialize(
            &state.vaults.get_root(vault, &v2_hash).unwrap(),
        )
        .unwrap();
        assert_eq!(v2.version(), 2);
        assert_eq!(v2.parent_hash(), Some(v1_hash));
        assert_eq!(v2.total_files(), 0);

        let stale = downgrade_tree_v2(
            State(state.clone()),
            Path(vault.into()),
            Form(TreeChange {
                expected_current: hash_to_hex(&v1_hash),
            }),
        )
        .await;
        assert!(stale.unwrap_err().0.contains("Current root changed"));
        assert_eq!(state.vaults.get_current_root(vault), Some(v2_hash));
        let _ = project_tree_version(
            state.clone(),
            vault.into(),
            sync_core::versioned_root::TREE_V1,
            &hash_to_hex(&v2_hash),
        )
        .await
        .unwrap();
        assert_eq!(state.vaults.get_current_root(vault), Some(v1_hash));
        assert_eq!(state.vaults.get_current_version(vault), Some(1));
        assert!(state.devices.authenticate(&token).is_ok());
    }
}
