//! Local enrollment QR generation. This module receives the short-lived code
//! and public connection details only. It never needs a device credential.

use qrcodegen::{QrCode, QrCodeEcc};
use std::fmt::Write;
use zeroize::Zeroizing;

const MAX_PAYLOAD_BYTES: usize = 1024;
const MAX_URL_BYTES: usize = 512;

/// Keep proxy path prefixes. Never fetch the URL or put credentials in it.
pub(crate) fn sync_url(value: &str) -> Option<String> {
    let (scheme, address) = value.split_once("://")?;
    let authority = address.split('/').next()?;
    if value.len() > MAX_URL_BYTES
        || !(scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http"))
        || authority.is_empty()
        || authority.contains('@')
        || value.contains(['\\', '?', '#'])
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let url = url::Url::parse(value).ok()?;
    if !url.has_host()
        || url.port() == Some(0)
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    // The client removes one trailing slash. Extra separators belong to the proxy path.
    let server = if url.as_str().ends_with("//") {
        url.as_str()
    } else {
        url.as_str().trim_end_matches('/')
    };
    (server.is_ascii() && server.len() <= MAX_URL_BYTES).then(|| server.to_owned())
}

#[derive(serde::Serialize)]
struct Payload<'a> {
    obsetync: u8,
    server: &'a str,
    vault: &'a str,
    name: &'a str,
    code: &'a str,
    key: &'a str,
    expires: u64,
}

pub(crate) struct Setup {
    pub svg: String,
    pub json: Zeroizing<String>,
}

pub(crate) fn render(
    server: &str,
    vault: &str,
    name: &str,
    code: &str,
    key: &str,
    expires_ms: u64,
) -> Option<Setup> {
    let payload = Payload {
        obsetync: 1,
        server,
        vault,
        name,
        code,
        key,
        expires: expires_ms / 1000,
    };
    let json = Zeroizing::new(serde_json::to_string(&payload).ok()?);
    if json.len() > MAX_PAYLOAD_BYTES {
        return None;
    }
    let qr = QrCode::encode_text(&json, QrCodeEcc::Medium).ok()?;
    Some(Setup {
        svg: svg(&qr),
        json,
    })
}

/// Use only numeric coordinates in markup. Keep the four-module white border
/// inside the SVG so it also survives dark mode and resizing.
fn svg(qr: &QrCode) -> String {
    const BORDER: i32 = 4;
    let size = qr.size();
    let side = size + 2 * BORDER;
    let mut image = format!(
        r#"<svg class="enrollment-qr" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {side} {side}" role="img" aria-label="ObsetyNC setup QR code. The same setup is available as text." shape-rendering="crispEdges"><rect width="{side}" height="{side}" fill="white"/><path fill="black" d=""#
    );
    for y in 0..size {
        let mut x = 0;
        while x < size {
            if !qr.get_module(x, y) {
                x += 1;
                continue;
            }
            let start = x;
            while x < size && qr.get_module(x, y) {
                x += 1;
            }
            let width = x - start;
            write!(
                image,
                "M{} {}h{width}v1h-{width}z",
                start + BORDER,
                y + BORDER
            )
            .expect("writing to a String is infallible");
        }
    }
    image.push_str("\"/></svg>");
    image
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_url_preserves_proxy_prefix_and_rejects_credentials_and_extra_components() {
        assert_eq!(
            sync_url("https://example.org/sync//").as_deref(),
            Some("https://example.org/sync//")
        );
        assert_eq!(
            sync_url("https://Notes.EXAMPLE:8443/sync/").as_deref(),
            Some("https://notes.example:8443/sync")
        );
        assert_eq!(
            sync_url("http://[::1]:27182/").as_deref(),
            Some("http://[::1]:27182")
        );
        assert_eq!(
            sync_url("https://example.org/á").as_deref(),
            Some("https://example.org/%C3%A1")
        );
        for invalid in [
            "",
            "server:27182",
            "file:///data",
            "javascript:alert(1)",
            "http:///server",
            "http://@server",
            "http://admin:pw@server",
            "https://server?q=secret",
            "http://server/#secret",
            "http://server:0",
            "http://server\\path",
            "http://server\n",
            "http://a b",
        ] {
            assert!(sync_url(invalid).is_none(), "{invalid:?}");
        }
        let boundary = format!("https://example.org/{}", "a".repeat(492));
        assert_eq!(boundary.len(), MAX_URL_BYTES);
        assert_eq!(sync_url(&boundary).as_ref(), Some(&boundary));
        assert!(sync_url(&(boundary + "b")).is_none());
        assert!(sync_url(&format!("https://example.org/{}", "á".repeat(100))).is_none());
    }

    #[test]
    fn vault_ids_match_the_plugin_and_exclude_storage_hashes() {
        use crate::devices::valid_plugin_vault_id;
        assert!(valid_plugin_vault_id("My-notes_2026.1"));
        assert!(valid_plugin_vault_id(&"a".repeat(128)));
        for invalid in ["", "~abc", ".a", "_abc", "a/b", "Мои", "a\n"] {
            assert!(!valid_plugin_vault_id(invalid));
        }
        assert!(!valid_plugin_vault_id(&"a".repeat(129)));
    }

    #[test]
    fn setup_payload_is_bounded_in_utf8_bytes_and_svg_contains_only_the_matrix() {
        let name = "Планшет </textarea> & café";
        let setup = render(
            "http://server:27182",
            "notes",
            name,
            "ABCD-1234",
            "public",
            1_800_000_123_456,
        )
        .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&setup.json).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({
                "obsetync":1, "server":"http://server:27182", "vault":"notes",
                "name":name, "code":"ABCD-1234", "key":"public", "expires":1_800_000_123u64
            })
        );
        assert!(setup.svg.starts_with(r#"<svg class="enrollment-qr""#));
        assert!(setup.svg.contains("M4 4h7v1h-7z"));
        assert!(!setup.svg.contains("ABCD-1234"));
        assert!(!setup.svg.contains(name));
        let remaining = MAX_PAYLOAD_BYTES - setup.json.len();
        let exact = format!("{}{}", name, "a".repeat(remaining));
        assert!(render(
            "http://server:27182",
            "notes",
            &exact,
            "ABCD-1234",
            "public",
            1_800_000_123_456
        )
        .is_some());
        assert!(render(
            "http://server:27182",
            "notes",
            &(exact + "я"),
            "ABCD-1234",
            "public",
            1_800_000_123_456
        )
        .is_none());
    }
}
