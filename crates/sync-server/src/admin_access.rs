use axum::{
    extract::{ConnectInfo, Request, State},
    http::{header, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use ipnet::Ipv4Net;
use std::{
    fs,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
};

#[derive(Clone)]
pub struct AdminAccess {
    authority: Option<String>,
    origin: Option<String>,
    authorization: AdminAuth,
    private_http: bool,
}

#[derive(Clone)]
enum AdminAuth {
    Basic(blake3::Hash),
    TrustedSubnet(Ipv4Net),
}

impl AdminAccess {
    /// Only direct LAN HTTP has a known relationship to the sync listener.
    /// Reverse proxies can publish a different hostname, path or port.
    pub(crate) fn suggested_sync_url(&self, sync: SocketAddr) -> Option<String> {
        if !self.private_http || sync.ip().to_canonical().is_loopback() || sync.port() == 0 {
            return None;
        }
        let mut url = url::Url::parse(self.origin.as_deref()?).ok()?;
        match url.host()? {
            url::Host::Ipv4(ip) if ip.is_private() => {}
            url::Host::Domain(host) => {
                let host = host.trim_end_matches('.');
                if host.is_empty()
                    || host == "localhost"
                    || host.ends_with(".localhost")
                    || host.contains('*')
                {
                    return None;
                }
            }
            _ => return None,
        }
        url.set_port(Some(sync.port())).ok()?;
        Some(url.origin().ascii_serialization())
    }

    pub fn new(
        bind: IpAddr,
        allow_remote: bool,
        origin: Option<String>,
        lan_ip: Option<Ipv4Addr>,
        passwordless: Option<Ipv4Net>,
        data_dir: &Path,
    ) -> io::Result<Self> {
        if !bind.is_loopback() && !allow_remote {
            return Err(io::Error::other(
                "non-loopback admin requires --allow-remote-admin",
            ));
        }
        if allow_remote && origin.is_none() {
            return Err(io::Error::other("remote admin requires --admin-origin"));
        }
        if lan_ip.is_some_and(|ip| !ip.is_private() && !ip.is_unspecified()) {
            return Err(io::Error::other(
                "admin LAN address must be a private IPv4 address or 0.0.0.0",
            ));
        }
        let mut private_http = false;
        let authority = if let Some(value) = &origin {
            let uri: axum::http::Uri = value
                .parse()
                .map_err(|_| io::Error::other("invalid admin origin"))?;
            if !matches!(uri.scheme_str(), Some("http" | "https"))
                || uri.authority().is_none()
                || (uri.path() != "" && uri.path() != "/")
                || uri.query().is_some()
                || value.ends_with('/')
                || uri.authority().unwrap().as_str().contains('@')
            {
                return Err(io::Error::other("invalid admin origin"));
            }
            let authority = uri.authority().unwrap();
            if uri.scheme_str() == Some("http")
                && !matches!(
                    authority.host(),
                    "127.0.0.1" | "localhost" | "[::1]" | "::1"
                )
            {
                if !allow_remote || lan_ip.is_none() {
                    return Err(io::Error::other(
                        "plain HTTP admin outside loopback requires an explicit LAN binding",
                    ));
                }
                private_http = true;
                tracing::warn!("LAN admin HTTP is unencrypted. Use only on a trusted network.");
            }
            Some(authority.as_str().to_ascii_lowercase())
        } else {
            None
        };
        if lan_ip.is_some() && !private_http {
            return Err(io::Error::other(
                "LAN HTTP requires an explicit non-loopback HTTP admin origin",
            ));
        }
        let authorization = if let Some(subnet) = passwordless {
            if !private_http
                || subnet.addr() != subnet.network()
                || !subnet.network().is_private()
                || !subnet.broadcast().is_private()
            {
                return Err(io::Error::other(
                    "passwordless admin requires a private IPv4 subnet and direct LAN HTTP",
                ));
            }
            tracing::warn!(%subnet, "All clients on this subnet have full admin access without a password");
            AdminAuth::TrustedSubnet(subnet)
        } else {
            let password = password(data_dir)?;
            let header = format!("Basic {}", STANDARD.encode(format!("admin:{password}")));
            AdminAuth::Basic(blake3::hash(header.as_bytes()))
        };
        Ok(Self {
            private_http,
            authority,
            origin,
            authorization,
        })
    }
}

fn password(data_dir: &Path) -> io::Result<String> {
    let path = data_dir.join("server/admin-password");
    let password = if let Ok(value) = std::env::var("OBSETYNC_ADMIN_PASSWORD") {
        value
    } else {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&path) {
            Ok(mut file) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    file.set_permissions(fs::Permissions::from_mode(0o600))?;
                }
                let value = hex::encode(rand::random::<[u8; 32]>());
                file.write_all(value.as_bytes())?;
                file.sync_all()?;
                #[cfg(unix)]
                fs::File::open(path.parent().unwrap())?.sync_all()?;
                value
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::symlink_metadata(&path)?.file_type().is_file() {
                    return Err(io::Error::other("invalid admin password file"));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
                }
                fs::read_to_string(path)?
            }
            Err(e) => return Err(e),
        }
    };
    if password.len() < 16
        || password.len() > 256
        || password.chars().any(|c| c.is_control() || c == ':')
    {
        return Err(io::Error::other(
            "admin password must be 16 to 256 printable characters without colon",
        ));
    }
    Ok(password)
}

pub async fn protect(State(policy): State<AdminAccess>, request: Request, next: Next) -> Response {
    // Check the socket peer, never a forwarding header supplied by the browser.
    if policy.private_http {
        let peer = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|peer| peer.0.ip().to_canonical());
        let Some(IpAddr::V4(ip)) = peer else {
            return StatusCode::FORBIDDEN.into_response();
        };
        let allowed = match policy.authorization {
            AdminAuth::TrustedSubnet(subnet) => subnet.contains(&ip),
            AdminAuth::Basic(_) => ip.is_private() || ip.is_loopback(),
        };
        if !allowed {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    let headers = request.headers();
    let host = match headers.get(header::HOST).and_then(|h| h.to_str().ok()) {
        Some(value) if headers.get_all(header::HOST).iter().count() == 1 => {
            value.to_ascii_lowercase()
        }
        _ => return StatusCode::FORBIDDEN.into_response(),
    };
    let host_ok = if let Some(expected) = &policy.authority {
        &host == expected
    } else {
        host.parse::<axum::http::uri::Authority>()
            .ok()
            .is_some_and(|a| {
                let name = a.host();
                name.eq_ignore_ascii_case("localhost")
                    || name == "127.0.0.1"
                    || name == "[::1]"
                    || name == "::1"
            })
    };
    if !host_ok {
        return StatusCode::FORBIDDEN.into_response();
    }
    if headers.get("sec-fetch-site").and_then(|h| h.to_str().ok()) == Some("cross-site") {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let Ok(value) = origin.to_str() else {
            return StatusCode::FORBIDDEN.into_response();
        };
        if headers.get_all(header::ORIGIN).iter().count() != 1
            || policy.origin.as_ref().map_or_else(
                || value != format!("http://{host}") && value != format!("https://{host}"),
                |expected| value != expected,
            )
        {
            return StatusCode::FORBIDDEN.into_response();
        }
    } else if request.method() != axum::http::Method::GET
        && request.method() != axum::http::Method::HEAD
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let AdminAuth::Basic(expected) = policy.authorization {
        if headers
            .get(header::AUTHORIZATION)
            .map(|value| blake3::hash(value.as_bytes()))
            != Some(expected)
            || headers.get_all(header::AUTHORIZATION).iter().count() != 1
        {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Basic realm=\"ObsetyNC admin\"")],
            )
                .into_response();
        }
    }
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(header::X_FRAME_OPTIONS, "DENY".parse().unwrap());
    response
        .headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, "nosniff".parse().unwrap());
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
        .headers_mut()
        // Form submissions need an Origin, even when no cross-site referrer is allowed.
        .insert(header::REFERRER_POLICY, "same-origin".parse().unwrap());
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Method, Request},
        routing::get,
        Router,
    };
    use tower::ServiceExt;

    #[test]
    fn generated_password_is_private_and_persistent() {
        if std::env::var_os("OBSETYNC_ADMIN_PASSWORD").is_some() {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join("server")).unwrap();
        let first = password(temp.path()).unwrap();
        assert_eq!(first, password(temp.path()).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(temp.path().join("server/admin-password"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn sync_hint_uses_only_the_direct_lan_origin_and_bound_sync_port() {
        let mut policy = AdminAccess {
            private_http: true,
            authority: Some("sync-home:27183".into()),
            origin: Some("http://sync-home:27183".into()),
            authorization: AdminAuth::Basic(blake3::hash(b"Basic fixture")),
        };
        let bound = "0.0.0.0:37182".parse().unwrap();
        assert_eq!(
            policy.suggested_sync_url(bound).as_deref(),
            Some("http://sync-home:37182")
        );
        for bind in ["127.0.0.1:27182", "[::1]:27182", "0.0.0.0:0"] {
            assert!(policy.suggested_sync_url(bind.parse().unwrap()).is_none());
        }
        policy.origin = Some("http://192.168.10.8:27183".into());
        assert_eq!(
            policy.suggested_sync_url(bound).as_deref(),
            Some("http://192.168.10.8:37182")
        );
        for host in ["0.0.0.0", "127.0.0.1", "localhost.", "[::1]", "*"] {
            policy.origin = Some(format!("http://{host}:27183"));
            assert!(policy.suggested_sync_url(bound).is_none());
        }
        policy.private_http = false;
        policy.origin = Some("https://admin.example".into());
        assert!(policy.suggested_sync_url(bound).is_none());
        policy.origin = None;
        assert!(policy.suggested_sync_url(bound).is_none());
    }

    #[tokio::test]
    async fn host_origin_and_auth_gate_admin_routes() {
        let local = AdminAccess {
            private_http: false,
            authority: None,
            origin: None,
            authorization: AdminAuth::Basic(blake3::hash(b"Basic fixture")),
        };
        let app = Router::new()
            .route("/", get(|| async { "ok" }).post(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(local, protect));
        async fn status(
            app: Router,
            method: Method,
            host: &str,
            origin: Option<&str>,
        ) -> StatusCode {
            let mut request = Request::builder()
                .method(method)
                .uri("/")
                .header("host", host);
            if let Some(value) = origin {
                request = request.header("origin", value);
            }
            app.oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status()
        }
        assert_eq!(
            status(app.clone(), Method::GET, "127.0.0.1:27183", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(app.clone(), Method::GET, "attacker.example", None).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status(app.clone(), Method::POST, "127.0.0.1:27183", None).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status(
                app.clone(),
                Method::POST,
                "127.0.0.1:27183",
                Some("https://elsewhere.example")
            )
            .await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status(
                app.clone(),
                Method::POST,
                "127.0.0.1:27183",
                Some("http://127.0.0.1:27183")
            )
            .await,
            StatusCode::UNAUTHORIZED
        );
        let authorized = Request::builder()
            .method(Method::POST)
            .uri("/")
            .header("host", "127.0.0.1:27183")
            .header("origin", "http://127.0.0.1:27183")
            .header("authorization", "Basic fixture")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(authorized).await.unwrap().status(),
            StatusCode::OK
        );
        let remote = AdminAccess {
            private_http: false,
            authority: Some("127.0.0.1:27183".into()),
            origin: Some("http://127.0.0.1:27183".into()),
            authorization: AdminAuth::Basic(blake3::hash(b"Basic fixture")),
        };
        let app = Router::new()
            .route("/", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(remote, protect));
        assert_eq!(
            status(app.clone(), Method::GET, "127.0.0.1:27183", None).await,
            StatusCode::UNAUTHORIZED
        );
        let request = Request::builder()
            .uri("/")
            .header("host", "127.0.0.1:27183")
            .header("authorization", "Basic fixture")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::REFERRER_POLICY], "same-origin");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[header::X_FRAME_OPTIONS], "DENY");
        assert!(AdminAccess::new(
            "0.0.0.0".parse().unwrap(),
            false,
            None,
            None,
            None,
            Path::new("/tmp")
        )
        .is_err());
        assert!(AdminAccess::new(
            "0.0.0.0".parse().unwrap(),
            true,
            None,
            None,
            None,
            Path::new("/tmp")
        )
        .is_err());
    }

    #[tokio::test]
    async fn passwordless_is_limited_to_direct_trusted_subnet_and_origin() {
        let temp = tempfile::tempdir().unwrap();
        let origin = "http://sync-home:27183";
        let build = |ip, subnet: &str| {
            AdminAccess::new(
                Ipv4Addr::UNSPECIFIED.into(),
                true,
                Some(origin.into()),
                ip,
                Some(subnet.parse().unwrap()),
                temp.path(),
            )
        };
        let binding = Some(Ipv4Addr::UNSPECIFIED);
        assert!(build(None, "192.168.10.0/24").is_err());
        for invalid in [
            "0.0.0.0/0",
            "10.0.0.0/7",
            "203.0.113.0/24",
            "192.168.10.5/24",
        ] {
            assert!(build(binding, invalid).is_err());
        }
        let access = build(binding, "192.168.10.0/24").unwrap();
        let app = Router::new()
            .route("/", get(|| async { "ok" }).post(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(access, protect));
        let host = "sync-home:27183";
        for (peer, method, target, request_origin, expected) in [
            ("192.168.10.6:1234", Method::GET, host, None, StatusCode::OK),
            (
                "192.168.10.6:1234",
                Method::POST,
                host,
                Some(origin),
                StatusCode::OK,
            ),
            (
                "192.168.10.6:1234",
                Method::POST,
                host,
                None,
                StatusCode::FORBIDDEN,
            ),
            (
                "192.168.10.6:1234",
                Method::GET,
                "other:27183",
                None,
                StatusCode::FORBIDDEN,
            ),
            (
                "192.168.10.6:1234",
                Method::POST,
                host,
                Some("http://other:27183"),
                StatusCode::FORBIDDEN,
            ),
            (
                "192.168.11.6:1234",
                Method::GET,
                host,
                None,
                StatusCode::FORBIDDEN,
            ),
            (
                "203.0.113.2:1234",
                Method::GET,
                host,
                None,
                StatusCode::FORBIDDEN,
            ),
        ] {
            let mut request = Request::builder()
                .method(method)
                .uri("/")
                .header("host", target)
                .header("x-forwarded-for", "192.168.10.6")
                .extension(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
            if let Some(value) = request_origin {
                request = request.header("origin", value);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
            assert!(!response.headers().contains_key(header::WWW_AUTHENTICATE));
        }
    }

    #[tokio::test]
    async fn lan_http_requires_opt_in_private_peer_and_exact_origin() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir(temp.path().join("server")).unwrap();
        let origin = "http://sync-home:27183";
        let build = |ip| {
            AdminAccess::new(
                "0.0.0.0".parse().unwrap(),
                true,
                Some(origin.into()),
                ip,
                None,
                temp.path(),
            )
        };
        assert!(build(None).is_err());
        assert!(build(Some(Ipv4Addr::UNSPECIFIED)).is_ok());
        assert!(build(Some("203.0.113.1".parse().unwrap())).is_err());
        let access = build(Some("192.168.10.8".parse().unwrap())).unwrap();
        let app = Router::new()
            .route("/", get(|| async { "ok" }).post(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(access, protect));
        for (peer, request_origin, expected) in [
            ("192.168.10.6:1234", origin, StatusCode::UNAUTHORIZED),
            (
                "192.168.10.6:1234",
                "http://other:27183",
                StatusCode::FORBIDDEN,
            ),
            ("203.0.113.2:1234", origin, StatusCode::FORBIDDEN),
        ] {
            let request = Request::builder()
                .method(Method::POST)
                .uri("/")
                .header("host", "sync-home:27183")
                .header("origin", request_origin)
                .header("x-forwarded-for", "192.168.10.6")
                .extension(ConnectInfo(peer.parse::<SocketAddr>().unwrap()))
                .body(Body::empty())
                .unwrap();
            assert_eq!(
                app.clone().oneshot(request).await.unwrap().status(),
                expected
            );
        }
    }
}
