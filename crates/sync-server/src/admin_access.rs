use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{
    fs,
    io::{self, Write},
    net::IpAddr,
    path::Path,
};

#[derive(Clone)]
pub struct AdminAccess {
    authority: Option<String>,
    origin: Option<String>,
    authorization: blake3::Hash,
}

impl AdminAccess {
    pub fn new(
        bind: IpAddr,
        allow_remote: bool,
        origin: Option<String>,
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
                return Err(io::Error::other(
                    "plain HTTP admin origin must use loopback",
                ));
            }
            Some(authority.as_str().to_ascii_lowercase())
        } else {
            None
        };
        let password = password(data_dir)?;
        let header = format!("Basic {}", STANDARD.encode(format!("admin:{password}")));
        let authorization = blake3::hash(header.as_bytes());
        Ok(Self {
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
    if headers
        .get(header::AUTHORIZATION)
        .map(|value| blake3::hash(value.as_bytes()))
        != Some(policy.authorization)
        || headers.get_all(header::AUTHORIZATION).iter().count() != 1
    {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Basic realm=\"ObsetyNC admin\"")],
        )
            .into_response();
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

    #[tokio::test]
    async fn host_origin_and_auth_gate_admin_routes() {
        let local = AdminAccess {
            authority: None,
            origin: None,
            authorization: blake3::hash(b"Basic fixture"),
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
            authority: Some("127.0.0.1:27183".into()),
            origin: Some("http://127.0.0.1:27183".into()),
            authorization: blake3::hash(b"Basic fixture"),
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
        assert!(
            AdminAccess::new("0.0.0.0".parse().unwrap(), false, None, Path::new("/tmp")).is_err()
        );
        assert!(
            AdminAccess::new("0.0.0.0".parse().unwrap(), true, None, Path::new("/tmp")).is_err()
        );
    }
}
