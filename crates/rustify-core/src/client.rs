use crate::auth::AuthSession;
use crate::error::SpotifyError;
use crate::retry;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, RANGE, USER_AGENT};
use reqwest::Method;
use serde_json::Value;
use rustify_proto::USER_AGENT as SPOTIFY_UA;

pub const SPOTIFY_DESKTOP_VERSION: &str = rustify_proto::DESKTOP_VERSION;
pub const SPOTIFY_USER_AGENT: &str = SPOTIFY_UA;

static ACCEPT_LANGUAGE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Total deadline for small authenticated requests (JSON, protobuf, license).
/// Streaming CDN bodies do not get one; the client's per-read timeout covers
/// a stalled stream without killing a slow but moving download.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest rate-limit wait served inline by retrying the same request.
/// Longer waits fail fast and are negative-cached instead, so queued callers
/// do not storm Spotify or park playback for minutes.
const MAX_INLINE_RATE_WAIT: Duration = Duration::from_secs(10);
/// Unix milliseconds until which authenticated requests fail fast with 429.
/// Set when Spotify asks for a long wait; shared by every ApiClient because
/// the limit is on the account, not on one client instance.
static RATE_LIMITED_UNTIL_MS: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The remaining negative-cache wait, when a long rate limit is active.
fn rate_limit_remaining() -> Option<Duration> {
    let until = RATE_LIMITED_UNTIL_MS.load(Ordering::Relaxed);
    let now = now_ms();
    (until > now).then(|| Duration::from_millis(until - now))
}

fn note_rate_limit(wait: Duration) {
    let until = now_ms().saturating_add(wait.as_millis() as u64);
    RATE_LIMITED_UNTIL_MS.fetch_max(until, Ordering::Relaxed);
}

/// Sets the `Accept-Language` sent to Spotify, so its labels come back in the UI's language.
pub fn set_accept_language(value: Option<String>) {
    if let Ok(mut slot) = ACCEPT_LANGUAGE.lock() {
        *slot = value;
    }
}

fn accept_language() -> Option<String> {
    ACCEPT_LANGUAGE.lock().ok().and_then(|v| v.clone())
}

/// The primary language tag ("id" from "id-ID,id;q=0.9").
pub fn language_code() -> Option<String> {
    let full = accept_language()?;
    let first = full.split(',').next()?.split(';').next()?.to_string();
    Some(first.split('-').next().unwrap_or(&first).to_string())
}

/// Thin authenticated HTTP client for Spotify spclient / api-partner.
///
/// Can be built either from a static token (`ApiClient::new`) or from a shared
/// auto-refreshing [`AuthSession`] (`ApiClient::from_session`). With a session,
/// requests refresh near expiry and transparently retry once on HTTP 401.
#[derive(Clone)]
pub struct ApiClient {
    http: reqwest::Client,
    token: String,
    session: Option<AuthSession>,
}

impl ApiClient {
    pub fn new(token: &str) -> Self {
        Self {
            http: build_http(),
            token: token.to_string(),
            session: None,
        }
    }

    pub fn from_session(session: &AuthSession) -> Self {
        Self {
            http: build_http(),
            token: String::new(),
            session: Some(session.clone()),
        }
    }

    async fn bearer(&self) -> Result<String, SpotifyError> {
        if let Some(session) = &self.session {
            return session.token().await;
        }
        if self.token.is_empty() {
            return Err(SpotifyError::MissingToken);
        }
        Ok(self.token.clone())
    }

    async fn send_auth<F>(&self, build: F) -> Result<reqwest::Response, SpotifyError>
    where
        F: Fn(&str) -> reqwest::RequestBuilder,
    {
        // A long rate limit is already known: fail fast instead of adding
        // another request to the pile Spotify is throttling.
        if let Some(wait) = rate_limit_remaining() {
            return Err(SpotifyError::RateLimited {
                retry_after: Some(wait),
                body: "rate-limited; waiting before the next request".into(),
            });
        }
        let mut token = self.bearer().await?;
        let mut refreshed = false;
        let mut rate_retries = 0u32;
        loop {
            let resp = build(&token).send().await?;
            match resp.status().as_u16() {
                401 if !refreshed => {
                    refreshed = true;
                    if let Some(session) = &self.session {
                        if let Ok(new_token) = session.refresh_after_unauthorized(&token).await {
                            if new_token != token {
                                token = new_token;
                                continue;
                            }
                        }
                    }
                    return Ok(resp);
                }
                429 => {
                    let wait = retry::backoff_delay(
                        rate_retries,
                        retry::retry_after(resp.headers()),
                        retry::jitter_ms(),
                    );
                    if wait <= MAX_INLINE_RATE_WAIT && rate_retries < 2 {
                        rate_retries += 1;
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                    // Too long to sit out inline: remember it so the next
                    // callers fail fast, and let the caller decode this
                    // response into a RateLimited error with the same wait.
                    note_rate_limit(wait);
                    return Ok(resp);
                }
                _ => return Ok(resp),
            }
        }
    }

    /// Forces a fresh access token from the backing session. Used when a
    /// PlayPlay license call returns 403 for every format, which can happen
    /// when an access token was invalidated by another Spotify process.
    pub async fn force_refresh(&self) -> bool {
        match &self.session {
            Some(session) => session.refresh().await.is_ok(),
            None => false,
        }
    }

    pub async fn get_json(&self, url: &str) -> Result<Value, SpotifyError> {
        let resp = self
            .send_auth(|token| {
                let mut req = self.http
                    .get(url)
                    .timeout(REQUEST_TIMEOUT)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .header(ACCEPT, "application/json")
                    .header(USER_AGENT, SPOTIFY_UA)
                    .header("App-Platform", "Win32")
                    .header("Spotify-App-Version", SPOTIFY_DESKTOP_VERSION);
                if let Some(lang) = accept_language() {
                    req = req.header(reqwest::header::ACCEPT_LANGUAGE, lang);
                }
                req
            })
            .await?;
        decode_json(resp).await
    }

    pub async fn get_bytes(&self, url: &str, accept: &str) -> Result<Vec<u8>, SpotifyError> {
        self.get_with_headers(url, &[("Accept", accept)]).await
    }

    pub async fn get_with_headers(&self, url: &str, headers: &[(&str, &str)]) -> Result<Vec<u8>, SpotifyError> {
        let resp = self
            .send_auth(|token| {
                let mut req = self.http
                    .get(url)
                    .timeout(REQUEST_TIMEOUT)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .header(USER_AGENT, SPOTIFY_UA)
                    .header("App-Platform", "Win32")
                    .header("Spotify-App-Version", SPOTIFY_DESKTOP_VERSION);
                for (key, value) in headers {
                    req = req.header(*key, *value);
                }
                req
            })
            .await?;
        decode_bytes(resp).await
    }

    pub async fn post_json(&self, url: &str, body: &Value) -> Result<Value, SpotifyError> {
        let resp = self
            .send_auth(|token| {
                let mut req = self.http
                    .request(Method::POST, url)
                    .timeout(REQUEST_TIMEOUT)
                    .header(AUTHORIZATION, format!("Bearer {token}"))
                    .header(ACCEPT, "application/json")
                    .header(CONTENT_TYPE, "application/json")
                    .header(USER_AGENT, SPOTIFY_UA)
                    .header("App-Platform", "Win32")
                    .header("Spotify-App-Version", SPOTIFY_DESKTOP_VERSION);
                if let Some(lang) = accept_language() {
                    req = req.header(reqwest::header::ACCEPT_LANGUAGE, lang);
                }
                req.json(body)
            })
            .await?;
        decode_json(resp).await
    }

    /// Authenticated POST with raw bytes and caller-provided headers. A
    /// `User-Agent` in `headers` overrides the default desktop UA.
    pub async fn post_bytes_with_headers(
        &self,
        url: &str,
        body: Vec<u8>,
        headers: &[(&str, &str)],
    ) -> Result<Vec<u8>, SpotifyError> {
        let has_ua = headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("user-agent"));
        let body = std::sync::Arc::new(body);
        let resp = self
            .send_auth(|token| {
                let mut req = self
                    .http
                    .request(Method::POST, url)
                    .timeout(REQUEST_TIMEOUT)
                    .header(AUTHORIZATION, format!("Bearer {token}"));
                for (k, v) in headers {
                    req = req.header(*k, *v);
                }
                if !has_ua {
                    req = req.header(USER_AGENT, SPOTIFY_UA);
                }
                req.body((*body).clone())
            })
            .await?;
        decode_bytes(resp).await
    }

    /// Unauthenticated GET with caller-provided headers (e.g. CDN audio).
    pub async fn get_public_bytes(
        &self,
        url: &str,
        headers: &[(&str, &str)],
    ) -> Result<Vec<u8>, SpotifyError> {
        let has_ua = headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("user-agent"));
        let mut req = self.http.request(Method::GET, url);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        if !has_ua {
            req = req.header(USER_AGENT, SPOTIFY_UA);
        }
        let resp = req.send().await?;
        decode_bytes(resp).await
    }

    /// Unauthenticated GET that hands over the body as it arrives. `offset`
    /// asks for the rest of a file after an interrupted download.
    pub async fn open_public(
        &self,
        url: &str,
        offset: u64,
    ) -> Result<reqwest::Response, SpotifyError> {
        let resp = self
            .http
            .request(Method::GET, url)
            .header(RANGE, format!("bytes={offset}-"))
            .send()
            .await?;
        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            let retry_after = retry::retry_after(resp.headers());
            let body = resp.text().await.unwrap_or_default();
            if status == 429 {
                return Err(SpotifyError::RateLimited { retry_after, body });
            }
            return Err(SpotifyError::Status { status, body });
        }
        if offset > 0 && status != 206 {
            return Err(SpotifyError::Status {
                status,
                body: "server ignored the range request".into(),
            });
        }
        Ok(resp)
    }
}

fn build_http() -> reqwest::Client {
    crate::proxy::client_builder()
        .user_agent(SPOTIFY_UA)
        .build()
        .expect("build reqwest client")
}

async fn decode_json(resp: reqwest::Response) -> Result<Value, SpotifyError> {
    let bytes = decode_bytes(resp).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn decode_bytes(resp: reqwest::Response) -> Result<Vec<u8>, SpotifyError> {
    let status = resp.status().as_u16();
    let retry_after = retry::retry_after(resp.headers());
    let bytes = resp.bytes().await?;
    if !(200..300).contains(&status) {
        let body = String::from_utf8_lossy(&bytes).to_string();
        if status == 429 {
            return Err(SpotifyError::RateLimited { retry_after, body });
        }
        return Err(SpotifyError::Status { status, body });
    }
    Ok(bytes.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[tokio::test]
    async fn spotify_is_asked_for_the_language_of_the_app() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0; 4096];
            let n = s.read(&mut buf).unwrap();
            s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").unwrap();
            String::from_utf8_lossy(&buf[..n]).to_lowercase()
        });
        set_accept_language(Some("fr-FR,fr;q=0.9".into()));
        ApiClient::new("t").get_json(&url).await.unwrap();
        set_accept_language(None);
        assert!(server.join().unwrap().contains("accept-language: fr-fr,fr;q=0.9\r\n"));
    }
}
