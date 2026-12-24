use std::fmt;
use std::time::Duration;

#[derive(Debug)]
pub enum SpotifyError {
    MissingToken,
    Http(reqwest::Error),
    Status { status: u16, body: String },
    /// HTTP 429. `retry_after` is the server's `Retry-After`, when it sent
    /// a parseable one. Kept apart from `Status` so retry code cannot lose
    /// the wait the server asked for.
    RateLimited { retry_after: Option<Duration>, body: String },
    Json(serde_json::Error),
    Io(std::io::Error),
    UnknownQuery(&'static str),
}

impl fmt::Display for SpotifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SpotifyError::MissingToken => write!(
                f,
                "no access token: set SPOTIFY_ACCESS_TOKEN or SPOTIFY_TOKEN_FILE"
            ),
            SpotifyError::Http(e) => write!(f, "http error: {e}"),
            SpotifyError::Status { status, body } => {
                write!(f, "http status {status}: {}", body.chars().take(300).collect::<String>())
            }
            SpotifyError::RateLimited { retry_after, body } => {
                // Keeps the "http status 429" wording other code matches on.
                match retry_after {
                    Some(wait) => write!(
                        f,
                        "http status 429: rate-limited, retry in {}s: {}",
                        wait.as_secs().max(1),
                        body.chars().take(300).collect::<String>()
                    ),
                    None => write!(
                        f,
                        "http status 429: rate-limited: {}",
                        body.chars().take(300).collect::<String>()
                    ),
                }
            }
            SpotifyError::Json(e) => write!(f, "json error: {e}"),
            SpotifyError::Io(e) => write!(f, "io error: {e}"),
            SpotifyError::UnknownQuery(name) => write!(f, "unknown GraphQL query: {name}"),
        }
    }
}

impl std::error::Error for SpotifyError {}

impl From<reqwest::Error> for SpotifyError {
    fn from(e: reqwest::Error) -> Self {
        SpotifyError::Http(e)
    }
}

impl From<serde_json::Error> for SpotifyError {
    fn from(e: serde_json::Error) -> Self {
        SpotifyError::Json(e)
    }
}

impl From<std::io::Error> for SpotifyError {
    fn from(e: std::io::Error) -> Self {
        SpotifyError::Io(e)
    }
}

impl SpotifyError {
    /// The HTTP status behind the error, when there is one.
    pub fn status_code(&self) -> Option<u16> {
        match self {
            SpotifyError::Status { status, .. } => Some(*status),
            SpotifyError::RateLimited { .. } => Some(429),
            _ => None,
        }
    }

    pub fn is_rate_limited(&self) -> bool {
        matches!(self, SpotifyError::RateLimited { .. })
            || matches!(self, SpotifyError::Status { status: 429, .. })
    }

    /// The wait the server asked for, when it sent `Retry-After`.
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            SpotifyError::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }
}
