use std::time::Duration;

#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(not(target_arch = "wasm32"))]
use std::sync::Arc;

// ----------------------------------------------------------------------------

/// A handle to an in-flight HTTP request that can be used to cancel it.
///
/// On web, calling [`cancel`](Self::cancel) will abort the underlying fetch request.
/// On native, cancellation is "soft" - the callback will not be invoked,
/// but the underlying request may complete in the background.
///
/// This handle is cheap to clone and is thread-safe.
#[derive(Clone)]
pub struct RequestHandle {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) cancelled: Arc<AtomicBool>,

    #[cfg(target_arch = "wasm32")]
    pub(crate) controller: web_sys::AbortController,
}

impl RequestHandle {
    /// Cancel the in-flight request.
    ///
    /// On web, this aborts the underlying fetch request immediately.
    /// On native, this prevents the callback from being invoked, but the
    /// underlying network request may complete in the background.
    pub fn cancel(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.cancelled.store(true, Ordering::SeqCst);
        }

        #[cfg(target_arch = "wasm32")]
        {
            self.controller.abort();
        }
    }

    /// Check if the request has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.cancelled.load(Ordering::SeqCst)
        }

        #[cfg(target_arch = "wasm32")]
        {
            self.controller.signal().aborted()
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Default for RequestHandle {
    fn default() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[cfg(target_arch = "wasm32")]
impl Default for RequestHandle {
    fn default() -> Self {
        Self {
            controller: web_sys::AbortController::new()
                .expect("Failed to create AbortController"),
        }
    }
}

#[cfg(feature = "json")]
use serde::Serialize;

#[cfg(feature = "multipart")]
use crate::multipart::MultipartBuilder;

/// Headers in a [`Request`] or [`Response`].
///
/// Note that the same header key can appear twice.
#[derive(Clone, Debug, Default)]
pub struct Headers {
    /// Name-value pairs.
    pub headers: Vec<(String, String)>,
}

impl Headers {
    /// ```
    /// use ehttp::Request;
    /// let request = Request {
    ///     headers: ehttp::Headers::new(&[
    ///         ("Accept", "*/*"),
    ///         ("Content-Type", "text/plain; charset=utf-8"),
    ///     ]),
    ///     ..Request::get("https://www.example.com")
    /// };
    /// ```
    pub fn new(headers: &[(&str, &str)]) -> Self {
        Self {
            headers: headers
                .iter()
                .map(|e| (e.0.to_owned(), e.1.to_owned()))
                .collect(),
        }
    }

    /// Will add the key/value pair to the headers.
    ///
    /// If the key already exists, it will also be kept,
    /// so the same key can appear twice.
    pub fn insert(&mut self, key: impl ToString, value: impl ToString) {
        self.headers.push((key.to_string(), value.to_string()));
    }

    /// Get the value of the first header with the given key.
    ///
    /// The lookup is case-insensitive.
    pub fn get(&self, key: &str) -> Option<&str> {
        let key = key.to_string().to_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k.to_lowercase() == key)
            .map(|(_, v)| v.as_str())
    }

    /// Get all the values that match the given key.
    ///
    /// The lookup is case-insensitive.
    pub fn get_all(&self, key: &str) -> impl Iterator<Item = &str> {
        let key = key.to_string().to_lowercase();
        self.headers
            .iter()
            .filter(move |(k, _)| k.to_lowercase() == key)
            .map(|(_, v)| v.as_str())
    }

    /// Sort the headers by key.
    ///
    /// This makes the headers easier to read when printed out.
    ///
    /// `ehttp` will sort the headers in the responses.
    pub fn sort(&mut self) {
        self.headers.sort_by(|a, b| a.0.cmp(&b.0));
    }
}

impl IntoIterator for Headers {
    type Item = (String, String);
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.headers.into_iter()
    }
}

impl<'h> IntoIterator for &'h Headers {
    type Item = &'h (String, String);
    type IntoIter = std::slice::Iter<'h, (String, String)>;

    fn into_iter(self) -> Self::IntoIter {
        self.headers.iter()
    }
}

// ----------------------------------------------------------------------------

/// Determine if cross-origin requests lead to valid responses.
///
/// Based on <https://developer.mozilla.org/en-US/docs/Web/API/Request/mode>
#[derive(Default, Clone, Copy, Debug)]
pub enum Mode {
    /// If a request is made to another origin with this mode set, the result is an error.
    SameOrigin = 0,

    /// The request will not include the Origin header in a request.
    /// The server's response will be opaque, meaning that JavaScript code cannot access its contents
    NoCors = 1,

    /// Includes an Origin header in the request and expects the server to respond with an
    /// "Access-Control-Allow-Origin" header that indicates whether the request is allowed.
    #[default]
    Cors = 2,

    /// A mode for supporting navigation
    Navigate = 3,
}

#[cfg(target_arch = "wasm32")]
impl From<Mode> for web_sys::RequestMode {
    fn from(mode: Mode) -> Self {
        match mode {
            Mode::SameOrigin => web_sys::RequestMode::SameOrigin,
            Mode::NoCors => web_sys::RequestMode::NoCors,
            Mode::Cors => web_sys::RequestMode::Cors,
            Mode::Navigate => web_sys::RequestMode::Navigate,
        }
    }
}

/// A simple HTTP request.
#[derive(Clone, Debug)]
pub struct Request {
    /// "GET", "POST", …
    pub method: String,

    /// https://…
    pub url: String,

    /// The data you send with e.g. "POST".
    pub body: Vec<u8>,

    /// ("Accept", "*/*"), …
    pub headers: Headers,

    /// Request mode used on fetch.
    ///
    /// Used on Web to control CORS.
    pub mode: Mode,

    /// Cancel the request if it doesn't complete fast enough.
    pub timeout: Option<Duration>,

    /// Optional retry configuration.
    ///
    /// When set, failed requests will be retried according to this configuration.
    /// Use [`Request::with_retry`] to enable retries.
    pub retry: Option<RetryConfig>,
}

impl Request {
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

    /// Create a `GET` request with the given url.
    #[allow(clippy::needless_pass_by_value)]
    pub fn get(url: impl ToString) -> Self {
        Self {
            method: "GET".to_owned(),
            url: url.to_string(),
            body: vec![],
            headers: Headers::new(&[("Accept", "*/*")]),
            mode: Mode::default(),
            timeout: Some(Self::DEFAULT_TIMEOUT),
            retry: None,
        }
    }

    /// Create a `HEAD` request with the given url.
    #[allow(clippy::needless_pass_by_value)]
    pub fn head(url: impl ToString) -> Self {
        Self {
            method: "HEAD".to_owned(),
            url: url.to_string(),
            body: vec![],
            headers: Headers::new(&[("Accept", "*/*")]),
            mode: Mode::default(),
            timeout: Some(Self::DEFAULT_TIMEOUT),
            retry: None,
        }
    }

    /// Create a `POST` request with the given url and body.
    #[allow(clippy::needless_pass_by_value)]
    pub fn post(url: impl ToString, body: Vec<u8>) -> Self {
        Self {
            method: "POST".to_owned(),
            url: url.to_string(),
            body,
            headers: Headers::new(&[
                ("Accept", "*/*"),
                ("Content-Type", "text/plain; charset=utf-8"),
            ]),
            mode: Mode::default(),
            timeout: Some(Self::DEFAULT_TIMEOUT),
            retry: None,
        }
    }

    /// Multipart HTTP for both native and WASM.
    ///
    /// Requires the `multipart` feature to be enabled.
    ///
    /// Example:
    /// ```
    /// use std::io::Cursor;
    /// use ehttp::multipart::MultipartBuilder;
    /// let url = "https://www.example.com";
    /// let request = ehttp::Request::multipart(
    ///     url,
    ///     MultipartBuilder::new()
    ///         .add_text("label", "lorem ipsum")
    ///         .add_stream(
    ///             &mut Cursor::new(vec![0, 0, 0, 0]),
    ///             "4_empty_bytes",
    ///             Some("4_empty_bytes.png"),
    ///             None,
    ///         )
    ///         .unwrap(),
    /// );
    /// ehttp::fetch(request, |result| {});
    /// ```
    #[cfg(feature = "multipart")]
    pub fn multipart(url: impl ToString, builder: MultipartBuilder) -> Self {
        let (content_type, data) = builder.finish();
        Self {
            method: "POST".to_string(),
            url: url.to_string(),
            body: data,
            headers: Headers::new(&[("Accept", "*/*"), ("Content-Type", content_type.as_str())]),
            mode: Mode::default(),
            timeout: Some(Self::DEFAULT_TIMEOUT),
            retry: None,
        }
    }

    #[cfg(feature = "json")]
    /// Create a `POST` request with the given url and json body.
    #[allow(clippy::needless_pass_by_value)]
    pub fn json<T>(url: impl ToString, body: &T) -> serde_json::error::Result<Self>
    where
        T: ?Sized + Serialize,
    {
        Ok(Self {
            method: "POST".to_owned(),
            url: url.to_string(),
            body: serde_json::to_string(body)?.into_bytes(),
            headers: Headers::new(&[("Accept", "*/*"), ("Content-Type", "application/json")]),
            mode: Mode::default(),
            timeout: Some(Self::DEFAULT_TIMEOUT),
            retry: None,
        })
    }

    /// Set the request timeout.
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Enable retry with the given configuration.
    ///
    /// # Example
    /// ```
    /// use ehttp::{Request, RetryConfig};
    ///
    /// // Use default retry settings (3 retries, exponential backoff)
    /// let request = Request::get("https://example.com")
    ///     .with_retry(RetryConfig::default());
    ///
    /// // Custom retry configuration
    /// let request = Request::get("https://example.com")
    ///     .with_retry(RetryConfig::new(5)
    ///         .with_initial_delay_ms(500)
    ///         .with_max_delay_ms(10_000)
    ///         .with_retry_on_status(vec![429, 503]));
    /// ```
    pub fn with_retry(mut self, config: RetryConfig) -> Self {
        self.retry = Some(config);
        self
    }
}

/// Response from a completed HTTP request.
#[derive(Clone)]
pub struct Response {
    /// The URL we ended up at. This can differ from the request url when we have followed redirects.
    pub url: String,

    /// Did we get a 2xx response code?
    pub ok: bool,

    /// Status code (e.g. `404` for "File not found").
    pub status: u16,

    /// Status text (e.g. "File not found" for status code `404`).
    pub status_text: String,

    /// The returned headers.
    pub headers: Headers,

    /// The raw bytes of the response body.
    pub bytes: Vec<u8>,
}

impl Response {
    pub fn text(&self) -> Option<&str> {
        std::str::from_utf8(&self.bytes).ok()
    }

    #[cfg(feature = "json")]
    /// Convenience for getting json body
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> serde_json::Result<T> {
        serde_json::from_slice(self.bytes.as_slice())
    }

    /// Convenience for getting the `content-type` header.
    pub fn content_type(&self) -> Option<&str> {
        self.headers.get("content-type")
    }
}

impl std::fmt::Debug for Response {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            url,
            ok,
            status,
            status_text,
            headers,
            bytes,
        } = self;

        fmt.debug_struct("Response")
            .field("url", url)
            .field("ok", ok)
            .field("status", status)
            .field("status_text", status_text)
            .field("headers", headers)
            .field("bytes", &format!("{} bytes", bytes.len()))
            .finish_non_exhaustive()
    }
}

/// An HTTP response status line and headers used for the [`streaming`](crate::streaming) API.
#[derive(Clone, Debug)]
pub struct PartialResponse {
    /// The URL we ended up at. This can differ from the request url when we have followed redirects.
    pub url: String,

    /// Did we get a 2xx response code?
    pub ok: bool,

    /// Status code (e.g. `404` for "File not found").
    pub status: u16,

    /// Status text (e.g. "File not found" for status code `404`).
    pub status_text: String,

    /// The returned headers.
    pub headers: Headers,
}

impl PartialResponse {
    pub fn complete(self, bytes: Vec<u8>) -> Response {
        let Self {
            url,
            ok,
            status,
            status_text,
            headers,
        } = self;
        Response {
            url,
            ok,
            status,
            status_text,
            headers,
            bytes,
        }
    }
}

/// A description of an error.
///
/// This is only used when we fail to make a request.
/// Any response results in `Ok`, including things like 404 (file not found).
pub type Error = String;

/// A type-alias for `Result<T, ehttp::Error>`.
pub type Result<T> = std::result::Result<T, Error>;

// ----------------------------------------------------------------------------

/// Configuration for retry behavior with exponential backoff.
///
/// When a request fails due to a network error or receives a retryable HTTP status code,
/// it will be retried according to this configuration.
///
/// # Streaming Behavior
///
/// For streaming requests ([`streaming::fetch`](crate::streaming::fetch)), retries only occur
/// on initial connection failures or retryable status codes. Once streaming starts successfully,
/// chunk read errors will **not** trigger retries - the error will be passed to the callback.
///
/// # Example
/// ```
/// use ehttp::{Request, RetryConfig};
///
/// let request = Request::get("https://example.com")
///     .with_retry(RetryConfig::default());
/// ```
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts (0 = no retries, 1 = one retry, etc.)
    pub max_retries: u32,

    /// Initial delay before first retry (in milliseconds).
    /// Subsequent retries use exponential backoff: `delay = initial_delay_ms * 2^attempt`
    pub initial_delay_ms: u64,

    /// Maximum delay cap (in milliseconds).
    /// The delay will never exceed this value regardless of the number of retries.
    pub max_delay_ms: u64,

    /// HTTP status codes that should trigger a retry.
    /// Common retryable codes: 429 (Too Many Requests), 500, 502, 503, 504.
    pub retry_on_status: Vec<u16>,

    /// Whether to retry on network errors (connection failures, timeouts, DNS errors, etc.)
    pub retry_on_network_error: bool,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_delay_ms: 1000,
            max_delay_ms: 30_000,
            retry_on_status: vec![429, 500, 502, 503, 504],
            retry_on_network_error: true,
        }
    }
}

impl RetryConfig {
    /// Create a new retry configuration with the given maximum number of retries.
    #[inline]
    pub fn new(max_retries: u32) -> Self {
        Self {
            max_retries,
            ..Default::default()
        }
    }

    /// Set the initial delay before the first retry.
    #[inline]
    pub fn with_initial_delay_ms(mut self, delay_ms: u64) -> Self {
        self.initial_delay_ms = delay_ms;
        self
    }

    /// Set the maximum delay cap.
    #[inline]
    pub fn with_max_delay_ms(mut self, max_delay_ms: u64) -> Self {
        self.max_delay_ms = max_delay_ms;
        self
    }

    /// Set the HTTP status codes that should trigger a retry.
    #[inline]
    pub fn with_retry_on_status(mut self, status_codes: Vec<u16>) -> Self {
        self.retry_on_status = status_codes;
        self
    }

    /// Set whether to retry on network errors.
    #[inline]
    pub fn with_retry_on_network_error(mut self, retry: bool) -> Self {
        self.retry_on_network_error = retry;
        self
    }

    /// Calculate the delay for a given retry attempt using exponential backoff.
    pub fn delay_for_attempt(&self, attempt: u32) -> u64 {
        let delay = self.initial_delay_ms.saturating_mul(1u64 << attempt.min(31));
        delay.min(self.max_delay_ms)
    }

    /// Check if a given status code should trigger a retry.
    pub fn should_retry_status(&self, status: u16) -> bool {
        self.retry_on_status.contains(&status)
    }
}

/// Status of a retry operation, passed to the retry callback before waiting.
///
/// The callback is invoked when a request fails and will be retried.
/// Return `ControlFlow::Break(())` to cancel the retry and abort the request.
#[derive(Debug, Clone, Default)]
pub struct RetryStatus {
    /// Current attempt number (0 = first attempt failed, 1 = first retry failed, etc.)
    pub attempt: u32,

    /// Maximum number of retries configured.
    pub max_retries: u32,

    /// Milliseconds until the next retry attempt.
    pub delay_ms: u64,

    /// Error message that triggered the retry.
    pub error: String,

    /// HTTP status code if the retry was due to a status code (None if network error).
    pub status_code: Option<u16>,

    /// Total milliseconds elapsed since the first request attempt started.
    pub elapsed_ms: u64,
}
