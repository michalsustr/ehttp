//! Minimal HTTP client for both native and WASM.
//!
//! Example:
//! ```
//! let request = ehttp::Request::get("https://www.example.com");
//! let handle = ehttp::fetch(request, move |result: ehttp::Result<ehttp::Response>| {
//!     println!("Status code: {:?}", result.unwrap().status);
//! });
//!
//! // Optionally cancel the request:
//! // handle.cancel();
//! ```
//!
//! ## Retry Support
//!
//! You can configure automatic retries with exponential backoff:
//!
//! ```
//! use ehttp::{Request, RetryConfig};
//!
//! let request = Request::get("https://www.example.com")
//!     .with_retry(RetryConfig::default());
//!
//! ehttp::fetch(request, |result| {
//!     println!("Result: {:?}", result);
//! });
//! ```
//!
//! For retry status updates, use [`fetch_with_status`]:
//!
//! ```ignore
//! use ehttp::{Request, RetryConfig, RetryStatus};
//! use std::ops::ControlFlow;
//!
//! let request = Request::get("https://example.com")
//!     .with_retry(RetryConfig::default());
//!
//! ehttp::fetch_with_status(
//!     request,
//!     |result| { /* handle result */ },
//!     |status: RetryStatus| {
//!         println!("Retrying in {}ms: {}", status.delay_ms, status.error);
//!         ControlFlow::Continue(()) // or Break(()) to cancel
//!     },
//! );
//! ```
//!
//! The given callback is called when the request is completed (unless cancelled).
//! You can communicate the results back to the main thread using something like:
//!
//! * Channels (e.g. [`std::sync::mpsc::channel`](https://doc.rust-lang.org/std/sync/mpsc/fn.channel.html)).
//! * `Arc<Mutex<_>>`
//! * [`poll_promise::Promise`](https://docs.rs/poll-promise)
//! * [`eventuals::Eventual`](https://docs.rs/eventuals/latest/eventuals/struct.Eventual.html)
//! * [`tokio::sync::watch::channel`](https://docs.rs/tokio/latest/tokio/sync/watch/fn.channel.html)
//!
//! ## Feature flags
#![doc = document_features::document_features!()]
//!

/// Performs an HTTP request and calls the given callback when done.
///
/// Returns a [`RequestHandle`] that can be used to cancel the request.
/// If cancelled, the callback will not be invoked.
///
/// If retry is configured in the request via [`Request::with_retry`],
/// failed requests will be automatically retried according to the [`RetryConfig`].
///
/// `Ok` is returned if we get a response, even if it's a 404.
///
/// `Err` can happen for a number of reasons:
/// * No internet connection
/// * Connection timed out
/// * DNS resolution failed
/// * Firewall or proxy blocked the request
/// * Server is not reachable
/// * The URL is invalid
/// * Server's SSL cert is invalid
/// * CORS errors
/// * The initial GET which returned HTML contained CSP headers to block access to the resource
/// * A browser extension blocked the request (e.g. ad blocker)
/// * …
pub fn fetch(
    request: Request,
    on_done: impl 'static + Send + FnOnce(Result<Response>),
) -> RequestHandle {
    #[cfg(not(target_arch = "wasm32"))]
    return native::fetch(request, Box::new(on_done));

    #[cfg(target_arch = "wasm32")]
    return web::fetch(request, Box::new(on_done));
}

/// Performs an HTTP request with retry status callbacks.
///
/// This is similar to [`fetch`] but allows you to receive status updates
/// during retry operations via the `on_retry` callback.
///
/// Returns a [`RequestHandle`] that can be used to cancel the request.
/// If cancelled, neither callback will be invoked.
///
/// The `on_retry` callback is called when a request fails and will be retried.
/// Return `ControlFlow::Break(())` from the callback to cancel the request.
///
/// # Example
/// ```ignore
/// use ehttp::{Request, RetryConfig, RetryStatus};
/// use std::ops::ControlFlow;
///
/// let request = Request::get("https://example.com")
///     .with_retry(RetryConfig::default());
///
/// ehttp::fetch_with_status(
///     request,
///     |result| {
///         println!("Done: {:?}", result);
///     },
///     |status: RetryStatus| {
///         println!("Retry {} of {} in {}ms: {}",
///             status.attempt + 1,
///             status.max_retries,
///             status.delay_ms,
///             status.error);
///         ControlFlow::Continue(())
///     },
/// );
/// ```
pub fn fetch_with_status(
    request: Request,
    on_done: impl 'static + Send + FnOnce(Result<Response>),
    on_retry: impl 'static + Send + FnMut(RetryStatus) -> std::ops::ControlFlow<()>,
) -> RequestHandle {
    #[cfg(not(target_arch = "wasm32"))]
    return native::fetch_with_status(request, on_done, on_retry);

    #[cfg(target_arch = "wasm32")]
    return web::fetch_with_status(request, on_done, on_retry);
}

/// Performs an `async` HTTP request.
///
/// Available on following platforms:
/// - web
/// - native behind the `native-async` feature.
///
/// Returns a [`RequestHandle`] that can be used to cancel the request,
/// along with a future that resolves to the response.
///
/// If retry is configured in the request via [`Request::with_retry`],
/// failed requests will be automatically retried according to the [`RetryConfig`].
///
/// `Ok` is returned if we get a response, even if it's a 404.
///
/// `Err` can happen for a number of reasons:
/// * No internet connection
/// * Connection timed out
/// * DNS resolution failed
/// * Firewall or proxy blocked the request
/// * Server is not reachable
/// * The URL is invalid
/// * Server's SSL cert is invalid
/// * CORS errors
/// * The initial GET which returned HTML contained CSP headers to block access to the resource
/// * A browser extension blocked the request (e.g. ad blocker)
/// * …
#[cfg(any(target_arch = "wasm32", feature = "native-async"))]
pub fn fetch_async(
    request: Request,
) -> (
    RequestHandle,
    impl std::future::Future<Output = Result<Response>>,
) {
    #[cfg(not(target_arch = "wasm32"))]
    return native::fetch_async(request);

    #[cfg(target_arch = "wasm32")]
    return web::fetch_async(&request);
}

mod types;
pub use types::{
    Error, Headers, PartialResponse, Request, RequestHandle, Response, Result, RetryConfig,
    RetryStatus,
};

#[cfg(target_arch = "wasm32")]
pub use types::Mode;

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
pub use native::{fetch_blocking, fetch_blocking_with_status};

#[cfg(all(not(target_arch = "wasm32"), feature = "native-async"))]
pub use native::fetch_async_with_status;

#[cfg(target_arch = "wasm32")]
mod web;
#[cfg(target_arch = "wasm32")]
pub use web::spawn_future;

#[cfg(feature = "streaming")]
pub mod streaming;

#[cfg(feature = "multipart")]
pub mod multipart;

#[deprecated = "Use ehttp::Headers::new"]
pub fn headers(headers: &[(&str, &str)]) -> Headers {
    Headers::new(headers)
}
