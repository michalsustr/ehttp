//! Streaming HTTP client for both native and WASM.
//!
//! Requires the `streaming` feature to be enabled.
//!
//! Example:
//! ```
//! let your_chunk_handler = std::sync::Arc::new(|chunk: Vec<u8>| {
//!     if chunk.is_empty() {
//!         return std::ops::ControlFlow::Break(());
//!     }
//!
//!     println!("received chunk: {} bytes", chunk.len());
//!     std::ops::ControlFlow::Continue(())
//! });
//!
//! let url = "https://www.example.com";
//! let request = ehttp::Request::get(url);
//! ehttp::streaming::fetch(request, move |result: ehttp::Result<ehttp::streaming::Part>| {
//!     let part = match result {
//!         Ok(part) => part,
//!         Err(err) => {
//!             eprintln!("an error occurred while streaming `{url}`: {err}");
//!             return std::ops::ControlFlow::Break(());
//!         }
//!     };
//!
//!     match part {
//!         ehttp::streaming::Part::Response(response) => {
//!             println!("Status code: {:?}", response.status);
//!             if response.ok {
//!                 std::ops::ControlFlow::Continue(())
//!             } else {
//!                 std::ops::ControlFlow::Break(())
//!             }
//!         }
//!         ehttp::streaming::Part::Chunk(chunk) => {
//!             your_chunk_handler(chunk)
//!         }
//!     }
//! });
//! ```
//!
//! The streaming fetch works like the non-streaming fetch, but instead
//! of receiving the response in full, you receive parts of the response
//! as they are streamed in.
//!
//! ## Retry Support
//!
//! For retry status updates during streaming connections, use [`fetch_with_status`]:
//!
//! ```ignore
//! use ehttp::{Request, RetryConfig, RetryStatus};
//! use std::ops::ControlFlow;
//!
//! let request = Request::get("https://example.com")
//!     .with_retry(RetryConfig::default());
//!
//! ehttp::streaming::fetch_with_status(
//!     request,
//!     |result| { /* handle streaming parts */ ControlFlow::Continue(()) },
//!     |status: RetryStatus| {
//!         println!("Retrying in {}ms: {}", status.delay_ms, status.error);
//!         ControlFlow::Continue(()) // or Break(()) to cancel
//!     },
//! );
//! ```
//!
//! Note: Retries only occur on initial connection failures or retryable status codes.
//! Once streaming starts, there are no retries for chunk read errors.

use std::ops::ControlFlow;

use crate::{Request, RequestHandle, RetryStatus};

/// Performs a HTTP requests and calls the given callback once for the initial response,
/// and then once for each chunk in the response body.
///
/// You can abort the fetch by returning [`ControlFlow::Break`] from the callback,
/// or by calling [`RequestHandle::cancel`] on the returned handle.
///
/// If retry is configured in the request via [`Request::with_retry`],
/// failed connections will be automatically retried according to the [`RetryConfig`](crate::RetryConfig).
/// Note: Retries only occur on initial connection, not during streaming.
///
/// Returns a [`RequestHandle`] that can be used to cancel the request.
pub fn fetch(
    request: Request,
    on_data: impl 'static + Send + Fn(crate::Result<types::Part>) -> ControlFlow<()>,
) -> RequestHandle {
    #[cfg(not(target_arch = "wasm32"))]
    return native::fetch_streaming(request, Box::new(on_data));

    #[cfg(target_arch = "wasm32")]
    return web::fetch_streaming(request, Box::new(on_data));
}

/// Performs a streaming HTTP request with retry status callbacks.
///
/// This is similar to [`fetch`] but allows you to receive status updates
/// during retry operations via the `on_retry` callback.
///
/// The `on_retry` callback is called when a connection fails and will be retried.
/// Return `ControlFlow::Break(())` from the callback to cancel the request.
///
/// Note: Retries only occur on initial connection failures or retryable status codes.
/// Once streaming starts, there are no retries for chunk read errors.
///
/// # Example
/// ```ignore
/// use ehttp::{Request, RetryConfig, RetryStatus};
/// use std::ops::ControlFlow;
///
/// let request = Request::get("https://example.com")
///     .with_retry(RetryConfig::default());
///
/// ehttp::streaming::fetch_with_status(
///     request,
///     |result| {
///         // Handle streaming parts
///         ControlFlow::Continue(())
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
    on_data: impl 'static + Send + Fn(crate::Result<types::Part>) -> ControlFlow<()>,
    on_retry: impl 'static + Send + FnMut(RetryStatus) -> ControlFlow<()>,
) -> RequestHandle {
    #[cfg(not(target_arch = "wasm32"))]
    return native::fetch_streaming_with_status(request, on_data, on_retry);

    #[cfg(target_arch = "wasm32")]
    return web::fetch_streaming_with_status(request, on_data, on_retry);
}

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
pub use native::{fetch_streaming_blocking, fetch_streaming_blocking_with_status};

#[cfg(target_arch = "wasm32")]
mod web;
#[cfg(target_arch = "wasm32")]
pub use web::fetch_async_streaming;

mod types;

pub use self::types::Part;
