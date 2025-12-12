use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::{Request, RequestHandle, Response, RetryStatus};

#[cfg(feature = "native-async")]
use async_channel::{Receiver, Sender};

/// Result of a single fetch attempt, used internally for retry logic.
enum FetchAttemptResult {
    /// Request succeeded (may still be a non-2xx status)
    Success(Response),
    /// Network error occurred
    NetworkError(String),
}

/// Perform a single HTTP request attempt without retry logic.
fn fetch_single(request: &Request) -> FetchAttemptResult {
    let mut req = ureq::request(&request.method, &request.url);

    if let Some(timeout) = request.timeout {
        req = req.timeout(timeout);
    }

    for (k, v) in &request.headers {
        req = req.set(k, v);
    }

    let resp = if request.body.is_empty() {
        req.call()
    } else {
        req.send_bytes(&request.body)
    };

    let (ok, resp) = match resp {
        Ok(resp) => (true, resp),
        Err(ureq::Error::Status(_, resp)) => (false, resp),
        Err(ureq::Error::Transport(err)) => {
            return FetchAttemptResult::NetworkError(err.to_string());
        }
    };

    let url = resp.get_url().to_owned();
    let status = resp.status();
    let status_text = resp.status_text().to_owned();
    let mut headers = crate::Headers::default();
    for key in &resp.headers_names() {
        if let Some(value) = resp.header(key) {
            headers.insert(key, value.to_owned());
        }
    }
    headers.sort();

    let mut reader = resp.into_reader();
    let mut bytes = vec![];
    use std::io::Read as _;
    if let Err(err) = reader.read_to_end(&mut bytes) {
        if request.method == "HEAD" && err.kind() == std::io::ErrorKind::UnexpectedEof {
            // We don't really expect a body for HEAD requests, so this is fine.
        } else {
            return FetchAttemptResult::NetworkError(format!("Failed to read response body: {err}"));
        }
    }

    FetchAttemptResult::Success(Response {
        url,
        ok,
        status,
        status_text,
        headers,
        bytes,
    })
}

/// Sleep for a duration, but check for cancellation periodically.
/// Returns true if sleep completed, false if cancelled.
pub(crate) fn interruptible_sleep(duration: Duration, cancelled: Option<&Arc<AtomicBool>>) -> bool {
    const CHECK_INTERVAL: Duration = Duration::from_millis(100);

    let mut remaining = duration;
    while remaining > Duration::ZERO {
        // Check cancellation
        if let Some(cancelled) = cancelled {
            if cancelled.load(Ordering::SeqCst) {
                return false;
            }
        }

        let sleep_time = remaining.min(CHECK_INTERVAL);
        std::thread::sleep(sleep_time);
        remaining = remaining.saturating_sub(sleep_time);
    }
    true
}

/// Internal result type for fetch with cancellation support.
enum FetchInternalResult {
    Success(Response),
    Error(String),
    Cancelled,
}

/// Internal implementation of blocking fetch with retry support and optional status callback.
fn fetch_blocking_internal(
    request: &Request,
    cancelled: Option<&Arc<AtomicBool>>,
    mut on_retry: Option<&mut dyn FnMut(RetryStatus) -> ControlFlow<()>>,
) -> FetchInternalResult {
    let start_time = std::time::Instant::now();

    let is_cancelled = || {
        cancelled
            .map(|c| c.load(Ordering::SeqCst))
            .unwrap_or(false)
    };

    let retry_config = request.retry.as_ref();
    let max_retries = retry_config.map(|c| c.max_retries).unwrap_or(0);

    let mut attempt = 0u32;

    loop {
        if is_cancelled() {
            return FetchInternalResult::Cancelled;
        }

        // Determine if we should retry based on the result
        let (should_retry, error_msg, status_code, result_or_error) = match fetch_single(request) {
            FetchAttemptResult::Success(response) => {
                let retry = retry_config
                    .map(|c| attempt < max_retries && c.should_retry_status(response.status))
                    .unwrap_or(false);
                let error = format!("HTTP {} {}", response.status, response.status_text);
                let status = Some(response.status);
                (retry, error, status, Ok(response))
            }
            FetchAttemptResult::NetworkError(err) => {
                let retry = retry_config
                    .map(|c| attempt < max_retries && c.retry_on_network_error)
                    .unwrap_or(false);
                (retry, err.clone(), None, Err(err))
            }
        };

        if should_retry {
            // Re-check cancellation before calling callback to avoid race conditions
            if is_cancelled() {
                return FetchInternalResult::Cancelled;
            }

            let config = retry_config.unwrap(); // Safe: should_retry implies config exists
            let delay_ms = config.delay_for_attempt(attempt);

            if let Some(ref mut callback) = on_retry {
                if callback(RetryStatus {
                    attempt,
                    max_retries,
                    delay_ms,
                    error: error_msg,
                    status_code,
                    elapsed_ms: start_time.elapsed().as_millis() as u64,
                })
                .is_break()
                {
                    return FetchInternalResult::Cancelled;
                }
            }

            if !interruptible_sleep(Duration::from_millis(delay_ms), cancelled) {
                return FetchInternalResult::Cancelled;
            }
            attempt += 1;
            continue;
        }

        return match result_or_error {
            Ok(response) => FetchInternalResult::Success(response),
            Err(err) => FetchInternalResult::Error(err),
        };
    }
}

/// Performs a HTTP request and blocks the thread until it is done.
///
/// Only available when compiling for native.
///
/// If retry is configured in the request, this function will automatically retry
/// failed requests according to the [`RetryConfig`].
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
pub fn fetch_blocking(request: &Request) -> crate::Result<Response> {
    match fetch_blocking_internal(request, None, None) {
        FetchInternalResult::Success(response) => Ok(response),
        FetchInternalResult::Error(err) => Err(err),
        FetchInternalResult::Cancelled => Err("Request cancelled".to_owned()),
    }
}

/// Performs a HTTP request and blocks the thread until it is done,
/// with a callback for retry status updates.
///
/// Only available when compiling for native.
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
/// let response = ehttp::fetch_blocking_with_status(&request, |status: RetryStatus| {
///     println!("Retry {} of {} in {}ms: {}",
///         status.attempt + 1,
///         status.max_retries,
///         status.delay_ms,
///         status.error);
///     ControlFlow::Continue(())
/// });
/// ```
pub fn fetch_blocking_with_status(
    request: &Request,
    mut on_retry: impl FnMut(RetryStatus) -> ControlFlow<()>,
) -> crate::Result<Response> {
    match fetch_blocking_internal(request, None, Some(&mut on_retry)) {
        FetchInternalResult::Success(response) => Ok(response),
        FetchInternalResult::Error(err) => Err(err),
        FetchInternalResult::Cancelled => Err("Request cancelled".to_owned()),
    }
}

// ----------------------------------------------------------------------------

pub(crate) fn fetch(
    request: Request,
    on_done: Box<dyn FnOnce(crate::Result<Response>) + Send>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let cancelled = handle.cancelled.clone();

    std::thread::Builder::new()
        .name("ehttp".to_owned())
        .spawn(move || {
            match fetch_blocking_internal(&request, Some(&cancelled), None) {
                FetchInternalResult::Success(response) => {
                    if !cancelled.load(Ordering::SeqCst) {
                        on_done(Ok(response));
                    }
                }
                FetchInternalResult::Error(err) => {
                    if !cancelled.load(Ordering::SeqCst) {
                        on_done(Err(err));
                    }
                }
                FetchInternalResult::Cancelled => {
                    // Don't invoke callback if cancelled
                }
            }
        })
        .expect("Failed to spawn ehttp thread");

    handle
}

/// Performs an HTTP request with retry support and status callbacks.
///
/// This is similar to [`fetch`] but allows you to receive status updates
/// during retry operations via the `on_retry` callback.
///
/// The `on_retry` callback is called on the background thread when a request
/// fails and will be retried. Return `ControlFlow::Break(())` to cancel.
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
///     move |result| {
///         println!("Done: {:?}", result);
///     },
///     move |status| {
///         println!("Retrying: {}", status.error);
///         ControlFlow::Continue(())
///     },
/// );
/// ```
pub fn fetch_with_status(
    request: Request,
    on_done: impl 'static + Send + FnOnce(crate::Result<Response>),
    on_retry: impl 'static + Send + FnMut(RetryStatus) -> ControlFlow<()>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let cancelled = handle.cancelled.clone();

    std::thread::Builder::new()
        .name("ehttp".to_owned())
        .spawn(move || {
            let mut on_retry = on_retry;
            match fetch_blocking_internal(&request, Some(&cancelled), Some(&mut on_retry)) {
                FetchInternalResult::Success(response) => {
                    if !cancelled.load(Ordering::SeqCst) {
                        on_done(Ok(response));
                    }
                }
                FetchInternalResult::Error(err) => {
                    if !cancelled.load(Ordering::SeqCst) {
                        on_done(Err(err));
                    }
                }
                FetchInternalResult::Cancelled => {
                    // Don't invoke callback if cancelled
                }
            }
        })
        .expect("Failed to spawn ehttp thread");

    handle
}

#[cfg(feature = "native-async")]
pub(crate) fn fetch_async(
    request: Request,
) -> (
    RequestHandle,
    impl std::future::Future<Output = crate::Result<Response>>,
) {
    let (tx, rx): (
        Sender<crate::Result<Response>>,
        Receiver<crate::Result<Response>>,
    ) = async_channel::bounded(1);

    let handle = fetch(
        request,
        Box::new(move |received| tx.send_blocking(received).unwrap()),
    );

    let future = async move {
        rx.recv()
            .await
            .map_err(|err| err.to_string())?
    };

    (handle, future)
}

/// Performs an async HTTP request with retry support and returns a receiver for status updates.
///
/// Returns a tuple of:
/// - A [`RequestHandle`] that can be used to cancel the request
/// - A receiver for [`RetryStatus`] updates
/// - A future that resolves to the response
///
/// Note: To cancel from the receiver side, use `handle.cancel()`.
///
/// # Example
/// ```ignore
/// use ehttp::{Request, RetryConfig};
///
/// let request = Request::get("https://example.com")
///     .with_retry(RetryConfig::default());
///
/// let (handle, retry_rx, future) = ehttp::fetch_async_with_status(request);
///
/// // In another task, poll retry_rx for status updates
/// // while let Ok(status) = retry_rx.try_recv() { ... }
///
/// let response = future.await;
/// ```
#[cfg(feature = "native-async")]
pub fn fetch_async_with_status(
    request: Request,
) -> (
    RequestHandle,
    Receiver<RetryStatus>,
    impl std::future::Future<Output = crate::Result<Response>>,
) {
    let (result_tx, result_rx): (
        Sender<crate::Result<Response>>,
        Receiver<crate::Result<Response>>,
    ) = async_channel::bounded(1);

    let (retry_tx, retry_rx): (Sender<RetryStatus>, Receiver<RetryStatus>) =
        async_channel::unbounded();

    let handle = fetch_with_status(
        request,
        move |received| {
            let _ = result_tx.send_blocking(received);
        },
        move |status| {
            let _ = retry_tx.send_blocking(status);
            ControlFlow::Continue(())
        },
    );

    let future = async move {
        result_rx.recv().await.map_err(|err| err.to_string())?
    };

    (handle, retry_rx, future)
}
