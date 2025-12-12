use std::ops::ControlFlow;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::native::interruptible_sleep;
use crate::types::PartialResponse;
use crate::{Request, RequestHandle, RetryStatus};

use super::Part;

/// Result of a streaming connection attempt.
enum StreamingAttemptResult {
    /// Successfully connected and got a response with reader
    Success {
        response: PartialResponse,
        reader: Box<dyn std::io::Read + Send>,
    },
    /// Network/transport error
    NetworkError(String),
}

/// Attempt a single streaming connection (before we start reading chunks).
fn attempt_streaming_connection(request: &Request) -> StreamingAttemptResult {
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
            return StreamingAttemptResult::NetworkError(err.to_string());
        }
    };

    let url = resp.get_url().to_owned();
    let status = resp.status();
    let status_text = resp.status_text().to_owned();
    let mut headers = crate::Headers::default();
    for key in &resp.headers_names() {
        if let Some(value) = resp.header(key) {
            headers.insert(key.to_ascii_lowercase(), value.to_owned());
        }
    }
    headers.sort();

    let response = PartialResponse {
        url,
        ok,
        status,
        status_text,
        headers,
    };

    let reader = resp.into_reader();

    StreamingAttemptResult::Success {
        response,
        reader: Box::new(reader),
    }
}

/// Performs a streaming HTTP request and blocks the thread until complete.
pub fn fetch_streaming_blocking(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
) {
    fetch_streaming_blocking_internal(request, on_data, None, None::<&mut fn(RetryStatus) -> ControlFlow<()>>);
}

/// Performs a streaming HTTP request with retry status callback.
pub fn fetch_streaming_blocking_with_status(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
    mut on_retry: impl FnMut(RetryStatus) -> ControlFlow<()>,
) {
    fetch_streaming_blocking_internal(request, on_data, None, Some(&mut on_retry));
}

fn fetch_streaming_blocking_internal<F: FnMut(RetryStatus) -> ControlFlow<()>>(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
    handle: Option<&RequestHandle>,
    mut on_retry: Option<&mut F>,
) {
    let start_time = std::time::Instant::now();

    let cancelled = handle.map(|h| h.cancelled.clone());
    let is_cancelled = || {
        cancelled
            .as_ref()
            .map(|c| c.load(Ordering::SeqCst))
            .unwrap_or(false)
    };

    let retry_config = request.retry.as_ref();
    let max_retries = retry_config.map(|c| c.max_retries).unwrap_or(0);

    let mut attempt = 0u32;

    // Retry loop - only retries on initial connection, not during streaming
    let (response, mut reader) = loop {
        if is_cancelled() {
            return;
        }

        // Determine if we should retry based on the result
        let (should_retry, error_msg, status_code, result) = match attempt_streaming_connection(&request) {
            StreamingAttemptResult::Success { response, reader } => {
                let retry = retry_config
                    .map(|c| attempt < max_retries && c.should_retry_status(response.status))
                    .unwrap_or(false);
                let error = format!("HTTP {} {}", response.status, response.status_text);
                let status = Some(response.status);
                (retry, error, status, Ok((response, reader)))
            }
            StreamingAttemptResult::NetworkError(err) => {
                let retry = retry_config
                    .map(|c| attempt < max_retries && c.retry_on_network_error)
                    .unwrap_or(false);
                (retry, err.clone(), None, Err(err))
            }
        };

        if should_retry {
            // Re-check cancellation before calling callback to avoid race conditions
            if is_cancelled() {
                return;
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
                    return;
                }
            }

            if !interruptible_sleep(Duration::from_millis(delay_ms), cancelled.as_ref()) {
                return;
            }
            attempt += 1;
            continue;
        }

        match result {
            Ok((response, reader)) => break (response, reader),
            Err(err) => {
                if !is_cancelled() {
                    let _ = on_data(Err(err));
                }
                return;
            }
        }
    };

    if is_cancelled() {
        return;
    }

    if on_data(Ok(Part::Response(response))).is_break() {
        return;
    };

    // Stream the body - no retries once we start streaming
    loop {
        if is_cancelled() {
            return;
        }

        let mut buf = vec![0; 2048];
        match reader.read(&mut buf) {
            Ok(n) if n > 0 => {
                let chunk = buf[..n].to_vec();
                if is_cancelled() {
                    return;
                }
                if on_data(Ok(Part::Chunk(chunk))).is_break() {
                    return;
                };
            }
            Ok(_) => {
                if !is_cancelled() {
                    let _ = on_data(Ok(Part::Chunk(vec![])));
                }
                break;
            }
            Err(err) => {
                if request.method == "HEAD" && err.kind() == std::io::ErrorKind::UnexpectedEof {
                    if !is_cancelled() {
                        let _ = on_data(Ok(Part::Chunk(vec![])));
                    }
                    break;
                } else {
                    if !is_cancelled() {
                        let _ = on_data(Err(format!("Failed to read response body: {err}")));
                    }
                    return;
                }
            }
        };
    }
}

pub(crate) fn fetch_streaming(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let handle_clone = handle.clone();

    std::thread::Builder::new()
        .name("ehttp".to_owned())
        .spawn(move || {
            fetch_streaming_blocking_internal(
                request,
                on_data,
                Some(&handle_clone),
                None::<&mut fn(RetryStatus) -> ControlFlow<()>>,
            )
        })
        .expect("Failed to spawn ehttp thread");

    handle
}

/// Performs a streaming HTTP request with retry status callbacks.
///
/// The `on_retry` callback is called when a connection fails and will be retried.
/// Return `ControlFlow::Break(())` from the callback to cancel the request.
pub fn fetch_streaming_with_status(
    request: Request,
    on_data: impl 'static + Send + Fn(crate::Result<Part>) -> ControlFlow<()>,
    mut on_retry: impl 'static + Send + FnMut(RetryStatus) -> ControlFlow<()>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let handle_clone = handle.clone();

    std::thread::Builder::new()
        .name("ehttp".to_owned())
        .spawn(move || {
            fetch_streaming_blocking_internal(
                request,
                Box::new(on_data),
                Some(&handle_clone),
                Some(&mut on_retry),
            )
        })
        .expect("Failed to spawn ehttp thread");

    handle
}
