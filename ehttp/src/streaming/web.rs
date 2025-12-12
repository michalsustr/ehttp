use std::ops::ControlFlow;

use futures_util::Stream;
use futures_util::StreamExt;
use wasm_bindgen::prelude::*;

use crate::web::{
    fetch_base_with_signal, get_response_base, interruptible_sleep_ms, is_cancelled, spawn_future,
    string_from_fetch_error,
};
use crate::{Request, RequestHandle, RetryStatus};

use super::types::Part;

/// Result of a streaming connection attempt.
enum StreamingAttemptResult {
    /// Successfully connected with stream
    Success(Box<dyn Stream<Item = Result<Part, JsValue>> + Unpin>),
    /// Network error
    NetworkError(String),
    /// Cancelled
    Cancelled,
}

/// Only available when compiling for web.
///
/// NOTE: `Ok(…)` is returned on network error.
/// `Err` is only for failure to use the fetch API.
///
/// Returns a [`RequestHandle`] that can be used to cancel the request,
/// along with a stream of response parts.
#[cfg(feature = "streaming")]
pub fn fetch_async_streaming(
    request: &Request,
) -> (
    RequestHandle,
    impl std::future::Future<Output = crate::Result<impl Stream<Item = crate::Result<Part>>>>,
) {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();
    let request = request.clone();

    let future = async move {
        let stream = fetch_jsvalue_stream_with_signal(request, Some(signal))
            .await
            .map_err(string_from_fetch_error)?;
        Ok(stream.map(|result| result.map_err(string_from_fetch_error)))
    };

    (handle, future)
}

#[cfg(feature = "streaming")]
async fn fetch_jsvalue_stream_with_signal(
    request: Request,
    signal: Option<web_sys::AbortSignal>,
) -> Result<impl Stream<Item = Result<Part, JsValue>>, JsValue> {
    use js_sys::Uint8Array;

    let response = fetch_base_with_signal(&request, signal).await?;
    let body = wasm_streams::ReadableStream::from_raw(
        response.body().ok_or("response has no body")?.dyn_into()?,
    );

    // returns a `Part::Response` followed by all the chunks in `body` as `Part::Chunk`
    Ok(
        futures_util::stream::once(futures_util::future::ready(Ok(Part::Response(
            get_response_base(&response)?,
        ))))
        .chain(
            body.into_stream()
                .map(|value| value.map(|value| Part::Chunk(Uint8Array::new(&value).to_vec()))),
        ),
    )
}

/// Attempt a single streaming connection.
async fn attempt_streaming_connection(
    request: &Request,
    signal: web_sys::AbortSignal,
    signal_check: &web_sys::AbortSignal,
) -> StreamingAttemptResult {
    match fetch_jsvalue_stream_with_signal(request.clone(), Some(signal)).await {
        Ok(stream) => StreamingAttemptResult::Success(Box::new(stream)),
        Err(e) => {
            if is_cancelled(&e, signal_check) {
                StreamingAttemptResult::Cancelled
            } else {
                StreamingAttemptResult::NetworkError(string_from_fetch_error(e))
            }
        }
    }
}

/// Internal implementation of streaming fetch with retry support.
async fn fetch_streaming_with_retry_internal(
    request: Request,
    signal: web_sys::AbortSignal,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()>>,
    mut on_retry: Option<Box<dyn FnMut(RetryStatus) -> ControlFlow<()>>>,
) {
    let start_time = js_sys::Date::now();

    let retry_config = request.retry.as_ref();
    let max_retries = retry_config.map(|c| c.max_retries).unwrap_or(0);

    let mut attempt = 0u32;

    // Main retry loop - handles both connection retries and status code retries
    'retry: loop {
        if signal.aborted() {
            return;
        }

        // Attempt connection
        let mut stream = match attempt_streaming_connection(&request, signal.clone(), &signal).await
        {
            StreamingAttemptResult::Success(stream) => stream,
            StreamingAttemptResult::NetworkError(err) => {
                let should_retry = retry_config
                    .map(|c| attempt < max_retries && c.retry_on_network_error)
                    .unwrap_or(false);
                if should_retry {
                    // Re-check cancellation before calling callback to avoid race conditions
                    if signal.aborted() {
                        return;
                    }
                    let delay_ms = retry_config.unwrap().delay_for_attempt(attempt);
                    if let Some(ref mut callback) = on_retry {
                        if callback(RetryStatus {
                            attempt,
                            max_retries,
                            delay_ms,
                            error: err,
                            status_code: None,
                            elapsed_ms: (js_sys::Date::now() - start_time) as u64,
                        })
                        .is_break()
                        {
                            return;
                        }
                    }
                    if !interruptible_sleep_ms(delay_ms, &signal).await {
                        return;
                    }
                    attempt += 1;
                    continue 'retry;
                }
                let _ = on_data(Err(err));
                return;
            }
            StreamingAttemptResult::Cancelled => return,
        };

        // Process the stream
        let mut first_part = true;
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(part) => {
                    // Check for retryable status code on the first part (Response)
                    if first_part {
                        first_part = false;
                        if let Part::Response(ref response) = part {
                            let should_retry = retry_config
                                .map(|c| attempt < max_retries && c.should_retry_status(response.status))
                                .unwrap_or(false);
                            if should_retry {
                                // Re-check cancellation before calling callback to avoid race conditions
                                if signal.aborted() {
                                    return;
                                }
                                let delay_ms = retry_config.unwrap().delay_for_attempt(attempt);
                                let error =
                                    format!("HTTP {} {}", response.status, response.status_text);
                                if let Some(ref mut callback) = on_retry {
                                    if callback(RetryStatus {
                                        attempt,
                                        max_retries,
                                        delay_ms,
                                        error,
                                        status_code: Some(response.status),
                                        elapsed_ms: (js_sys::Date::now() - start_time) as u64,
                                    })
                                    .is_break()
                                    {
                                        return;
                                    }
                                }
                                if !interruptible_sleep_ms(delay_ms, &signal).await {
                                    return;
                                }
                                attempt += 1;
                                continue 'retry;
                            }
                        }
                    }

                    if on_data(Ok(part)).is_break() {
                        return;
                    }
                }
                Err(e) => {
                    if !is_cancelled(&e, &signal) {
                        let _ = on_data(Err(string_from_fetch_error(e)));
                    }
                    return;
                }
            }
        }

        // Stream completed successfully
        let _ = on_data(Ok(Part::Chunk(vec![])));
        return;
    }
}

pub(crate) fn fetch_streaming(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();

    spawn_future(async move {
        fetch_streaming_with_retry_internal(request, signal, on_data, None).await;
    });

    handle
}

/// Performs a streaming HTTP request with retry status callbacks.
///
/// The `on_retry` callback is called when a connection fails and will be retried.
/// Return `ControlFlow::Break(())` from the callback to cancel the request.
pub fn fetch_streaming_with_status(
    request: Request,
    on_data: impl 'static + Fn(crate::Result<Part>) -> ControlFlow<()>,
    on_retry: impl 'static + FnMut(RetryStatus) -> ControlFlow<()>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();

    spawn_future(async move {
        fetch_streaming_with_retry_internal(
            request,
            signal,
            Box::new(on_data),
            Some(Box::new(on_retry)),
        )
        .await;
    });

    handle
}
