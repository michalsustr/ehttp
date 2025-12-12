use std::ops::ControlFlow;

use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

use crate::types::PartialResponse;
use crate::{Request, RequestHandle, Response, RetryStatus};

/// Binds the JavaScript `fetch` method for use in both Node.js (>= v18.0) and browser environments.
#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = fetch)]
    fn fetch_with_request(input: &web_sys::Request) -> js_sys::Promise;
}

/// Sleep for a given number of milliseconds using JavaScript setTimeout.
/// Returns true if sleep completed, false if cancelled.
pub(crate) async fn interruptible_sleep_ms(ms: u64, signal: &web_sys::AbortSignal) -> bool {
    const CHECK_INTERVAL: u64 = 100; // Check cancellation every 100ms

    let mut remaining = ms;
    while remaining > 0 {
        // Check cancellation
        if signal.aborted() {
            return false;
        }

        let sleep_time = remaining.min(CHECK_INTERVAL);
        let promise = js_sys::Promise::new(&mut |resolve, _reject| {
            let window = web_sys::window();
            if let Some(window) = window {
                let _ = window.set_timeout_with_callback_and_timeout_and_arguments_0(
                    &resolve,
                    sleep_time as i32,
                );
            } else {
                // Fallback for non-window environments (e.g., Web Workers)
                let _ = resolve.call0(&JsValue::undefined());
            }
        });
        let _ = JsFuture::from(promise).await;
        remaining = remaining.saturating_sub(sleep_time);
    }
    true
}

/// Result of a single fetch attempt, used internally for retry logic.
enum FetchAttemptResult {
    /// Request succeeded (may still be a non-2xx status)
    Success(Response),
    /// Network error occurred
    NetworkError(String),
    /// Request was cancelled
    Cancelled,
}

/// This should only be used to handle opaque exceptions thrown by the `fetch` call.
pub(crate) fn string_from_fetch_error(value: JsValue) -> String {
    value.as_string().unwrap_or_else(|| {
        // TypeError means that this is an opaque `network error`, as defined by the spec:
        // https://fetch.spec.whatwg.org/
        if value.has_type::<js_sys::TypeError>() {
            web_sys::console::error_1(&value);
            "Failed to fetch, check the developer console for details".to_owned()
        } else {
            format!("{:#?}", value)
        }
    })
}

/// Check if the error is an AbortError AND the signal was actually aborted by us.
pub(crate) fn is_cancelled(value: &JsValue, signal: &web_sys::AbortSignal) -> bool {
    // Only treat as cancelled if:
    // 1. The error is an AbortError
    // 2. The signal was actually aborted (we called cancel())
    let is_abort_error = value
        .dyn_ref::<js_sys::Error>()
        .map_or(false, |err| err.name() == "AbortError");

    is_abort_error && signal.aborted()
}

#[allow(dead_code)]
pub(crate) async fn fetch_base(request: &Request) -> Result<web_sys::Response, JsValue> {
    fetch_base_with_signal(request, None).await
}

pub(crate) async fn fetch_base_with_signal(
    request: &Request,
    signal: Option<web_sys::AbortSignal>,
) -> Result<web_sys::Response, JsValue> {
    let mut opts = web_sys::RequestInit::new();
    opts.method(&request.method);
    opts.mode(request.mode.into());

    if let Some(signal) = signal {
        opts.signal(Some(&signal));
    }

    if !request.body.is_empty() {
        let body_bytes: &[u8] = &request.body;
        let body_array: js_sys::Uint8Array = body_bytes.into();
        let js_value: &JsValue = body_array.as_ref();
        opts.body(Some(js_value));
    }

    let js_request = web_sys::Request::new_with_str_and_init(&request.url, &opts)?;

    for (k, v) in &request.headers {
        js_request.headers().set(k, v)?;
    }

    let response = JsFuture::from(fetch_with_request(&js_request)).await?;
    let response: web_sys::Response = response.dyn_into()?;

    Ok(response)
}

pub(crate) fn get_response_base(response: &web_sys::Response) -> Result<PartialResponse, JsValue> {
    // https://developer.mozilla.org/en-US/docs/Web/API/Headers
    // "Note: When Header values are iterated over, […] values from duplicate header names are combined."
    // TODO: support duplicate header names
    let js_headers: web_sys::Headers = response.headers();
    let js_iter = js_sys::try_iter(&js_headers)
        .expect("headers try_iter")
        .expect("headers have an iterator");

    let mut headers = crate::Headers::default();
    for item in js_iter {
        let item = item.expect("headers iterator");
        let array: js_sys::Array = item.into();
        let v: Vec<JsValue> = array.to_vec();

        let key = v[0]
            .as_string()
            .ok_or_else(|| JsValue::from_str("headers name"))?;
        let value = v[1]
            .as_string()
            .ok_or_else(|| JsValue::from_str("headers value"))?;

        headers.insert(key, value);
    }

    Ok(PartialResponse {
        url: response.url(),
        ok: response.ok(),
        status: response.status(),
        status_text: response.status_text(),
        headers,
    })
}

/// NOTE: `Ok(…)` is returned on network error.
/// `Err` is only for failure to use the fetch API.
#[allow(dead_code)]
async fn fetch_jsvalue(request: &Request) -> Result<Response, JsValue> {
    fetch_jsvalue_with_signal(request.clone(), None).await
}

/// NOTE: `Ok(…)` is returned on network error.
/// `Err` is only for failure to use the fetch API.
async fn fetch_jsvalue_with_signal(
    request: Request,
    signal: Option<web_sys::AbortSignal>,
) -> Result<Response, JsValue> {
    let response = fetch_base_with_signal(&request, signal).await?;

    let array_buffer = JsFuture::from(response.array_buffer()?).await?;
    let uint8_array = js_sys::Uint8Array::new(&array_buffer);
    let bytes = uint8_array.to_vec();

    let base = get_response_base(&response)?;

    Ok(Response {
        url: base.url,
        ok: base.ok,
        status: base.status,
        status_text: base.status_text,
        bytes,
        headers: base.headers,
    })
}

/// Perform a single fetch attempt without retry logic.
async fn fetch_single(
    request: &Request,
    signal: Option<web_sys::AbortSignal>,
    signal_check: &web_sys::AbortSignal,
) -> FetchAttemptResult {
    match fetch_jsvalue_with_signal(request.clone(), signal).await {
        Ok(response) => FetchAttemptResult::Success(response),
        Err(e) => {
            if is_cancelled(&e, signal_check) {
                FetchAttemptResult::Cancelled
            } else {
                FetchAttemptResult::NetworkError(string_from_fetch_error(e))
            }
        }
    }
}

/// Internal implementation of fetch with retry support and optional status callback.
async fn fetch_with_retry_internal(
    request: Request,
    signal: web_sys::AbortSignal,
    mut on_retry: Option<Box<dyn FnMut(RetryStatus) -> ControlFlow<()>>>,
) -> Result<Response, FetchAttemptResult> {
    let start_time = js_sys::Date::now();

    let retry_config = request.retry.as_ref();
    let max_retries = retry_config.map(|c| c.max_retries).unwrap_or(0);

    let mut attempt = 0u32;

    loop {
        if signal.aborted() {
            return Err(FetchAttemptResult::Cancelled);
        }

        // Determine if we should retry based on the result
        let (should_retry, error_msg, status_code, result_or_error) =
            match fetch_single(&request, Some(signal.clone()), &signal).await {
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
                FetchAttemptResult::Cancelled => {
                    return Err(FetchAttemptResult::Cancelled);
                }
            };

        if should_retry {
            // Re-check cancellation before calling callback to avoid race conditions
            if signal.aborted() {
                return Err(FetchAttemptResult::Cancelled);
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
                    elapsed_ms: (js_sys::Date::now() - start_time) as u64,
                })
                .is_break()
                {
                    return Err(FetchAttemptResult::Cancelled);
                }
            }

            if !interruptible_sleep_ms(delay_ms, &signal).await {
                return Err(FetchAttemptResult::Cancelled);
            }
            attempt += 1;
            continue;
        }

        return match result_or_error {
            Ok(response) => Ok(response),
            Err(err) => Err(FetchAttemptResult::NetworkError(err)),
        };
    }
}

/// Spawn an async task.
///
/// A wrapper around `wasm_bindgen_futures::spawn_local`.
/// Only available with the web backend.
pub fn spawn_future<F>(future: F)
where
    F: std::future::Future<Output = ()> + 'static,
{
    wasm_bindgen_futures::spawn_local(future);
}

// ----------------------------------------------------------------------------

pub(crate) fn fetch(
    request: Request,
    on_done: Box<dyn FnOnce(crate::Result<Response>) + Send>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();

    spawn_future(async move {
        match fetch_with_retry_internal(request, signal, None).await {
            Ok(response) => on_done(Ok(response)),
            Err(FetchAttemptResult::NetworkError(err)) => on_done(Err(err)),
            Err(FetchAttemptResult::Cancelled) => {
                // Don't call callback if cancelled
            }
            Err(FetchAttemptResult::Success(_)) => unreachable!(),
        }
    });

    handle
}

/// Performs an HTTP request with retry support and status callbacks.
///
/// This is similar to [`fetch`](crate::fetch) but allows you to receive status updates
/// during retry operations via the `on_retry` callback.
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
///     move |result| { /* Handle result */ },
///     move |status| {
///         println!("Retrying: {}", status.error);
///         ControlFlow::Continue(())
///     },
/// );
/// ```
pub fn fetch_with_status(
    request: Request,
    on_done: impl 'static + FnOnce(crate::Result<Response>),
    on_retry: impl 'static + FnMut(RetryStatus) -> ControlFlow<()>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();

    spawn_future(async move {
        match fetch_with_retry_internal(request, signal, Some(Box::new(on_retry))).await {
            Ok(response) => on_done(Ok(response)),
            Err(FetchAttemptResult::NetworkError(err)) => on_done(Err(err)),
            Err(FetchAttemptResult::Cancelled) => {
                // Don't call callback if cancelled
            }
            Err(FetchAttemptResult::Success(_)) => unreachable!(),
        }
    });

    handle
}

/// Performs an async HTTP request with retry support.
///
/// Returns a tuple of:
/// - A [`RequestHandle`] that can be used to cancel the request
/// - A future that resolves to the response
///
/// To receive retry status updates, use [`fetch_with_status`] instead.
///
/// # Example
/// ```ignore
/// use ehttp::{Request, RetryConfig};
///
/// let request = Request::get("https://example.com")
///     .with_retry(RetryConfig::default());
///
/// let (handle, future) = ehttp::fetch_async(request);
/// let response = future.await;
/// ```
pub fn fetch_async(
    request: &Request,
) -> (
    RequestHandle,
    impl std::future::Future<Output = crate::Result<Response>>,
) {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();
    let request = request.clone();

    let future = async move {
        match fetch_with_retry_internal(request, signal, None).await {
            Ok(response) => Ok(response),
            Err(FetchAttemptResult::NetworkError(err)) => Err(err),
            Err(FetchAttemptResult::Cancelled) => Err("Request cancelled".to_owned()),
            Err(FetchAttemptResult::Success(_)) => unreachable!(),
        }
    };

    (handle, future)
}
