use std::ops::ControlFlow;

use futures_util::Stream;
use futures_util::StreamExt;
use wasm_bindgen::prelude::*;

use crate::web::{
    fetch_base_with_signal, get_response_base, is_cancelled, spawn_future, string_from_fetch_error,
};
use crate::{Request, RequestHandle};

use super::types::Part;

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

pub(crate) fn fetch_streaming(
    request: Request,
    on_data: Box<dyn Fn(crate::Result<Part>) -> ControlFlow<()> + Send>,
) -> RequestHandle {
    let handle = RequestHandle::default();
    let signal = handle.controller.signal();
    let signal_check = signal.clone();

    spawn_future(async move {
        let mut stream = match fetch_jsvalue_stream_with_signal(request, Some(signal)).await {
            Ok(stream) => stream,
            Err(e) => {
                // Don't call callback if the request was cancelled by us
                if !is_cancelled(&e, &signal_check) {
                    let _ = on_data(Err(string_from_fetch_error(e)));
                }
                return;
            }
        };

        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(chunk) => {
                    if on_data(Ok(chunk)).is_break() {
                        return;
                    }
                }
                Err(e) => {
                    // Don't call callback if the request was cancelled by us
                    if !is_cancelled(&e, &signal_check) {
                        let _ = on_data(Err(string_from_fetch_error(e)));
                    }
                    return;
                }
            }
        }

        let _ = on_data(Ok(Part::Chunk(vec![])));
    });

    handle
}
