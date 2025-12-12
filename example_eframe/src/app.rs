use std::{
    ops::ControlFlow,
    sync::{Arc, Mutex},
};

use eframe::egui;

#[derive(Debug, PartialEq, Copy, Clone)]
enum Method {
    Get,
    Head,
    Post,
}

enum Download {
    None,
    InProgress,
    Retrying(ehttp::RetryStatus),
    StreamingInProgress {
        response: ehttp::PartialResponse,
        body: Vec<u8>,
    },
    Done(ehttp::Result<ehttp::Response>),
    Cancelled,
}

pub struct DemoApp {
    url: String,
    method: Method,
    request_body: String,
    streaming: bool,
    /// Enable retry functionality
    retry_enabled: bool,
    /// Maximum number of retries
    max_retries: u32,
    download: Arc<Mutex<Download>>,
    /// Handle to the current in-flight request, if any.
    request_handle: Option<ehttp::RequestHandle>,
}

impl Default for DemoApp {
    fn default() -> Self {
        Self {
            url: "https://raw.githubusercontent.com/emilk/ehttp/master/README.md".to_owned(),
            method: Method::Get,
            request_body: r#"["posting some json"]"#.to_owned(),
            streaming: true,
            retry_enabled: false,
            max_retries: 3,
            download: Arc::new(Mutex::new(Download::None)),
            request_handle: None,
        }
    }
}

impl eframe::App for DemoApp {
    fn update(&mut self, egui_ctx: &egui::Context, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show(egui_ctx, |ui| {
            let trigger_fetch = self.ui_url(ui);

            if trigger_fetch {
                let mut request = match self.method {
                    Method::Get => ehttp::Request::get(&self.url),
                    Method::Head => ehttp::Request::head(&self.url),
                    Method::Post => {
                        ehttp::Request::post(&self.url, self.request_body.as_bytes().to_vec())
                    }
                };

                // Apply retry configuration if enabled
                if self.retry_enabled {
                    request = request.with_retry(
                        ehttp::RetryConfig::new(self.max_retries)
                            .with_initial_delay_ms(1000)
                            .with_max_delay_ms(10_000),
                    );
                }

                let download_store = self.download.clone();
                *download_store.lock().unwrap() = Download::InProgress;
                let egui_ctx = egui_ctx.clone();

                let handle = if self.streaming {
                    if self.retry_enabled {
                        // Streaming with retry status
                        let download_store_retry = download_store.clone();
                        let egui_ctx_retry = egui_ctx.clone();
                        ehttp::streaming::fetch_with_status(
                            request,
                            move |part| {
                                egui_ctx.request_repaint();
                                on_fetch_part(part, &mut download_store.lock().unwrap())
                            },
                            move |status| {
                                let mut download = download_store_retry.lock().unwrap();
                                // Don't overwrite Cancelled state (race condition protection)
                                if !matches!(*download, Download::Cancelled) {
                                    *download = Download::Retrying(status);
                                }
                                egui_ctx_retry.request_repaint();
                                std::ops::ControlFlow::Continue(())
                            },
                        )
                    } else {
                        // Streaming without retry status
                        ehttp::streaming::fetch(request, move |part| {
                            egui_ctx.request_repaint();
                            on_fetch_part(part, &mut download_store.lock().unwrap())
                        })
                    }
                } else if self.retry_enabled {
                    // Non-streaming with retry status
                    let download_store_retry = download_store.clone();
                    let egui_ctx_retry = egui_ctx.clone();
                    ehttp::fetch_with_status(
                        request,
                        move |response| {
                            *download_store.lock().unwrap() = Download::Done(response);
                            egui_ctx.request_repaint();
                        },
                        move |status| {
                            let mut download = download_store_retry.lock().unwrap();
                            // Don't overwrite Cancelled state (race condition protection)
                            if !matches!(*download, Download::Cancelled) {
                                *download = Download::Retrying(status);
                            }
                            egui_ctx_retry.request_repaint();
                            std::ops::ControlFlow::Continue(())
                        },
                    )
                } else {
                    // Simple non-streaming API without retry status
                    ehttp::fetch(request, move |response| {
                        *download_store.lock().unwrap() = Download::Done(response);
                        egui_ctx.request_repaint();
                    })
                };
                self.request_handle = Some(handle);
            }

            ui.separator();

            // Show cancel button when request is in progress
            let is_in_progress = matches!(
                *self.download.lock().unwrap(),
                Download::InProgress | Download::Retrying(_) | Download::StreamingInProgress { .. }
            );
            if is_in_progress {
                if ui.button("⏹ Cancel").clicked() {
                    if let Some(handle) = self.request_handle.take() {
                        handle.cancel();
                        *self.download.lock().unwrap() = Download::Cancelled;
                    }
                }
            }

            let download: &Download = &self.download.lock().unwrap();
            match download {
                Download::None => {}
                Download::InProgress => {
                    ui.label("Wait for it…");
                }
                Download::Retrying(status) => {
                    retry_status_ui(ui, status);
                }
                Download::StreamingInProgress { body, .. } => {
                    let num_bytes = body.len();
                    if num_bytes < 1_000_000 {
                        ui.label(format!("{:.1} kB", num_bytes as f32 / 1e3));
                    } else {
                        ui.label(format!("{:.1} MB", num_bytes as f32 / 1e6));
                    }
                }
                Download::Done(response) => match response {
                    Err(err) => {
                        ui.label(err);
                    }
                    Ok(response) => {
                        response_ui(ui, response);
                    }
                },
                Download::Cancelled => {
                    ui.label("🚫 Request cancelled");
                }
            }
        });
    }
}

fn on_fetch_part(
    part: Result<ehttp::streaming::Part, String>,
    download_store: &mut Download,
) -> ControlFlow<()> {
    let part = match part {
        Err(err) => {
            *download_store = Download::Done(Result::Err(err));
            return ControlFlow::Break(());
        }
        Ok(part) => part,
    };

    match part {
        ehttp::streaming::Part::Response(response) => {
            *download_store = Download::StreamingInProgress {
                response,
                body: Vec::new(),
            };
            ControlFlow::Continue(())
        }
        ehttp::streaming::Part::Chunk(chunk) => {
            if let Download::StreamingInProgress { response, mut body } =
                std::mem::replace(download_store, Download::None)
            {
                body.extend_from_slice(&chunk);

                if chunk.is_empty() {
                    // This was the last chunk.
                    *download_store = Download::Done(Ok(response.complete(body)));
                    ControlFlow::Break(())
                } else {
                    // More to come.
                    *download_store = Download::StreamingInProgress { response, body };
                    ControlFlow::Continue(())
                }
            } else {
                ControlFlow::Break(()) // some data race - abort download.
            }
        }
    }
}

impl DemoApp {
    fn ui_url(&mut self, ui: &mut egui::Ui) -> bool {
        let mut trigger_fetch = self.ui_examples(ui);

        egui::Grid::new("request_parameters")
            .spacing(egui::Vec2::splat(4.0))
            .min_col_width(70.0)
            .num_columns(2)
            .show(ui, |ui| {
                ui.label("URL:");
                trigger_fetch |= ui.text_edit_singleline(&mut self.url).lost_focus();
                ui.end_row();

                ui.label("Method:");
                ui.horizontal(|ui| {
                    ui.radio_value(&mut self.method, Method::Get, "GET")
                        .clicked();
                    ui.radio_value(&mut self.method, Method::Head, "HEAD")
                        .clicked();
                    ui.radio_value(&mut self.method, Method::Post, "POST")
                        .clicked();
                });
                ui.end_row();

                if self.method == Method::Post {
                    ui.label("POST Body:");
                    ui.add(
                        egui::TextEdit::multiline(&mut self.request_body)
                            .code_editor()
                            .desired_rows(1),
                    );
                    ui.end_row();
                }

                ui.checkbox(&mut self.streaming, "Use streaming fetch").on_hover_text(
                    "The ehttp::streaming API allows you to process the data piece by piece as it is received.\n\
                    You might need to disable caching, throttle your download speed, and/or download a large file to see the data being streamed in.");
                ui.end_row();

                // Retry settings
                ui.checkbox(&mut self.retry_enabled, "Enable retries").on_hover_text(
                    "Automatically retry failed requests with exponential backoff.\n\
                    Retries on network errors and server errors (429, 500, 502, 503, 504).");
                ui.end_row();

                if self.retry_enabled {
                    ui.label("Max retries:");
                    ui.add(egui::Slider::new(&mut self.max_retries, 0..=5));
                    ui.end_row();
                }
            });

        trigger_fetch |= ui.button("fetch ▶").clicked();

        trigger_fetch
    }

    fn ui_examples(&mut self, ui: &mut egui::Ui) -> bool {
        let mut trigger_fetch = false;

        ui.horizontal_wrapped(|ui| {
            ui.label("Examples:");

            let self_url = format!(
                "https://raw.githubusercontent.com/emilk/ehttp/master/{}",
                file!()
            );
            if ui
                .selectable_label(
                    (&self.url, self.method) == (&self_url, Method::Get),
                    "GET source code",
                )
                .clicked()
            {
                self.url = self_url;
                self.method = Method::Get;
                trigger_fetch = true;
            }

            let wasm_file = "https://emilk.github.io/ehttp/example_eframe_bg.wasm".to_owned();
            if ui
                .selectable_label(
                    (&self.url, self.method) == (&wasm_file, Method::Get),
                    "GET .wasm",
                )
                .clicked()
            {
                self.url = wasm_file;
                self.method = Method::Get;
                trigger_fetch = true;
            }

            let large_file = "https://speed.cloudflare.com/__down?bytes=100000000".to_owned();
            if ui
                .selectable_label(
                    (&self.url, self.method) == (&large_file, Method::Get),
                    "GET 100MB (test cancel)",
                )
                .on_hover_text("Large file from Cloudflare to test cancellation (CORS-enabled)")
                .clicked()
            {
                self.url = large_file;
                self.method = Method::Get;
                trigger_fetch = true;
            }

            let pastebin_url = "https://httpbin.org/post".to_owned();
            if ui
                .selectable_label(
                    (&self.url, self.method) == (&pastebin_url, Method::Post),
                    "POST to httpbin.org",
                )
                .clicked()
            {
                self.url = pastebin_url;
                self.method = Method::Post;
                trigger_fetch = true;
            }

            // Test retry with 503 Service Unavailable
            let retry_test_url = "https://httpbin.org/status/503".to_owned();
            if ui
                .selectable_label(
                    (&self.url, self.method) == (&retry_test_url, Method::Get),
                    "GET 503 (test retry)",
                )
                .on_hover_text(
                    "Returns 503 Service Unavailable - enable retries to see retry behavior.\n\
                    Click Cancel during the retry wait to test cancellation.",
                )
                .clicked()
            {
                self.url = retry_test_url;
                self.method = Method::Get;
                self.retry_enabled = true;
                trigger_fetch = true;
            }
        });

        trigger_fetch
    }
}

/// Maximum response size to display as text (1 MB)
const MAX_DISPLAY_SIZE: usize = 1_000_000;

fn retry_status_ui(ui: &mut egui::Ui, status: &ehttp::RetryStatus) {
    ui.vertical(|ui| {
        ui.horizontal(|ui| {
            ui.spinner();
            ui.label(format!(
                "Retrying ({} of {}) in {:.1}s...",
                status.attempt + 1,
                status.max_retries,
                status.delay_ms as f32 / 1000.0
            ));
        });
        ui.small("Press Cancel to abort the retry");

        if !status.error.is_empty() {
            ui.colored_label(egui::Color32::from_rgb(255, 150, 100), &status.error);
        }

        if let Some(code) = status.status_code {
            ui.small(format!("Status code: {}", code));
        }
    });
}

fn response_ui(ui: &mut egui::Ui, response: &ehttp::Response) {
    ui.monospace(format!("url:          {}", response.url));
    ui.monospace(format!(
        "status:       {} ({})",
        response.status, response.status_text
    ));
    ui.monospace(format!(
        "content-type: {}",
        response.content_type().unwrap_or_default()
    ));

    let size_bytes = response.bytes.len();
    if size_bytes < 1_000_000 {
        ui.monospace(format!("size:         {:.1} kB", size_bytes as f32 / 1e3));
    } else {
        ui.monospace(format!("size:         {:.1} MB", size_bytes as f32 / 1e6));
    }

    ui.separator();

    egui::ScrollArea::vertical().show(ui, |ui| {
        egui::CollapsingHeader::new("Response headers")
            .default_open(false)
            .show(ui, |ui| {
                egui::Grid::new("response_headers")
                    .spacing(egui::vec2(ui.spacing().item_spacing.x * 2.0, 0.0))
                    .show(ui, |ui| {
                        for (k, v) in &response.headers {
                            ui.label(k);
                            ui.label(v);
                            ui.end_row();
                        }
                    })
            });

        ui.separator();

        // Don't try to display very large responses as text
        if size_bytes > MAX_DISPLAY_SIZE {
            ui.monospace(format!(
                "[Response too large to display ({:.1} MB)]",
                size_bytes as f32 / 1e6
            ));
            return;
        }

        if let Some(text) = response.text() {
            let tooltip = "Click to copy the response body";
            if ui.button("📋").on_hover_text(tooltip).clicked() {
                ui.output_mut(|o| o.copied_text = text.to_owned());
            }
            ui.separator();
        }

        if let Some(text) = response.text() {
            selectable_text(ui, text);
        } else {
            ui.monospace("[binary]");
        }
    });
}

fn selectable_text(ui: &mut egui::Ui, mut text: &str) {
    ui.add(
        egui::TextEdit::multiline(&mut text)
            .desired_width(f32::INFINITY)
            .font(egui::TextStyle::Monospace.resolve(ui.style())),
    );
}
