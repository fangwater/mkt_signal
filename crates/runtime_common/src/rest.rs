//! REST calls that keep TLS and body handling off the hot thread.
use crate::hot_core::offload;

/// A client builder with the process-wide TLS configuration. A plain
/// `Client::builder()` parses the system CA bundle again for every client.
pub fn client_builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    match crate::tls::shared_native_connector() {
        Ok(tls) => builder.use_preconfigured_tls(tls),
        // Let `build` report the same problem.
        Err(_) => builder,
    }
}

/// Like `reqwest::Client::new()`, sharing the TLS configuration.
pub fn client() -> reqwest::Client {
    client_builder().build().expect("default HTTP client")
}

/// Signatures are query parameters, and errors end up in logs.
fn hide_query(mut error: reqwest::Error) -> reqwest::Error {
    if let Some(url) = error.url_mut() {
        url.set_query(None);
    }
    error
}

/// Status and body. An unreadable body counts as empty, as callers judge by status.
pub async fn fetch_text(request: reqwest::RequestBuilder) -> anyhow::Result<(u16, String)> {
    offload(async move {
        let response = request.send().await.map_err(hide_query)?;
        let status = response.status().as_u16();
        Ok((status, response.text().await.unwrap_or_default()))
    })
    .await
}

/// Like [`fetch_text`], but a body that cannot be read is an error.
pub async fn fetch_complete(request: reqwest::RequestBuilder) -> reqwest::Result<(u16, String)> {
    offload(async move {
        let response = request.send().await.map_err(hide_query)?;
        let status = response.status().as_u16();
        Ok((status, response.text().await.map_err(hide_query)?))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn errors_do_not_show_the_signature() {
        let url = "http://127.0.0.1:1/account?timestamp=1&signature=secret";
        let error = fetch_text(client().get(url)).await.unwrap_err();
        assert!(!format!("{error:?} {error:#}").contains("secret"));
        assert!(error.to_string().contains("/account"));
    }
}
