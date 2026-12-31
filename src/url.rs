use crate::error::Error;
use ::url::{Position, Url};

/// Longest URL that a crawl keeps; the coordinator rejects longer ones.
pub(crate) const MAX_URL_BYTES: usize = 8192;

pub(crate) fn normalize_url(mut url: Url) -> Result<String, String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("non_http_url".into());
    }
    if url.host_str().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err("url_missing_host_or_credentials".into());
    }
    if matches!(
        (url.scheme(), url.port()),
        ("http", Some(80)) | ("https", Some(443))
    ) {
        let _ = url.set_port(None);
    }
    url.set_fragment(None);
    Ok(url.to_string())
}

pub(crate) fn normalize_origin(value: &str) -> Result<String, Error> {
    let url = Url::parse(value)
        .map_err(|e| Error::invalid(format!("invalid allowed origin {value:?}: {e}")))?;
    if !url.path().is_empty() && url.path() != "/" {
        return Err(Error::invalid("allowed origin must not contain a path"));
    }
    let normalized = normalize_url(url).map_err(Error::invalid)?;
    Ok(origin_key(
        &Url::parse(&normalized).expect("normalized origin"),
    ))
}

/// The path and query of an HTTP URL: what a robots rule is matched against.
pub(crate) fn path_and_query(url: &Url) -> &str {
    &url[Position::BeforePath..Position::AfterQuery]
}

/// Spell equivalent paths the same way: escapes of unreserved characters are decoded, characters
/// that a URL cannot hold are escaped, and hex digits are upper case. Escaped reserved characters
/// stay escaped, because `%2F` is not a path separator.
pub(crate) fn normalize_escapes(value: &str) -> String {
    let bytes = value.as_bytes();
    let hex = |index: usize| (*bytes.get(index)? as char).to_digit(16);
    let mut normalized = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = if bytes[index] == b'%' {
            hex(index + 1).zip(hex(index + 2))
        } else {
            None
        };
        let byte = escaped.map_or(bytes[index], |(high, low)| (high * 16 + low) as u8);
        // `'` is missing here because the URL parser escapes it in a query but not in a path.
        let reserved = b":/?#[]@!$&()*+,;=".contains(&byte);
        if byte.is_ascii_alphanumeric()
            || b"-._~".contains(&byte)
            || (reserved && escaped.is_none())
        {
            normalized.push(byte as char);
        } else {
            normalized.push_str(&format!("%{byte:02X}"));
        }
        index += if escaped.is_some() { 3 } else { 1 };
    }
    normalized
}

/// Whether the URL's path, however it is spelled, starts with one of the denied prefixes.
pub(crate) fn path_is_denied(url: &Url, deny_prefixes: &[String]) -> bool {
    let path = normalize_escapes(url.path());
    deny_prefixes
        .iter()
        .any(|prefix| path.starts_with(&normalize_escapes(prefix)))
}

pub(crate) fn origin_key(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.into()
    };
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}
