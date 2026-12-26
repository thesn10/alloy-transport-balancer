use crate::alloy_transport::{RpcError, TransportError, TransportErrorKind};
#[cfg(feature = "alloy1")]
use ::reqwest::Error as HttpClientError;
#[cfg(feature = "alloy2")]
use ::reqwest2::Error as HttpClientError;

/// Drops the endpoint URL, which may hold an API key, from a `reqwest` error.
pub(crate) fn without_url(err: TransportError) -> TransportError {
    match err {
        RpcError::Transport(TransportErrorKind::Custom(err)) => {
            match err.downcast::<HttpClientError>() {
                Ok(err) => TransportErrorKind::custom(err.without_url()),
                Err(err) => RpcError::Transport(TransportErrorKind::Custom(err)),
            }
        }
        err => err,
    }
}
