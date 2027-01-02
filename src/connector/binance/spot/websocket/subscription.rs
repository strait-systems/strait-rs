//! One fixed-origin Spot SBE Diff Depth subscription.
use super::DEPTH_STREAM_BASE;
use crate::connector::{
    pipeline::queue::Source,
    websocket::{Limits, TransportError, WebSocketReader},
};
use std::time::Duration;
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest, handshake::client::Request, http::HeaderValue,
};

// tungstenite logs the serialized request at TRACE, bypassing header redaction.
// Reject builds where a release-only log feature overrides the shared ceiling.
const _: () = assert!(!matches!(log::STATIC_MAX_LEVEL, log::LevelFilter::Trace));

/// Only automatic Pongs count toward the five client messages per second
/// on this direct subscription. Leave a small margin at the window boundary.
const PONG_SPACING: Duration = Duration::from_millis(201);

/// Open one direct BTCUSDT Diff Depth stream on a running Tokio runtime.
/// Supply the API key identifier for an Ed25519 key with no trading permissions.
/// Never supply signing material. The caller owns dial admission and retries.
///
/// Move the returned reader into its pipeline slot before polling. There is no
/// JSON acknowledgement. The writer must still validate each binary payload
/// against `BTCUSDT` and synchronize the book before publishing a live view.
pub async fn connect_btcusdt_depth(
    source: Source,
    api_key: &str,
    limits: Limits,
) -> Result<WebSocketReader, TransportError> {
    let request = depth_request(api_key, limits.pong_flush_timeout)?;
    WebSocketReader::connect_request(source, request, limits, PONG_SPACING).await
}

/// Keep the API key out of the URI, logs and all caller-selected destinations.
/// The length and visible ASCII restrictions are local input limits.
fn depth_request(api_key: &str, pong_flush_timeout: Duration) -> Result<Request, TransportError> {
    if pong_flush_timeout >= Duration::from_secs(60)
        || api_key.is_empty()
        || api_key.len() > 256
        || !api_key.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(TransportError::Configuration);
    }
    let mut request = format!("{DEPTH_STREAM_BASE}/ws/btcusdt@depth")
        .into_client_request()
        .map_err(|_| TransportError::Configuration)?;
    let mut header = HeaderValue::from_str(api_key).map_err(|_| TransportError::Configuration)?;
    header.set_sensitive(true);
    request.headers_mut().insert("x-mbx-apikey", header);
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::{
        pipeline::{Control, Reader, ReaderEvent},
        websocket::Disconnect,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    const SOURCE: Source = Source {
        slot_index: 0,
        generation: 3,
    };
    const LIMITS: Limits = Limits {
        frame_bytes: 4096,
        message_bytes: 4096,
        dial_timeout: Duration::from_secs(5),
        idle_timeout: Duration::from_secs(30),
        pong_flush_timeout: Duration::from_secs(5),
    };

    #[test]
    fn direct_subscription_pins_origin_stream_and_sensitive_header() {
        let request = depth_request("test-only-key", LIMITS.pong_flush_timeout).unwrap();
        assert_eq!(
            request.uri(),
            "wss://stream-sbe.binance.com:9443/ws/btcusdt@depth"
        );
        assert_eq!(request.headers()["host"], "stream-sbe.binance.com:9443");
        let key = &request.headers()["x-mbx-apikey"];
        assert_eq!(key, "test-only-key");
        assert!(key.is_sensitive());
        assert!(!format!("{request:?}").contains("test-only-key"));
        let (wire, _) =
            tokio_tungstenite::tungstenite::handshake::client::generate_request(request).unwrap();
        let serialized = std::str::from_utf8(&wire).unwrap();
        assert!(serialized.starts_with("GET /ws/btcusdt@depth HTTP/1.1\r\n"));
        assert!(
            serialized
                .lines()
                .any(|line| line.eq_ignore_ascii_case("x-mbx-apikey: test-only-key"))
        );
    }

    #[test]
    fn rejects_invalid_credentials_and_late_pong_policy_before_dialing() {
        for invalid in ["", "a b", "a\r\nx: b", "密钥", &"x".repeat(257)] {
            assert_eq!(
                depth_request(invalid, LIMITS.pong_flush_timeout).unwrap_err(),
                TransportError::Configuration
            );
        }
        assert_eq!(
            depth_request("test-only-key", Duration::from_secs(60)).unwrap_err(),
            TransportError::Configuration
        );
    }

    #[tokio::test]
    async fn ping_burst_retires_source_without_flushing_second_reply() {
        tokio::time::timeout(LIMITS.dial_timeout, async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let request = format!("ws://{}/", listener.local_addr().unwrap())
                .into_client_request()
                .unwrap();
            // Use a spacing longer than the test timeout to avoid scheduler-dependent assertions.
            let (mut server, client) = tokio::join!(
                async {
                    accept_async(listener.accept().await.unwrap().0)
                        .await
                        .unwrap()
                },
                WebSocketReader::connect_request(SOURCE, request, LIMITS, LIMITS.idle_timeout)
            );
            let mut reader = client.unwrap();
            for marker in [1, 2] {
                server
                    .send(Message::Ping(vec![marker].into()))
                    .await
                    .unwrap();
            }
            loop {
                match reader.poll_control(SOURCE).unwrap() {
                    Control::Ready(ReaderEvent::Disconnected(source)) => {
                        assert_eq!(source, SOURCE);
                        assert_eq!(reader.disconnect_reason(), Some(Disconnect::PongRateLimit));
                        reader.stop_generation(source);
                        break;
                    }
                    _ => assert!(reader.poll_depth(SOURCE).unwrap().is_none()),
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(
                server.next().await.unwrap().unwrap(),
                Message::Pong(vec![1].into())
            );
            assert!(!matches!(server.next().await, Some(Ok(_))));
        })
        .await
        .unwrap();
    }
}
