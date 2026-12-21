#[path = "../examples/support/spot_bootstrap_fixture.rs"]
mod bootstrap_fixture;
#[path = "../examples/support/spot_writer_fixture.rs"]
mod fixture;
use bootstrap_fixture::{Fault, run};
use std::time::Duration;
use strait::connector::{
    binance::spot::{
        bootstrap::{Admission, Bootstrap, Requests},
        snapshot_session::Budget,
    },
    session::Failure,
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
#[tokio::test]
async fn real_depth_and_snapshot_tasks_reach_following_and_join() {
    for large in [false, true] {
        let stats = run(large, Fault::None).await;
        assert_eq!(
            (stats.depth, stats.inputs, stats.requests, stats.responses),
            (32, 32, 2, 2)
        );
        assert_eq!(stats.best_bid, if large { 1000 } else { 1250 });
        assert_eq!(stats.failure, Failure::Cancelled);
        assert_eq!(stats.child_exits, 0);
        assert!(!stats.startup.is_zero());
    }
}
#[tokio::test]
async fn handshake_malformed_depth_blackhole_and_no_depth_stop_all_owners() {
    for fault in [
        Fault::DepthHandshake,
        Fault::MalformedDepth,
        Fault::UpdateOrder,
        Fault::SnapshotBlackhole,
        Fault::NoDepth,
        Fault::PingFlood,
        Fault::ServerShutdown,
    ] {
        let stats = run(false, fault).await;
        assert_ne!(stats.failure, Failure::Cancelled);
        assert_eq!(stats.child_exits, 0);
        if fault == Fault::ServerShutdown {
            assert_eq!(stats.failure, Failure::PeerClosed);
        }
        if fault == Fault::MalformedDepth {
            assert_eq!(stats.inputs, 1);
        }
        if fault == Fault::PingFlood {
            assert_eq!(stats.failure, Failure::Protocol);
        }
        if fault == Fault::DepthHandshake {
            assert_eq!(stats.requests, 0);
        }
        if fault == Fault::NoDepth || fault == Fault::SnapshotBlackhole {
            assert_eq!(stats.failure, Failure::Deadline);
        }
    }
}
#[test]
fn rejects_wrong_stream_and_returns_partial_start_owner() {
    for bad_snapshot in [false, true] {
        let requests = Requests {
            depth: if bad_snapshot {
                "ws://127.0.0.1:1/ws/btcusdt@depth"
            } else {
                "ws://127.0.0.1:1/ws/ethusdt@depth"
            }
            .into_client_request()
            .unwrap(),
            snapshot: "ws://example.com/".into_client_request().unwrap(),
        };
        let mut error = Bootstrap::start(
            bootstrap_fixture::config(false),
            requests,
            Budget::new(1, 1, 1000, Duration::from_secs(60)).unwrap(),
            Admission::new(1, 1, Duration::from_secs(60)).unwrap(),
        )
        .err()
        .unwrap();
        assert_eq!(error.writer.is_some(), bad_snapshot);
        if let Some(writer) = &mut error.writer {
            writer.request_stop();
            writer.join(Duration::from_secs(2)).unwrap();
        }
    }
}
