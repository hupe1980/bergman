//! A running daemon reports itself on `/status`, and `bergman status` reads it.
//!
//! Driven end to end through the production constructors: `Bergman::builder`
//! connects to a catalog over REST, `Daemon` runs a real cycle, and the board
//! it hands out is served by the same router the binary serves. The catalog
//! holds no namespaces, which is enough to show the loop records into the board
//! — the board's clearing rules are unit-tested beside it.
#![cfg(feature = "metrics")]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use bergman::sched::{Daemon, DaemonConfig};
use bergman::{Bergman, Config};

/// A catalog that answers the handshake and holds nothing.
async fn empty_catalog() -> String {
    let app = Router::new()
        .route(
            "/v1/config",
            get(|| async { axum::Json(serde_json::json!({"defaults": {}, "overrides": {}})) }),
        )
        .route(
            "/v1/namespaces",
            get(|| async { axum::Json(serde_json::json!({"namespaces": []})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    uri
}

#[tokio::test]
async fn a_finished_cycle_is_on_the_status_endpoint() {
    let uri = empty_catalog().await;
    let config = Config::from_toml(&format!(
        r#"
        [[catalogs]]
        name = "prod"
        kind = "rest"
        uri = "{uri}"

        [[rules]]
        match = "prod.**"
        "#
    ))
    .unwrap();
    let bergman = Bergman::builder(config).build().await.unwrap();

    // The interval is short so the one cycle starts at once.
    let daemon = Daemon::new(
        Arc::new(bergman),
        DaemonConfig {
            interval: Duration::from_millis(10),
            max_cycles: Some(1),
        },
    )
    .unwrap();
    let board = daemon.status();
    assert_eq!(board.snapshot().cycles, 0);

    let mut cycles = Vec::new();
    daemon
        .run(
            |c| cycles.push(c.report.needs_attention()),
            std::future::pending(),
        )
        .await
        .unwrap();
    assert_eq!(cycles, vec![false]);

    // Served the way the binary serves it.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = bergman::obs::router(Arc::new(bergman::obs::Metrics::new()), board);
    tokio::spawn(async move { axum::serve(listener, app).await });

    let status: bergman::sched::DaemonStatus = reqwest::get(format!("http://{addr}/status"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(status.cycles, 1);
    assert!(status.running.is_none());
    assert!(!status.needs_attention());
    let last = status.last_cycle.expect("the cycle is recorded");
    assert_eq!(last.number, 1);
    assert_eq!(last.trigger, "interval");
    assert!(!last.summary.is_empty());
}

/// A catalog of two namespaces: `open`, whose one table answers every load with
/// `table`, and `locked`, whose tables may not be listed. Counts listings.
async fn partly_readable_catalog(
    table: axum::http::StatusCode,
) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    use axum::extract::{Path, RawQuery};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let refused = |status: StatusCode| {
        let body = serde_json::json!({"error": {
            "message": "no", "type": "Refused", "code": status.as_u16(),
        }});
        (status, axum::Json(body)).into_response()
    };
    let listings = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&listings);
    let app = Router::new()
        .route(
            "/v1/config",
            get(|| async { axum::Json(serde_json::json!({"defaults": {}, "overrides": {}})) }),
        )
        .route(
            "/v1/namespaces",
            get(move |RawQuery(query): RawQuery| async move {
                counted.fetch_add(1, Ordering::SeqCst);
                let roots = query.is_none_or(|q| !q.contains("parent"));
                let found = if roots {
                    vec![["open"], ["locked"]]
                } else {
                    vec![]
                };
                axum::Json(serde_json::json!({ "namespaces": found }))
            }),
        )
        .route(
            "/v1/namespaces/{namespace}/tables",
            get(move |Path(namespace): Path<String>| async move {
                if namespace == "locked" {
                    return refused(StatusCode::FORBIDDEN);
                }
                axum::Json(serde_json::json!({
                    "identifiers": [{"namespace": ["open"], "name": "t"}]
                }))
                .into_response()
            }),
        )
        .route(
            "/v1/namespaces/{namespace}/tables/{table}",
            get(move || async move { refused(table) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    (uri, listings)
}

async fn connect(uri: &str) -> Bergman {
    let config = Config::from_toml(&format!(
        "[[catalogs]]\nname = \"prod\"\nkind = \"rest\"\nuri = \"{uri}\"\n\n\
         [[rules]]\nmatch = \"prod.**\"\n"
    ))
    .unwrap();
    Bergman::builder(config).build().await.unwrap()
}

#[tokio::test]
async fn what_cannot_be_examined_reaches_the_report() {
    use axum::http::StatusCode;

    let (uri, _) = partly_readable_catalog(StatusCode::INTERNAL_SERVER_ERROR).await;
    let bergman = connect(&uri).await;
    let report = bergman.run(&bergman.plan().await).await;
    let names: Vec<String> = report.unexamined.iter().map(ToString::to_string).collect();
    assert!(names.contains(&"prod.locked".to_string()), "{names:?}");
    assert!(names.contains(&"prod.open.t".to_string()), "{names:?}");
    assert!(report.needs_attention(), "a cron job reads only this");

    // Explained from the rules alone, and saying so.
    let table = bergman::policy::TableRef::new("prod", ["open"], "t");
    assert!(bergman.explain(&table).await.unwrap().unread.is_some());
}

#[tokio::test]
async fn an_event_for_a_dropped_table_costs_no_listing_and_no_alarm() {
    use axum::http::StatusCode;
    use std::sync::atomic::Ordering;

    let (uri, listings) = partly_readable_catalog(StatusCode::NOT_FOUND).await;
    let bergman = connect(&uri).await;
    let table = bergman::policy::TableRef::new("prod", ["open"], "t");
    let before = listings.load(Ordering::SeqCst);
    let plan = bergman.plan_tables(&[table]).await;
    assert!(plan.unexamined.is_empty(), "{:?}", plan.unexamined);
    assert_eq!(listings.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn an_event_outside_the_window_waits_for_it_to_open() {
    // A batch handed to a cycle that may not work is spent: the table would
    // wait for the next commit, or the next timer, to be looked at again.
    let hour = |ahead: i64| (chrono::Utc::now() + chrono::Duration::hours(ahead)).format("%H:%M");
    let shut = format!("maintenance_window = \"{}-{} UTC\"", hour(2), hour(3));
    for (limits, cycles) in [("", 1), (shut.as_str(), 0)] {
        let uri = empty_catalog().await;
        // A schedule nothing reaches, so that only the event can start a cycle.
        let config = Config::from_toml(&format!(
            "[[catalogs]]\nname = \"prod\"\nuri = \"{uri}\"\n\n[limits]\n{limits}\n\n\
             [[rules]]\nmatch = \"prod.**\"\nschedule = \"0 0 {} 1 *\"\n",
            if chrono::Utc::now().format("%m-%d").to_string() == "01-15" {
                20
            } else {
                15
            }
        ))
        .unwrap();
        let bergman = Bergman::builder(config).build().await.unwrap();
        let daemon = Daemon::new(
            Arc::new(bergman),
            DaemonConfig {
                max_cycles: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let (events, stream) = bergman::sched::channel(Duration::ZERO);
        let table = bergman::policy::TableRef::new("prod", ["open"], "t");
        assert!(events.notify(table));

        let patience = tokio::time::sleep(Duration::from_millis(500));
        let ran = daemon
            .run_with_events(|_| (), Some(stream), patience)
            .await
            .unwrap();
        assert_eq!(ran, cycles, "{limits:?}");
    }
}
