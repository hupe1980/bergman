//! An embedder asks why nothing happened to a table, over REST, and the catalog
//! sees nothing but reads.
#![cfg(feature = "metrics")]

mod common;

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::Request;
use axum::http::Method;
use axum::response::{IntoResponse, Response};
use bergman::plan::{OperationKind, Verdict};
use bergman::policy::TableRef;
use bergman::{Bergman, Config};
use common::TestTable;

#[tokio::test]
async fn why_answers_from_a_catalog_and_only_reads() {
    let fixture = TestTable::new().unwrap();
    let file = fixture.write_data_file(&[(1, "a")]).await.unwrap();
    fixture.append(vec![file]).await.unwrap();
    let table = fixture.table();
    let answer = serde_json::json!({
        "metadata-location": table.metadata_location(),
        "metadata": table.metadata(),
        "config": {},
    });

    let methods = Arc::new(Mutex::new(Vec::new()));
    let seen = methods.clone();
    let app = Router::new().fallback(move |request: Request| {
        seen.lock().unwrap().push(request.method().clone());
        let body = if request.uri().path().ends_with("/v1/config") {
            serde_json::json!({"defaults": {}, "overrides": {}})
        } else {
            answer.clone()
        };
        async move { axum::Json(body).into_response() as Response }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });

    let config = Config::from_toml(&format!(
        r#"
        [[catalogs]]
        name = "prod"
        kind = "rest"
        uri = "{uri}"

        [[rules]]
        match = "prod.**"

        [rules.compaction]
        enabled = true

        [rules.compaction.trigger]
        min_file_age = "0s"
        "#
    ))
    .unwrap();
    let bergman = Bergman::builder(config).build().await.unwrap();
    let why = bergman
        .why(&TableRef::new("prod", ["db"], "events"))
        .await
        .unwrap();

    assert_eq!(why.matched_rule.as_deref(), Some("prod.**"));
    let compact = why
        .operations
        .iter()
        .find(|o| o.kind == OperationKind::Compact)
        .unwrap();
    // One file is nothing to compact, and the answer says what it measured.
    assert!(
        matches!(compact.verdict, Verdict::NotTriggered { .. }),
        "{compact:?}"
    );
    let methods = methods.lock().unwrap();
    assert!(
        methods.len() > 1 && methods.iter().all(|m| m == Method::GET),
        "{methods:?}"
    );
}
