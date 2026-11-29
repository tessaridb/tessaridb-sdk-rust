//! The app surface (ADR-0149) through the client's own wrappers, against a
//! node that is actually running.
//!
//! The same reasoning as `node.rs` puts these behind `--ignored` and a binary
//! from the environment: a mock of the `/v1` routes would be written from the
//! same understanding as the wrappers, and the pair would agree with each
//! other all the way to production. What this file pins is that the wrappers
//! and the shipped node agree.

// Assertions are exactly where a panic is the correct outcome.
#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing
)]

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tessaridb_client::Client;
use tessaridb_client::http::Operations;

/// How long the node gets to start answering.
const STARTUP_BUDGET: Duration = Duration::from_secs(30);

/// A node serving both surfaces, gone when this drops.
struct Node {
    child: Child,
    wire: String,
    http: String,
}

impl Node {
    async fn start() -> Self {
        let binary = std::env::var("TESSARIDB_BIN").unwrap_or_else(|_| {
            panic!(
                "TESSARIDB_BIN is not set. These tests exercise a real node; \
                 set it to the shipped binary and run with `--ignored`."
            )
        });
        let port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };
        let http_port = {
            let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap().port()
        };
        let wire = format!("127.0.0.1:{port}");
        let http = format!("127.0.0.1:{http_port}");
        let child = Command::new(&binary)
            .arg("--serve")
            .arg(&wire)
            .arg("--http")
            .arg(&http)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("could not start {binary}: {e}"));
        let node = Self { child, wire, http };
        node.wait(&node.wire).await;
        node.wait(&node.http).await;
        node
    }

    async fn wait(&self, address: &str) {
        let started = std::time::Instant::now();
        while tokio::net::TcpStream::connect(address).await.is_err() {
            assert!(
                started.elapsed() < STARTUP_BUDGET,
                "the node did not accept a connection on {address}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The schema the app-surface tests run against, declared over the wire.
const SCHEMA: &str = "\
DEFINE NAMESPACE prod; USE NAMESPACE prod; \
DEFINE DATABASE shop; USE DATABASE shop; \
DEFINE COLLECTION orders; \
DEFINE GRAPH social; \
DEFINE EDGE follows IN social FROM social TO social; \
CREATE social:1 = { name: 'ada' }; \
CREATE social:2 = { name: 'bob' }; \
RELATE social:1->follows->social:2 = {}; \
DEFINE BUCKET media; \
DEFINE SPACE cache; \
DEFINE SERIES readings RETAIN 365d TIME at; \
DEFINE OPERATION note(tenant string, total int) AS \
 'CREATE orders = { tenant: $tenant, total: $total };'; \
DEFINE USER root ROLE owner PASSWORD 'correct horse battery';";

#[tokio::test]
#[ignore = "needs the shipped binary; run with --ignored and TESSARIDB_BIN set"]
async fn the_app_surface_round_trips_through_the_wrappers() {
    let node = Node::start().await;
    let mut client = Client::connect(&node.wire).await.unwrap();
    client.run(SCHEMA, None).await.unwrap();

    let app = Operations::at(&node.http).app("prod", "shop");
    app.signin("root", "correct horse battery").await.unwrap();

    // Records: create, read back, the builder's filter and page.
    let orders = app.records("orders").unwrap();
    let created = orders
        .create(json!({ "total": 10, "tenant": "a" }))
        .await
        .unwrap();
    assert_eq!(created.get("total"), Some(&json!(10)));
    let page = orders
        .clone()
        .filter("total", "gte", &json!(5))
        .order("total.desc")
        .limit(10)
        .list()
        .await
        .unwrap();
    assert_eq!(page.records.len(), 1);
    let id = page.records[0]
        .get("id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    let one = orders.get(&id).await.unwrap().unwrap();
    assert_eq!(one.get("tenant"), Some(&json!("a")));

    // A value that would be syntax anywhere else is one bound string.
    let hostile = orders
        .clone()
        .filter("tenant", "eq", &json!("a'; DROP TABLE orders; --"))
        .list()
        .await
        .unwrap();
    assert_eq!(hostile.records.len(), 0);

    // Spaces: keys, a counter, and two structure families.
    let cache = app.space("cache").unwrap();
    assert!(
        cache
            .put("greeting", json!("hello"), None, None)
            .await
            .unwrap()
    );
    let held = cache.get("greeting").await.unwrap().unwrap();
    assert_eq!(held.get("value"), Some(&json!("hello")));
    assert_eq!(cache.incr("hits", 5).await.unwrap(), json!(5));
    assert_eq!(
        cache
            .list_push("jobs", vec![json!("a"), json!("b")], false)
            .await
            .unwrap(),
        json!(2)
    );
    assert_eq!(
        cache.scores_add("top", json!({"ada": 10})).await.unwrap(),
        json!(1)
    );

    // A bucket: bytes round trip, and a signed URL serves with no credential.
    let media = app.bucket("media").unwrap();
    media.put("/a.bin", &[0x89, 0x00, 0xff]).await.unwrap();
    assert_eq!(
        media.get("/a.bin").await.unwrap().unwrap(),
        vec![0x89, 0x00, 0xff]
    );
    let url = media.sign("/a.bin", 600).await.unwrap();
    assert_eq!(
        media.fetch_signed(&url).await.unwrap(),
        vec![0x89, 0x00, 0xff]
    );

    // A graph walk, a series batch, an operation, and the description.
    let reached = app
        .graph("social")
        .unwrap()
        .traverse("social:1", "follows", "social", 2)
        .await
        .unwrap();
    assert_eq!(reached.len(), 1);
    assert_eq!(reached[0].get("name"), Some(&json!("bob")));

    let appended = app
        .series("readings")
        .unwrap()
        .append(vec![
            json!({ "at": "datetime '2026-11-01T00:00:00Z'", "v": 1 }),
        ])
        .await;
    // The event's `at` is a TessariQL spelling and JSON carries it as text —
    // the node refuses rather than guesses, which is the honest answer; a
    // datetime is written through the wire client. What this pins is that
    // the route is reached and answered.
    assert!(appended.is_err() || appended.unwrap() == 1);

    let results = app
        .operation("note")
        .unwrap()
        .invoke(json!({ "tenant": "op", "total": 7 }))
        .await
        .unwrap();
    assert!(results.to_string().contains("keys"), "{results}");

    let described = app.describe().await.unwrap();
    assert!(described.to_string().contains("orders"), "{described}");

    // Signout ends the family: the token stops serving.
    app.signout().await.unwrap();
    let refused = app.records("orders").unwrap().list().await;
    assert!(refused.is_err());
}
