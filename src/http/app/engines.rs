//! The three single-purpose families: a graph's traversals, a series'
//! points, and a declared operation's invocation.

use serde_json::Value;

use super::App;
use crate::error::{Error, Result};

/// A graph, for traversals.
///
/// Obtained from [`App::graph`].
#[derive(Debug, Clone)]
pub struct Graphs {
    app: App,
    graph: String,
}

impl Graphs {
    pub(crate) fn new(app: App, graph: String) -> Self {
        Self { app, graph }
    }

    /// Walk from `from` (`<table>:<id>`) along the `via` edge kind to `to`
    /// records, at most `depth` hops — every distinct reachable record, the
    /// centre excluded, as the engine's walk answers it.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `400` naming a leg
    /// the grammar refuses, `404` when the name is no graph.
    pub async fn traverse(
        &self,
        from: &str,
        via: &str,
        to: &str,
        depth: u32,
    ) -> Result<Vec<Value>> {
        let route = format!(
            "{}?from={}&via={}&to={}&depth={depth}",
            self.app.route(&format!("graphs/{}/traverse", self.graph)),
            super::encoded(from),
            super::encoded(via),
            super::encoded(to),
        );
        let reply = self.app.call("GET", &route, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        Ok(answer
            .get("records")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }
}

/// A series, for its points.
///
/// Obtained from [`App::series`].
#[derive(Debug, Clone)]
pub struct Series {
    app: App,
    series: String,
}

impl Series {
    pub(crate) fn new(app: App, series: String) -> Self {
        Self { app, series }
    }

    /// The points between two bounds on the series' own TIME field; either
    /// bound may be absent. The bounds are TessariQL spellings
    /// (`datetime '2026-11-01T00:00:00Z'`), encoded into the query.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn points(&self, from: Option<&str>, to: Option<&str>) -> Result<Value> {
        let mut route = self.app.route(&format!("series/{}/points", self.series));
        let mut query = Vec::new();
        if let Some(from) = from {
            query.push(format!("from={}", super::encoded(from)));
        }
        if let Some(to) = to {
            query.push(format!("to={}", super::encoded(to)));
        }
        if !query.is_empty() {
            route.push('?');
            route.push_str(&query.join("&"));
        }
        let reply = self.app.call("GET", &route, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)
    }

    /// Append a batch of events in one transaction; the answer says how many
    /// landed.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn append(&self, events: Vec<Value>) -> Result<u64> {
        let route = self.app.route(&format!("series/{}/points", self.series));
        let reply = self
            .app
            .call("POST", &route, Some(Value::Array(events)))
            .await?;
        if reply.status != 201 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        answer
            .get("appended")
            .and_then(Value::as_u64)
            .ok_or(Error::Malformed)
    }
}

/// A declared operation, invoked with bound arguments.
///
/// Obtained from [`App::operation`].
#[derive(Debug, Clone)]
pub struct Operations {
    app: App,
    name: String,
}

impl Operations {
    pub(crate) fn new(app: App, name: String) -> Self {
        Self { app, name }
    }

    /// Invoke it: the arguments are checked by the node against the declared
    /// kinds and bound — never text — and the answer is the script's own
    /// results, as `/script` renders them.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `400` naming an
    /// argument that does not fit, `404` when no such operation is declared.
    pub async fn invoke(&self, arguments: Value) -> Result<Value> {
        let route = self.app.route(&format!("operations/{}", self.name));
        let reply = self.app.call("POST", &route, Some(arguments)).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)
    }
}
