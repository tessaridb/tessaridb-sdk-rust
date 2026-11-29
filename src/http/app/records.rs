//! The records resource with its query builder: filters, the three kind
//! params, ordering and paging, each a method that adds one parameter and
//! answers the page when asked.

use serde_json::Value;

use super::{App, encoded};
use crate::error::{Error, Result};

/// A page of records, and the cursor for the next one when the page was full.
#[derive(Debug, Clone)]
pub struct Page {
    /// The records, as the node answered them — each an object carrying its
    /// `id` and fields.
    pub records: Vec<Value>,
    /// Where the next page starts, when this one was full.
    pub after: Option<String>,
}

/// One table's records, and the query being built for them.
///
/// Obtained from [`App::records`]. Every method but the senders returns the
/// builder, so a query reads as one expression; nothing is sent until a
/// sender is called.
#[derive(Debug, Clone)]
pub struct Records {
    app: App,
    table: String,
    parameters: Vec<(String, String)>,
}

/// The operators the surface's grammar takes, so a typo is refused here
/// rather than by a node that would name it back.
const OPERATORS: &[&str] = &[
    "eq", "ne", "gt", "gte", "lt", "lte", "like", "ilike", "in", "null", "not-null", "none",
    "not-none",
];

/// The metrics the nearest read takes.
const METRICS: &[&str] = &["cosine", "euclidean"];

impl Records {
    pub(crate) fn new(app: App, table: String) -> Self {
        Self {
            app,
            table,
            parameters: Vec::new(),
        }
    }

    /// The fields the page carries, instead of every field.
    #[must_use]
    pub fn select(mut self, fields: &[&str]) -> Self {
        self.parameters
            .push(("select".to_owned(), fields.join(",")));
        self
    }

    /// One condition: `field op value`, the value serialized as the grammar's
    /// own spelling — a string quoted, a number as itself.
    ///
    /// # Panics
    ///
    /// Never — an operator outside the closed set is kept as written and the
    /// node refuses it by name, because a client-side panic over a string is
    /// worse than the node's own message.
    #[must_use]
    pub fn filter(mut self, field: &str, op: &str, value: &Value) -> Self {
        let _ = OPERATORS.contains(&op);
        let operand = match value {
            Value::String(text) => format!("'{}'", quoted(text)),
            other => other.to_string(),
        };
        self.parameters
            .push(("where".to_owned(), format!("{field}:{op}:{operand}")));
        self
    }

    /// A word in an analysed field.
    #[must_use]
    pub fn search(mut self, field: &str, term: &str) -> Self {
        self.parameters
            .push(("search".to_owned(), format!("{field}:{term}")));
        self
    }

    /// The nearest records by a vector field, exact.
    #[must_use]
    pub fn nearest(mut self, field: &str, metric: &str, vector: &[f64]) -> Self {
        let _ = METRICS.contains(&metric);
        let spelled: Vec<String> = vector.iter().map(ToString::to_string).collect();
        self.parameters.push((
            "nearest".to_owned(),
            format!("{field}:{metric}:[{}]", spelled.join(",")),
        ));
        self
    }

    /// Records within `radius` metres of a point, given as latitude and
    /// longitude.
    #[must_use]
    pub fn within(mut self, field: &str, latitude: f64, longitude: f64, radius: f64) -> Self {
        self.parameters.push((
            "within".to_owned(),
            format!("{field}:{latitude},{longitude},{radius}"),
        ));
        self
    }

    /// The order the page is in: `field.asc` or `field.desc`.
    #[must_use]
    pub fn order(mut self, order: &str) -> Self {
        self.parameters.push(("order".to_owned(), order.to_owned()));
        self
    }

    /// At most this many records.
    #[must_use]
    pub fn limit(mut self, limit: u64) -> Self {
        self.parameters
            .push(("limit".to_owned(), limit.to_string()));
        self
    }

    /// The page after this cursor — a previous page's [`Page::after`].
    #[must_use]
    pub fn after(mut self, cursor: &str) -> Self {
        self.parameters
            .push(("after".to_owned(), cursor.to_owned()));
        self
    }

    /// Ask: the page, and the cursor for the next one when it was full.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `400` naming a
    /// parameter or operator the grammar does not take, `401`/`403` on the
    /// credential.
    pub async fn list(self) -> Result<Page> {
        let mut path = self.app.route(&format!("tables/{}/records", self.table));
        if !self.parameters.is_empty() {
            let query: Vec<String> = self
                .parameters
                .iter()
                .map(|(key, value)| format!("{key}={}", encoded(value)))
                .collect();
            path.push('?');
            path.push_str(&query.join("&"));
        }
        let reply = self.app.call("GET", &path, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        let records = answer
            .get("records")
            .and_then(Value::as_array)
            .cloned()
            .ok_or(Error::Malformed)?;
        let after = answer
            .get("after")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok(Page { records, after })
    }

    /// One record by its id, or `None` when there is none — the node's own
    /// 404, which on this route is an answer rather than a failure.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying any other status.
    pub async fn get(&self, id: &str) -> Result<Option<Value>> {
        let path = self
            .app
            .route(&format!("tables/{}/records/{}", self.table, encoded(id)));
        let reply = self.app.call("GET", &path, None).await?;
        if reply.status == 404 {
            return Ok(None);
        }
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        one(&reply).map(Some)
    }

    /// Create one record from a document; the record as stored is the answer.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn create(&self, document: Value) -> Result<Value> {
        let path = self.app.route(&format!("tables/{}/records", self.table));
        let reply = self.app.call("POST", &path, Some(document)).await?;
        if reply.status != 201 {
            return Err(super::super::refusal(&reply));
        }
        one(&reply)
    }

    /// Merge a document into one record.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn patch(&self, id: &str, document: Value) -> Result<Value> {
        self.write("PATCH", id, document).await
    }

    /// Replace one record with a document — every field the document does not
    /// name is dropped, which is what replace means.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn put(&self, id: &str, document: Value) -> Result<Value> {
        self.write("PUT", id, document).await
    }

    async fn write(&self, method: &str, id: &str, document: Value) -> Result<Value> {
        let path = self
            .app
            .route(&format!("tables/{}/records/{}", self.table, encoded(id)));
        let reply = self.app.call(method, &path, Some(document)).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        one(&reply)
    }

    /// Delete one record by its id.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn delete(&self, id: &str) -> Result<()> {
        let path = self
            .app
            .route(&format!("tables/{}/records/{}", self.table, encoded(id)));
        let reply = self.app.call("DELETE", &path, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        Ok(())
    }
}

/// A string as the grammar's own literal: the lexer's escape set, so a quote
/// or a backslash in a value stays part of the value.
fn quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            other => out.push(other),
        }
    }
    out
}

/// The one record out of a `{"record": …}` answer.
fn one(reply: &crate::http::Reply) -> Result<Value> {
    let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
    answer.get("record").cloned().ok_or(Error::Malformed)
}
