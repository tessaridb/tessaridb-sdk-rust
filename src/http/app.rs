//! The app surface (ADR-0149): the whole `/v1` route family as methods.
//!
//! # One handle, one database, its own credentials
//!
//! An [`App`] is bound to a namespace and a database the way the routes are,
//! and carries the app surface's own credentials — a token pair from
//! `/v1/auth/signin` (rotated transparently when it expires), an API key, or
//! a session minted through a declared signup or anonymous door. Those are
//! deliberately separate from the handle's `/session` token: the two surfaces
//! issue and revoke independently, and a client holding both should not have
//! one silently stand in for the other.
//!
//! # Values are values, names are checked here
//!
//! Every argument that is a **value** — a filter's operand, a document, an
//! object path, a structure member — is serialized and bound by the node,
//! never spliced into anything. Every argument that is a **name** — a table,
//! a field, a space, an operation — is checked against the surface's own
//! closed shape (`[A-Za-z_][A-Za-z0-9_]*`) before a request is made, so a
//! caller's mistake is refused where it was made rather than by a node that
//! would read it as something else.

mod engines;
mod objects;
mod records;
mod spaces;

pub use engines::{Graphs, Operations as AppOperations, Series};
pub use objects::Bucket;
pub use records::{Page, Records};
pub use spaces::Space;

use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::error::{Error, Result};
use crate::http::{Operations, Reply};

/// A token pair from the app surface's signin: the token that serves and the
/// refresh that rotates it.
#[derive(Debug, Clone)]
struct Session {
    token: String,
    refresh: String,
}

/// The app surface, bound to one database.
///
/// Obtained from [`Operations::app`]. Cheap to clone: the session state is
/// shared, so a clone signs in and out with its origin.
#[derive(Debug, Clone)]
pub struct App {
    node: Operations,
    namespace: String,
    database: String,
    api_key: Option<String>,
    session: Arc<Mutex<Option<Session>>>,
}

impl App {
    pub(crate) fn new(
        node: Operations,
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            node,
            namespace: namespace.into(),
            database: database.into(),
            api_key: None,
            session: Arc::new(Mutex::new(None)),
        }
    }

    /// Present this API key on every request (ADR-0149 §4), beside the token
    /// when one is also held — the key gates the component, the token names
    /// the person.
    #[must_use]
    pub fn with_api_key(mut self, key: &str) -> Self {
        self.api_key = Some(key.to_owned());
        self
    }

    /// Sign in through `/v1/auth/signin`; the pair is held and the token
    /// rides every request afterwards.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `401` for a wrong
    /// name or password, alike.
    pub async fn signin(&self, user: &str, password: &str) -> Result<()> {
        let body = serde_json::json!({ "user": user, "password": password });
        let reply = self
            .unauthenticated("POST", "/v1/auth/signin", Some(body))
            .await?;
        self.hold_pair(&reply)
    }

    /// Create a user through the database's declared signup door and hold
    /// the pair it answers with. `404` when no door is declared — the door
    /// does not exist rather than being locked.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn signup(&self, user: &str, password: &str) -> Result<()> {
        let body = serde_json::json!({ "user": user, "password": password });
        let reply = self
            .unauthenticated("POST", &self.route("auth/signup"), Some(body))
            .await?;
        self.hold_pair(&reply)
    }

    /// Mint a session as the low-reach user the database's anonymous door
    /// names. `404` when no door is declared.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn anonymous(&self) -> Result<()> {
        let reply = self
            .unauthenticated("POST", &self.route("auth/anonymous"), None)
            .await?;
        self.hold_pair(&reply)
    }

    /// End the session: the whole family, refresh included.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn signout(&self) -> Result<()> {
        let reply = self.call("POST", "/v1/auth/signout", None).await?;
        if let Ok(mut held) = self.session.lock() {
            *held = None;
        }
        if reply.status != 200 {
            return Err(super::refusal(&reply));
        }
        Ok(())
    }

    /// The database describing itself: its tables, kinds, fields and
    /// operations, generated from the catalog at request time.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn describe(&self) -> Result<Value> {
        let reply = self.call("GET", &self.route(""), None).await?;
        if reply.status != 200 {
            return Err(super::refusal(&reply));
        }
        serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)
    }

    /// The records of one table, with the query builder.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the table is not a name the surface takes.
    pub fn records(&self, table: &str) -> Result<Records> {
        Ok(Records::new(self.clone(), checked(table)?))
    }

    /// One space: its keys, counters and structure operations.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the space is not a name the surface takes.
    pub fn space(&self, space: &str) -> Result<Space> {
        Ok(Space::new(self.clone(), checked(space)?))
    }

    /// One bucket: its objects and their signed URLs.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the bucket is not a name the surface takes.
    pub fn bucket(&self, bucket: &str) -> Result<Bucket> {
        Ok(Bucket::new(self.clone(), checked(bucket)?))
    }

    /// One graph: its traversals.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the graph is not a name the surface takes.
    pub fn graph(&self, graph: &str) -> Result<Graphs> {
        Ok(Graphs::new(self.clone(), checked(graph)?))
    }

    /// One series: its points.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the series is not a name the surface takes.
    pub fn series(&self, series: &str) -> Result<Series> {
        Ok(Series::new(self.clone(), checked(series)?))
    }

    /// One declared operation, invoked with bound arguments.
    ///
    /// # Errors
    ///
    /// [`Error::Malformed`] when the name is not one the surface takes.
    pub fn operation(&self, name: &str) -> Result<AppOperations> {
        Ok(AppOperations::new(self.clone(), checked(name)?))
    }

    /// `/{namespace}/{database}/…` for this handle's tenancy.
    pub(crate) fn route(&self, rest: &str) -> String {
        if rest.is_empty() {
            format!("/v1/{}/{}", self.namespace, self.database)
        } else {
            format!("/v1/{}/{}/{}", self.namespace, self.database, rest)
        }
    }

    /// One request presenting whatever this handle holds — the token, the
    /// key, or both — refreshing the token once when the node refuses it.
    pub(crate) async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Reply> {
        let bytes = body.map(|held| held.to_string());
        let reply = self
            .present(method, path, bytes.as_deref().map(str::as_bytes))
            .await?;
        if reply.status != 401 || !self.rotate().await {
            return Ok(reply);
        }
        // The token was refused and the refresh answered: once more, with the
        // new one. A second refusal is the answer, not another rotation.
        self.present(method, path, bytes.as_deref().map(str::as_bytes))
            .await
    }

    /// [`call`](Self::call) for a body that is bytes rather than JSON — an
    /// object's bytes ride unchanged.
    pub(crate) async fn call_bytes(&self, method: &str, path: &str, body: &[u8]) -> Result<Reply> {
        let reply = self.present(method, path, Some(body)).await?;
        if reply.status != 401 || !self.rotate().await {
            return Ok(reply);
        }
        self.present(method, path, Some(body)).await
    }

    /// One request presenting the API key alone — the signin and door routes
    /// refuse a token by design, exactly as `/session` does.
    async fn unauthenticated(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Reply> {
        let bytes = body.map(|held| held.to_string());
        self.node
            .send_app(
                method,
                path,
                bytes.as_deref().map(str::as_bytes),
                None,
                self.api_key.as_deref(),
            )
            .await
    }

    async fn present(&self, method: &str, path: &str, body: Option<&[u8]>) -> Result<Reply> {
        let token = self
            .session
            .lock()
            .ok()
            .and_then(|held| held.as_ref().map(|session| session.token.clone()));
        self.node
            .send_app(
                method,
                path,
                body,
                token.as_deref(),
                self.api_key.as_deref(),
            )
            .await
    }

    /// Rotate the held pair; `false` when there is nothing to rotate or the
    /// refresh was refused (the session is dropped either way).
    async fn rotate(&self) -> bool {
        let refresh = match self.session.lock() {
            Ok(held) => held.as_ref().map(|session| session.refresh.clone()),
            Err(_) => None,
        };
        let Some(refresh) = refresh else { return false };
        let body = serde_json::json!({ "refresh": refresh });
        let Ok(reply) = self
            .unauthenticated("POST", "/v1/auth/refresh", Some(body))
            .await
        else {
            return false;
        };
        if reply.status != 200 {
            if let Ok(mut held) = self.session.lock() {
                *held = None;
            }
            return false;
        }
        self.hold_pair(&reply).is_ok()
    }

    fn hold_pair(&self, reply: &Reply) -> Result<()> {
        if reply.status != 200 {
            return Err(super::refusal(reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        let (Some(token), Some(refresh)) = (
            answer.get("token").and_then(Value::as_str),
            answer.get("refresh").and_then(Value::as_str),
        ) else {
            return Err(Error::Malformed);
        };
        if let Ok(mut held) = self.session.lock() {
            *held = Some(Session {
                token: token.to_owned(),
                refresh: refresh.to_owned(),
            });
        }
        Ok(())
    }
}

/// A name the surface takes, or the caller's mistake refused where it was
/// made — the same closed shape the node checks, checked here so the request
/// is never sent.
pub(crate) fn checked(name: &str) -> Result<String> {
    let mut chars = name.chars();
    let first = chars.next().unwrap_or('\0');
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|held| held.is_ascii_alphanumeric() || held == '_')
    {
        return Err(Error::Malformed);
    }
    Ok(name.to_owned())
}

/// A path segment that is a VALUE — percent-encoded so it cannot change what
/// the request means, with nothing kept back: a record id or an object path
/// may hold anything at all.
pub(crate) fn encoded(segment: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(char::from(byte));
            }
            _ => {
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}
