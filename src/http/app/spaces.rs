//! One space: its keys, counters, and the structure operations — lists,
//! hashes, sets of members and rankings — each a method over the surface's
//! own route, with every value bound by the node.

use serde_json::Value;

use super::{App, encoded};
use crate::error::{Error, Result};

/// A space, for keys and structures.
///
/// Obtained from [`App::space`]. A key is a VALUE throughout: it is
/// percent-encoded into the route and bound by the node, never spliced into
/// anything.
#[derive(Debug, Clone)]
pub struct Space {
    app: App,
    space: String,
}

impl Space {
    pub(crate) fn new(app: App, space: String) -> Self {
        Self { app, space }
    }

    fn key_route(&self, key: &str) -> String {
        self.app
            .route(&format!("spaces/{}/keys/{}", self.space, encoded(key)))
    }

    /// The value and its TTL, or `None` when the key is not there.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying any other status.
    pub async fn get(&self, key: &str) -> Result<Option<Value>> {
        let reply = self.app.call("GET", &self.key_route(key), None).await?;
        if reply.status == 404 {
            return Ok(None);
        }
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        Ok(Some(answer))
    }

    /// Write the value; `expire` is the surface's duration spelling (`30s`,
    /// `10m`), and `if_absent`/`if_present` make the write conditional.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn put(
        &self,
        key: &str,
        value: Value,
        expire: Option<&str>,
        condition: Option<&str>,
    ) -> Result<bool> {
        let mut route = self.key_route(key);
        let mut query = Vec::new();
        if let Some(expire) = expire {
            query.push(format!("expire={}", encoded(expire)));
        }
        if let Some(condition) = condition {
            query.push(format!("if={}", encoded(condition)));
        }
        if !query.is_empty() {
            route.push('?');
            route.push_str(query.join("&").as_str());
        }
        let reply = self.app.call("PUT", &route, Some(value)).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        Ok(answer.get("set").and_then(Value::as_bool).unwrap_or(true))
    }

    /// Remove the key.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn delete(&self, key: &str) -> Result<()> {
        let reply = self.app.call("DELETE", &self.key_route(key), None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        Ok(())
    }

    /// Add to a counter and answer the result.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn incr(&self, key: &str, by: i64) -> Result<Value> {
        let route = format!("{}/incr?by={by}", self.key_route(key));
        self.value_op("POST", &route, None).await
    }

    /// The keys, optionally under a prefix.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn keys(&self, prefix: Option<&str>) -> Result<Vec<String>> {
        let mut route = self.app.route(&format!("spaces/{}/keys", self.space));
        if let Some(prefix) = prefix {
            route.push('?');
            route.push_str("prefix=");
            route.push_str(&encoded(prefix));
        }
        let reply = self.app.call("GET", &route, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        Ok(answer
            .get("keys")
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |keys| {
                keys.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            }))
    }

    // The structure families. Each method is one operation of the engine's
    // own set, and the answer is the operation's own: a length, a count, an
    // element, a pair.

    /// `LIST PUSH` — the new length.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_push(&self, key: &str, values: Vec<Value>, front: bool) -> Result<Value> {
        let body = serde_json::json!({
            "values": values,
            "at": if front { "front" } else { "back" },
        });
        self.value_op(
            "POST",
            &format!("{}/list/push", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST POP` — the element, or an array of them with `limit`.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_pop(&self, key: &str, back: bool, limit: Option<u64>) -> Result<Value> {
        let mut body = serde_json::json!({ "at": if back { "back" } else { "front" } });
        if let Some(limit) = limit
            && let Some(fields) = body.as_object_mut()
        {
            fields.insert("limit".to_owned(), Value::from(limit));
        }
        self.value_op(
            "POST",
            &format!("{}/list/pop", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST SET` at an index.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_set(&self, key: &str, index: i64, value: Value) -> Result<Value> {
        let body = serde_json::json!({ "index": index, "value": value });
        self.value_op(
            "POST",
            &format!("{}/list/set", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST TRIM` to the range, both ends kept.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_trim(&self, key: &str, from: i64, to: i64) -> Result<Value> {
        let body = serde_json::json!({ "from": from, "to": to });
        self.value_op(
            "POST",
            &format!("{}/list/trim", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST REMOVE` — how many went.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_remove(&self, key: &str, value: Value) -> Result<Value> {
        let body = serde_json::json!({ "value": value });
        self.value_op(
            "POST",
            &format!("{}/list/remove", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST INSERT` beside an element.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_insert(&self, key: &str, value: Value, before: Value) -> Result<Value> {
        let body = serde_json::json!({ "value": value, "before": before });
        self.value_op(
            "POST",
            &format!("{}/list/insert", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `LIST MOVE` to another key.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list_move(&self, key: &str, to: &str) -> Result<Value> {
        let body = serde_json::json!({ "to": to });
        self.value_op(
            "POST",
            &format!("{}/list/move", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `HASH SET` — how many fields went in.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn hash_set(&self, key: &str, fields: Value) -> Result<Value> {
        let body = serde_json::json!({ "fields": fields });
        self.value_op(
            "POST",
            &format!("{}/hash/set", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `HASH REMOVE` — how many fields went.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn hash_remove(&self, key: &str, fields: Vec<Value>) -> Result<Value> {
        let body = serde_json::json!({ "fields": fields });
        self.value_op(
            "POST",
            &format!("{}/hash/remove", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `HASH INCR` — the field's new number.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn hash_incr(&self, key: &str, field: &str, by: i64) -> Result<Value> {
        let body = serde_json::json!({ "field": field, "by": by });
        self.value_op(
            "POST",
            &format!("{}/hash/incr", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `MEMBERS ADD` — how many joined.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn members_add(&self, key: &str, members: Vec<Value>) -> Result<Value> {
        let body = serde_json::json!({ "members": members });
        self.value_op(
            "POST",
            &format!("{}/members/add", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `MEMBERS REMOVE` — how many left.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn members_remove(&self, key: &str, members: Vec<Value>) -> Result<Value> {
        let body = serde_json::json!({ "members": members });
        self.value_op(
            "POST",
            &format!("{}/members/remove", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `MEMBERS POP` — members taken at random.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn members_pop(&self, key: &str, limit: Option<u64>) -> Result<Value> {
        let mut body = serde_json::json!({});
        if let Some(limit) = limit
            && let Some(fields) = body.as_object_mut()
        {
            fields.insert("limit".to_owned(), Value::from(limit));
        }
        self.value_op(
            "POST",
            &format!("{}/members/pop", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `SCORES ADD` — how many joined.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn scores_add(&self, key: &str, members: Value) -> Result<Value> {
        let body = serde_json::json!({ "members": members });
        self.value_op(
            "POST",
            &format!("{}/scores/add", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `SCORES INCR` — the member's new score.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn scores_incr(&self, key: &str, member: &str, by: f64) -> Result<Value> {
        let body = serde_json::json!({ "member": member, "by": by });
        self.value_op(
            "POST",
            &format!("{}/scores/incr", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// `SCORES POP` the highest or lowest — `[[member, score], …]`.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn scores_pop(&self, key: &str, highest: bool, limit: Option<u64>) -> Result<Value> {
        let mut body = serde_json::json!({ "highest": highest });
        if let Some(limit) = limit
            && let Some(fields) = body.as_object_mut()
        {
            fields.insert("limit".to_owned(), Value::from(limit));
        }
        self.value_op(
            "POST",
            &format!("{}/scores/pop", self.key_route(key)),
            Some(body),
        )
        .await
    }

    /// One structure operation's answer: `{"value": …}`.
    async fn value_op(&self, method: &str, route: &str, body: Option<Value>) -> Result<Value> {
        let reply = self.app.call(method, route, body).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        Ok(answer.get("value").cloned().unwrap_or(Value::Null))
    }
}
