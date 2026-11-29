//! One bucket: its objects as bytes, its listing as a query, and the signed
//! URLs that serve an object to a caller holding no credential.

use serde_json::Value;

use super::{App, encoded};
use crate::error::{Error, Result};

/// A bucket, for objects.
///
/// Obtained from [`App::bucket`]. The object path is a VALUE — percent-encoded
/// into the route and bound by the node.
#[derive(Debug, Clone)]
pub struct Bucket {
    app: App,
    bucket: String,
}

impl Bucket {
    pub(crate) fn new(app: App, bucket: String) -> Self {
        Self { app, bucket }
    }

    fn object_route(&self, path: &str) -> String {
        // The path keeps its slashes: a bucket is flat, and a slash inside a
        // name is carried as a slash.
        let encoded: String = path.split('/').map(encoded).collect::<Vec<_>>().join("/");
        self.app
            .route(&format!("buckets/{}/objects{}", self.bucket, {
                if encoded.starts_with('/') {
                    encoded
                } else {
                    format!("/{encoded}")
                }
            }))
    }

    /// Write these bytes as the object at this path.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        // The bytes ride raw, not as JSON: an object is bytes the surface
        // carries unchanged.
        let reply = self
            .app
            .call_bytes("PUT", &self.object_route(path), bytes)
            .await?;
        if reply.status != 201 {
            return Err(super::super::refusal(&reply));
        }
        Ok(())
    }

    /// Read the object's bytes, or `None` when there is none.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying any other status.
    pub async fn get(&self, path: &str) -> Result<Option<Vec<u8>>> {
        let reply = self.app.call("GET", &self.object_route(path), None).await?;
        if reply.status == 404 {
            return Ok(None);
        }
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        Ok(Some(reply.body))
    }

    /// Remove the object.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn delete(&self, path: &str) -> Result<()> {
        let reply = self
            .app
            .call("DELETE", &self.object_route(path), None)
            .await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        Ok(())
    }

    /// The listing — a query over the bucket's own metadata records, taking
    /// the records grammar's parameters.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status.
    pub async fn list(&self) -> Result<Value> {
        let route = self.app.route(&format!("buckets/{}/objects", self.bucket));
        let reply = self.app.call("GET", &route, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)
    }

    /// Mint a signed URL for one object, good for `expires` seconds — the
    /// path part of it, to be served by this node with no credential.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `404` when the
    /// object is not there, because the read the URL stands for is run at
    /// signing time.
    pub async fn sign(&self, path: &str, expires: u64) -> Result<String> {
        let route = self.app.route(&format!("buckets/{}/sign", self.bucket));
        let body = serde_json::json!({ "path": path, "expires": expires });
        let reply = self.app.call("POST", &route, Some(body)).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        let answer: Value = serde_json::from_slice(&reply.body).map_err(|_| Error::Malformed)?;
        answer
            .get("url")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or(Error::Malformed)
    }

    /// Fetch a signed URL — no credential, by design.
    ///
    /// # Errors
    ///
    /// [`Error::HttpRefused`] carrying the node's status — `403` when the
    /// signature is wrong, tampered with, or expired.
    pub async fn fetch_signed(&self, url: &str) -> Result<Vec<u8>> {
        let reply = self.app.call("GET", url, None).await?;
        if reply.status != 200 {
            return Err(super::super::refusal(&reply));
        }
        Ok(reply.body)
    }
}
