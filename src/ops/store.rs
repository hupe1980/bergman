//! Object listing.
//!
//! `iceberg::io::FileIO` has read, write, delete and `delete_prefix`, but no
//! `list`. Orphan removal is *defined* by listing storage and subtracting what
//! metadata reaches, so Bergman carries this layer itself — a temporary
//! implementation while the upstream gap exists, and the natural thing to
//! contribute back.
//!
//! The trait exists so the safety logic in [`super::orphans`] can be tested
//! against an in-memory store rather than against a cloud account. Every rule
//! that decides whether a file lives or dies is exercised that way.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use iceberg::io;

use crate::error::{Error, Result};
use crate::ops::delete::FileDeleter;

/// One object in a store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Absolute path, with the scheme the store was addressed by.
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// Last modification time, when the store reports one.
    ///
    /// `None` is treated as "too young to touch" by the orphan scanner: a
    /// store that will not say how old a file is cannot be used to argue that
    /// it is old enough to delete.
    pub last_modified: Option<DateTime<Utc>>,
}

/// A listing in progress.
///
/// A stream rather than a `Vec`, because the caller's whole purpose is to throw
/// almost all of it away: a healthy table's listing is overwhelmingly files its
/// metadata already reaches. Materializing it first would hold every object
/// under a table location in memory at once, which for a large table is
/// millions of entries and hundreds of megabytes — spent to produce, usually,
/// an empty answer.
pub type Listing<'a> = futures::stream::BoxStream<'a, Result<ObjectMeta>>;

/// Listing over an object store, and — through [`FileDeleter`] — deletion.
///
/// Deletion is inherited rather than declared, so that an object store is
/// usable wherever the shared deleter is (see [`crate::ops::delete`]) without
/// the two traits growing separate `delete` methods that could drift.
#[async_trait::async_trait]
pub trait ObjectStore: FileDeleter + std::fmt::Debug {
    /// Recursively list everything under a prefix.
    async fn list<'a>(&'a self, prefix: &str) -> Result<Listing<'a>>;
}

/// An [`ObjectStore`] backed by `OpenDAL`.
#[derive(Debug)]
pub struct OpendalStore {
    operator: opendal::Operator,
    /// The `scheme://authority` the operator is rooted at, restored onto every
    /// listed path so callers see the same absolute form the table's metadata
    /// uses.
    prefix: String,
}

impl OpendalStore {
    /// Build a store for a location, using Iceberg-named properties.
    ///
    /// `properties` are the catalog's own (`s3.endpoint`, `s3.region`, …), so a
    /// deployment configures storage once and both clients read it.
    pub fn for_location(location: &str, properties: &HashMap<String, String>) -> Result<Self> {
        let (scheme, authority, _) = split_location(location)?;

        let (opendal_scheme, config) = match scheme.as_str() {
            "s3" => ("s3", s3_config(&authority, properties)),
            "gs" => ("gcs", gcs_config(&authority, properties)),
            "abfss" | "wasbs" => {
                // The scheme as written: folding `abfs` into `abfss` loses
                // which of HTTP and HTTPS it asks for.
                let written = location.split("://").next().unwrap_or(&scheme);
                (
                    "azdls",
                    azure_config(&written.to_ascii_lowercase(), &authority, properties)?,
                )
            }
            "file" => (
                "fs",
                StoreConfig::from([("root".to_string(), "/".to_string())]),
            ),
            "memory" => ("memory", StoreConfig::new()),
            other => {
                return Err(Error::Unsupported(format!(
                    "orphan scanning does not support {other}:// locations"
                )));
            }
        };

        let operator = opendal::Operator::via_iter(opendal_scheme, config).map_err(|e| {
            Error::Unsupported(format!(
                "no object-store client for {scheme}:// in this build \
                 (rebuild with the matching storage feature): {e}"
            ))
        })?;

        let prefix = if scheme == "file" {
            "file://".to_string()
        } else {
            format!("{scheme}://{authority}")
        };

        Ok(Self { operator, prefix })
    }
}

#[async_trait::async_trait]
impl ObjectStore for OpendalStore {
    async fn list<'a>(&'a self, prefix: &str) -> Result<Listing<'a>> {
        use futures::StreamExt;

        let (_, _, key) = split_location(prefix)?;
        // A recursive listing of a *directory*: the trailing slash is what
        // stops `…/events` from also returning `…/events_archive`, which is the
        // same prefix hazard the containment check guards.
        let key = format!("{}/", key.trim_end_matches('/'));

        let lister = self
            .operator
            .lister_with(&key)
            .recursive(true)
            .await
            .map_err(|e| Error::Storage(Box::new(to_iceberg_error(e))))?;

        let path_prefix = self.prefix.clone();
        Ok(lister
            .filter_map(move |entry| {
                let path_prefix = path_prefix.clone();
                async move {
                    let entry = match entry {
                        Ok(entry) => entry,
                        Err(e) => {
                            return Some(Err(Error::Storage(Box::new(to_iceberg_error(e)))));
                        }
                    };
                    let meta = entry.metadata();
                    // Directory markers are not files; deleting one deletes
                    // nothing and on some stores errors.
                    if meta.is_dir() {
                        return None;
                    }
                    Some(Ok(ObjectMeta {
                        path: format!("{path_prefix}/{}", entry.path().trim_start_matches('/')),
                        size: meta.content_length(),
                        // OpenDAL times are `jiff`-backed; `SystemTime` is the
                        // common currency between it and chrono, and both
                        // conversions are infallible.
                        last_modified: meta
                            .last_modified()
                            .map(|t| std::time::SystemTime::from(t).into()),
                    }))
                }
            })
            .boxed())
    }
}

#[async_trait::async_trait]
impl FileDeleter for OpendalStore {
    async fn delete(&self, path: &str) -> Result<()> {
        let (_, _, key) = split_location(path)?;
        self.operator
            .delete(&key)
            .await
            .map_err(|e| Error::Storage(Box::new(to_iceberg_error(e))))
    }
}

fn to_iceberg_error(e: opendal::Error) -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string())
}

/// Split `scheme://authority/key` into its parts.
fn split_location(location: &str) -> Result<(String, String, String)> {
    let (scheme, rest) = location
        .split_once("://")
        .ok_or_else(|| Error::config(format!("{location:?} has no scheme; expected scheme://…")))?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "s3a" | "s3n" => "s3".to_string(),
        "gcs" => "gs".to_string(),
        "abfs" => "abfss".to_string(),
        "wasb" => "wasbs".to_string(),
        other => other.to_string(),
    };

    // `file:///var/lib/wh` has an empty authority and an absolute key.
    let (authority, key) = match rest.split_once('/') {
        Some((authority, key)) => (authority.to_string(), key.to_string()),
        None => (rest.to_string(), String::new()),
    };

    Ok((scheme, authority, key))
}

/// Which `OpenDAL` option each Iceberg property sets, for values passed through
/// as they are. A later row wins over an earlier one.
///
/// The listing client has to read exactly what `iceberg`'s own storage reads: a
/// property it misses leaves a table that every operation can read and orphan
/// removal cannot list. The names are upstream's constants for that reason.
const S3_VALUES: &[(&str, &str)] = &[
    (io::S3_ENDPOINT, "endpoint"),
    (io::S3_REGION, "region"),
    (io::CLIENT_REGION, "region"),
    (io::S3_ACCESS_KEY_ID, "access_key_id"),
    (io::S3_SECRET_ACCESS_KEY, "secret_access_key"),
    (io::S3_SESSION_TOKEN, "session_token"),
    (io::S3_ASSUME_ROLE_ARN, "role_arn"),
    (io::S3_ASSUME_ROLE_EXTERNAL_ID, "external_id"),
    (io::S3_ASSUME_ROLE_SESSION_NAME, "role_session_name"),
];
const S3_FLAGS: &[(&str, &str)] = &[
    (io::S3_ALLOW_ANONYMOUS, "skip_signature"),
    (io::S3_DISABLE_EC2_METADATA, "disable_ec2_metadata"),
    (io::S3_DISABLE_CONFIG_LOAD, "disable_config_load"),
];
const GCS_VALUES: &[(&str, &str)] = &[
    (io::GCS_SERVICE_HOST, "endpoint"),
    (io::GCS_TOKEN, "token"),
    (io::GCS_CREDENTIALS_JSON, "credential"),
];
const GCS_FLAGS: &[(&str, &str)] = &[
    (io::GCS_ALLOW_ANONYMOUS, "skip_signature"),
    (io::GCS_DISABLE_VM_METADATA, "disable_vm_metadata"),
    (io::GCS_DISABLE_CONFIG_LOAD, "disable_config_load"),
];
const ADLS_VALUES: &[(&str, &str)] = &[
    (io::ADLS_ACCOUNT_NAME, "account_name"),
    (io::ADLS_ACCOUNT_KEY, "account_key"),
    (io::ADLS_SAS_TOKEN, "sas_token"),
    (io::ADLS_TENANT_ID, "tenant_id"),
    (io::ADLS_CLIENT_ID, "client_id"),
    (io::ADLS_CLIENT_SECRET, "client_secret"),
    (io::ADLS_AUTHORITY_HOST, "authority_host"),
];

type StoreConfig = HashMap<String, String>;

fn mapped(
    properties: &HashMap<String, String>,
    values: &[(&str, &str)],
    flags: &[(&str, &str)],
) -> StoreConfig {
    let value = |(from, to): &(&str, &str)| Some((to.to_string(), properties.get(*from)?.clone()));
    let flag = |(from, to): &(&str, &str)| {
        is_truthy(properties.get(*from)?).then(|| (to.to_string(), "true".to_string()))
    };
    values
        .iter()
        .filter_map(value)
        .chain(flags.iter().filter_map(flag))
        .collect()
}

/// What upstream's storage takes for "yes".
fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_ascii_lowercase().as_str())
}

fn s3_config(bucket: &str, properties: &HashMap<String, String>) -> StoreConfig {
    let mut config = mapped(properties, S3_VALUES, S3_FLAGS);
    config.insert("bucket".into(), bucket.into());
    // Iceberg asks "path style?" and defaults to no; OpenDAL asks the opposite
    // question, and defaults to path style.
    let path_style = properties
        .get(io::S3_PATH_STYLE_ACCESS)
        .is_some_and(|v| is_truthy(v));
    config.insert(
        "enable_virtual_host_style".into(),
        (!path_style).to_string(),
    );
    config
}

fn gcs_config(bucket: &str, properties: &HashMap<String, String>) -> StoreConfig {
    let mut config = mapped(properties, GCS_VALUES, GCS_FLAGS);
    config.insert("bucket".into(), bucket.into());
    // Present at all means yes, whatever its value.
    if properties.contains_key(io::GCS_NO_AUTH) {
        for option in [
            "skip_signature",
            "disable_vm_metadata",
            "disable_config_load",
        ] {
            config.insert(option.into(), "true".into());
        }
    }
    config
}

/// `abfss://filesystem@account.dfs.core.windows.net/path`, and the sovereign
/// clouds' suffixes in the same place.
fn azure_config(
    scheme: &str,
    authority: &str,
    properties: &HashMap<String, String>,
) -> Result<StoreConfig> {
    let parts = authority.split_once('@').and_then(|(filesystem, host)| {
        let (account, rest) = host.split_once('.')?;
        let (_service, suffix) = rest.split_once('.')?;
        Some((filesystem, account, suffix))
    });
    let Some((filesystem, account, suffix)) = parts else {
        return Err(Error::Unsupported(format!(
            "{scheme}://{authority} does not name an Azure filesystem and account; \
             expected {scheme}://filesystem@account.dfs.core.windows.net"
        )));
    };
    let http = if matches!(scheme, "abfs" | "wasb") {
        "http"
    } else {
        "https"
    };
    let mut config = mapped(properties, ADLS_VALUES, &[]);
    config.insert("filesystem".into(), filesystem.into());
    config.insert(
        "endpoint".into(),
        format!("{http}://{account}.dfs.{suffix}"),
    );
    Ok(config)
}

/// An in-memory [`ObjectStore`], for tests.
#[derive(Debug, Default)]
pub struct InMemoryStore {
    objects: std::sync::Mutex<Vec<ObjectMeta>>,
}

impl InMemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an object.
    pub fn insert(&self, path: &str, size: u64, last_modified: Option<DateTime<Utc>>) {
        self.objects.lock().unwrap().push(ObjectMeta {
            path: crate::ops::reachability::normalize(path),
            size,
            last_modified,
        });
    }

    /// Every path still present.
    pub fn paths(&self) -> Vec<String> {
        let mut paths: Vec<String> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.path.clone())
            .collect();
        paths.sort();
        paths
    }
}

#[async_trait::async_trait]
impl ObjectStore for InMemoryStore {
    async fn list<'a>(&'a self, prefix: &str) -> Result<Listing<'a>> {
        use futures::StreamExt;

        let matched: Vec<Result<ObjectMeta>> = self
            .objects
            .lock()
            .unwrap()
            .iter()
            .filter(|o| crate::ops::reachability::is_inside(prefix, &o.path))
            .cloned()
            .map(Ok)
            .collect();

        Ok(futures::stream::iter(matched).boxed())
    }
}

#[async_trait::async_trait]
impl FileDeleter for InMemoryStore {
    async fn delete(&self, path: &str) -> Result<()> {
        let normalized = crate::ops::reachability::normalize(path);
        self.objects
            .lock()
            .unwrap()
            .retain(|o| o.path != normalized);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_split_into_scheme_authority_and_key() {
        assert_eq!(
            split_location("s3://bucket/wh/db/t").unwrap(),
            ("s3".into(), "bucket".into(), "wh/db/t".into())
        );
        // A `file://` URL has an empty authority and an absolute key.
        assert_eq!(
            split_location("file:///var/lib/wh").unwrap(),
            ("file".into(), "".into(), "var/lib/wh".into())
        );
    }

    #[test]
    fn split_canonicalizes_scheme_aliases() {
        assert_eq!(split_location("s3a://b/k").unwrap().0, "s3");
        assert_eq!(split_location("gcs://b/k").unwrap().0, "gs");
    }

    #[test]
    fn a_location_without_a_scheme_is_refused() {
        assert!(split_location("/var/lib/wh").is_err());
    }

    fn props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    /// Every value property set to its own name, so a row mapped to the wrong
    /// option, or to none, shows up by name.
    fn echoed(rows: &[(&str, &str)]) -> HashMap<String, String> {
        rows.iter()
            .map(|(from, _)| (from.to_string(), from.to_string()))
            .collect()
    }

    #[cfg(feature = "storage-s3")]
    #[test]
    fn every_s3_property_reaches_the_listing_client() {
        use opendal::Configurator;

        let mut given = echoed(S3_VALUES);
        given.extend(props(&[
            ("s3.allow-anonymous", "True"),
            ("s3.disable-ec2-metadata", "1"),
            ("s3.disable-config-load", "on"),
        ]));
        let c = opendal::services::S3Config::from_iter(s3_config("b", &given)).unwrap();
        assert_eq!(c.bucket, "b");
        assert_eq!(c.endpoint.as_deref(), Some("s3.endpoint"));
        // `client.region` wins, as it does for the reads.
        assert_eq!(c.region.as_deref(), Some("client.region"));
        assert_eq!(c.access_key_id.as_deref(), Some("s3.access-key-id"));
        assert_eq!(c.secret_access_key.as_deref(), Some("s3.secret-access-key"));
        assert_eq!(c.session_token.as_deref(), Some("s3.session-token"));
        assert_eq!(c.role_arn.as_deref(), Some("client.assume-role.arn"));
        assert_eq!(
            c.external_id.as_deref(),
            Some("client.assume-role.external-id")
        );
        assert_eq!(
            c.role_session_name.as_deref(),
            Some("client.assume-role.session-name")
        );
        assert!(c.skip_signature && c.disable_ec2_metadata && c.disable_config_load);
    }

    #[test]
    fn s3_addressing_defaults_to_virtual_hosts_as_the_reads_do() {
        let style = |given: &[(&str, &str)]| {
            s3_config("b", &props(given))["enable_virtual_host_style"].clone()
        };
        assert_eq!(style(&[]), "true");
        assert_eq!(style(&[("s3.path-style-access", "false")]), "true");
        // MinIO sets this, and the wrong polarity sends every request to a
        // hostname that does not resolve.
        assert_eq!(style(&[("s3.path-style-access", "true")]), "false");
        assert_eq!(style(&[("s3.path-style-access", "1")]), "false");
    }

    #[cfg(feature = "storage-gcs")]
    #[test]
    fn every_gcs_property_reaches_the_listing_client() {
        use opendal::Configurator;

        let parse =
            |given| opendal::services::GcsConfig::from_iter(gcs_config("b", &given)).unwrap();
        let c = parse(echoed(GCS_VALUES));
        assert_eq!(c.endpoint.as_deref(), Some("gcs.service.host"));
        assert_eq!(c.token.as_deref(), Some("gcs.oauth2.token"));
        assert_eq!(c.credential.as_deref(), Some("gcs.credentials-json"));
        assert!(!c.skip_signature);

        for given in [
            props(&[("gcs.no-auth", "")]),
            props(&[
                ("gcs.allow-anonymous", "true"),
                ("gcs.disable-vm-metadata", "true"),
                ("gcs.disable-config-load", "true"),
            ]),
        ] {
            let c = parse(given);
            assert!(c.skip_signature && c.disable_vm_metadata && c.disable_config_load);
        }
    }

    #[cfg(feature = "storage-azure")]
    #[test]
    fn every_adls_property_reaches_the_listing_client() {
        use opendal::Configurator;

        let parse = |scheme, host| {
            let config = azure_config(scheme, host, &echoed(ADLS_VALUES)).unwrap();
            opendal::services::AzdlsConfig::from_iter(config).unwrap()
        };
        let c = parse("abfss", "fs@acct.dfs.core.windows.net");
        assert_eq!(c.filesystem, "fs");
        assert_eq!(
            c.endpoint.as_deref(),
            Some("https://acct.dfs.core.windows.net")
        );
        assert_eq!(c.account_name.as_deref(), Some("adls.account-name"));
        assert_eq!(c.account_key.as_deref(), Some("adls.account-key"));
        assert_eq!(c.sas_token.as_deref(), Some("adls.sas-token"));
        assert_eq!(c.tenant_id.as_deref(), Some("adls.tenant-id"));
        assert_eq!(c.client_id.as_deref(), Some("adls.client-id"));
        assert_eq!(c.client_secret.as_deref(), Some("adls.client-secret"));
        assert_eq!(c.authority_host.as_deref(), Some("adls.authority-host"));

        // A sovereign cloud keeps its suffix, and `wasbs` lists through `dfs`.
        assert_eq!(
            parse("wasbs", "fs@acct.blob.core.chinacloudapi.cn")
                .endpoint
                .as_deref(),
            Some("https://acct.dfs.core.chinacloudapi.cn")
        );
        assert_eq!(
            parse("abfs", "fs@acct.dfs.core.windows.net")
                .endpoint
                .as_deref(),
            Some("http://acct.dfs.core.windows.net")
        );
    }

    #[test]
    fn an_azure_location_without_an_account_is_refused_by_name() {
        let error = azure_config("abfss", "fs", &HashMap::new()).unwrap_err();
        assert!(error.to_string().contains("abfss://fs"), "{error}");
    }

    #[tokio::test]
    async fn in_memory_store_lists_by_containment_not_string_prefix() {
        use futures::TryStreamExt;

        let store = InMemoryStore::new();
        store.insert("s3://b/wh/events/data/a.parquet", 10, None);
        store.insert("s3://b/wh/events_archive/b.parquet", 10, None);

        let listed: Vec<ObjectMeta> = store
            .list("s3://b/wh/events")
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].path, "s3://b/wh/events/data/a.parquet");
    }
}
