//! Upstream's transactions, delivered through Bergman's own commit path.
//!
//! [`iceberg::transaction::Transaction`] commits to any [`Catalog`] and takes
//! two things from it: the table as it stands, and the delivery of
//! `(requirements, updates)`. [`Through`] is a catalog of exactly those two. An
//! upstream action therefore decides *what* changes, while the commit goes out
//! as every other one does — with the run's id, an answer that was lost looked
//! up, and a conflict that is recognised — and the caller learns which table the
//! action worked on and what it sent, which `Transaction` keeps to itself.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use iceberg::table::Table;
use iceberg::transaction::Transaction;
use iceberg::{
    Catalog, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
    TableUpdate,
};

use crate::error::{Error, Result};
use crate::ops::OpEnv;

/// What a transaction did.
#[derive(Debug)]
pub(crate) struct Delivered {
    /// The table its actions were computed from.
    pub base: Table,
    /// What it changed. Empty when there was nothing to change, in which case
    /// nothing was committed either.
    pub updates: Vec<TableUpdate>,
}

/// Commit an upstream transaction once.
///
/// A lost race is [`Error::CommitConflict`], for the caller to rebuild on.
pub(crate) async fn deliver(env: &OpEnv<'_>, transaction: Transaction) -> Result<Delivered> {
    let through = Through {
        env,
        seen: Mutex::default(),
    };
    let outcome = transaction.commit(&through).await;
    let seen = through
        .seen
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    match (outcome, seen) {
        // Ours, as it was before it had to pass through upstream's error type.
        (
            _,
            Seen {
                error: Some(error), ..
            },
        ) => Err(error),
        (Err(error), _) => Err(error.into()),
        (
            Ok(_),
            Seen {
                base: Some(base),
                updates,
                ..
            },
        ) => Ok(Delivered { base, updates }),
        // A transaction without actions asks the catalog nothing.
        (Ok(base), _) => Ok(Delivered {
            base,
            updates: Vec::new(),
        }),
    }
}

#[derive(Default)]
struct Seen {
    base: Option<Table>,
    updates: Vec<TableUpdate>,
    error: Option<Error>,
}

struct Through<'a> {
    env: &'a OpEnv<'a>,
    seen: Mutex<Seen>,
}

impl std::fmt::Debug for Through<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Through")
            .field("table", self.env.ident)
            .finish_non_exhaustive()
    }
}

impl Through<'_> {
    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep our error and hand upstream one it will not retry: retrying is the
    /// caller's, against a table it has loaded again.
    fn stop(&self, error: Error) -> iceberg::Error {
        let passed_on = iceberg::Error::new(ErrorKind::Unexpected, error.to_string());
        self.seen().error = Some(error);
        passed_on
    }
}

fn not_offered<T>() -> iceberg::Result<T> {
    Err(iceberg::Error::new(
        ErrorKind::FeatureUnsupported,
        "a transaction only loads and commits its table",
    ))
}

#[async_trait]
impl Catalog for Through<'_> {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let table = self
            .env
            .loader
            .reload(ident)
            .await
            .map_err(|e| self.stop(e))?;
        self.seen().base = Some(table.clone());
        Ok(table)
    }

    async fn update_table(&self, mut commit: TableCommit) -> iceberg::Result<Table> {
        let updates = commit.take_updates();
        // Upstream sends a commit that changes nothing. A catalog answers it
        // with a new `metadata.json` and, if it emits events, with an event —
        // which is what starts a daemon's next cycle.
        if !updates.is_empty() {
            crate::ops::commit(
                self.env.committer,
                self.env.loader,
                self.env.ident,
                commit.take_requirements(),
                updates.clone(),
                self.env.ctx,
            )
            .await
            .map_err(|e| self.stop(e))?;
        }
        let mut seen = self.seen();
        seen.updates = updates;
        // Upstream only passes this on, and `deliver` reads `seen` instead.
        seen.base.clone().ok_or_else(|| {
            iceberg::Error::new(ErrorKind::Unexpected, "committed a table never loaded")
        })
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        not_offered()
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        not_offered()
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        not_offered()
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        not_offered()
    }
    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        not_offered()
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        not_offered()
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        not_offered()
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> iceberg::Result<Table> {
        not_offered()
    }
    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        not_offered()
    }
    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        not_offered()
    }
    async fn table_exists(&self, _: &TableIdent) -> iceberg::Result<bool> {
        not_offered()
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        not_offered()
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        not_offered()
    }
}
