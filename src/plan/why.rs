//! Why each operation is, or is not, planned for one table.
//!
//! Produced by the same evaluation [`plan_table`](super::plan_table) builds its
//! operations from, so an answer here cannot disagree with the plan.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::plan::{OperationKind, UneventfulReason};
use crate::policy::{Provenance, TableRef};
use crate::util::{human_bytes, human_duration, human_ratio};

/// What maintenance makes of one table, operation by operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableWhy {
    /// Which table.
    pub table: TableRef,
    /// The rule that selected it, if one did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_rule: Option<String>,
    /// Why the policy leaves the table alone altogether, if it does. Then there
    /// are no [`Self::operations`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_maintained: Option<UneventfulReason>,
    /// One entry per operation, in the order they run.
    pub operations: Vec<Explanation>,
    /// What else would stop a run from acting now: a closed maintenance
    /// window, a byte budget other tables share.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// One operation's verdict, and what it rests on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Explanation {
    /// Which operation.
    pub kind: OperationKind,
    /// What was decided.
    #[serde(flatten)]
    pub verdict: Verdict,
    /// The partition the evidence describes: the one that triggered, or came
    /// closest. Absent where the operation covers the whole table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// The measurements compared, each with the setting it was held against.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<Evidence>,
}

/// What was decided about one operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "kebab-case")]
pub enum Verdict {
    /// The next run does it.
    Planned {
        /// The reason the plan carries.
        reason: String,
    },
    /// A trigger may fire, and the operation still cannot run on this table.
    Refused {
        /// Why.
        reason: String,
    },
    /// The policy turns it off.
    Disabled {
        /// The setting that does.
        setting: String,
        /// The layer that set it.
        from: Provenance,
    },
    /// Due, and waiting for time to pass.
    Waiting {
        /// What for.
        reason: String,
    },
    /// Nothing crossed a threshold.
    NotTriggered {
        /// What was looked at.
        reason: String,
    },
}

impl Verdict {
    /// The verdict's name, as output spells it.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Planned { .. } => "planned",
            Self::Refused { .. } => "refused",
            Self::Disabled { .. } => "disabled",
            Self::Waiting { .. } => "waiting",
            Self::NotTriggered { .. } => "not triggered",
        }
    }
}

/// One measurement against one setting.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Evidence {
    /// What was measured.
    pub what: String,
    /// What it came to.
    pub measured: Measure,
    /// What it has to reach.
    pub needed: Measure,
    /// Whether it did.
    pub met: bool,
    /// The setting that says so, as `bergman.toml` spells it.
    pub setting: String,
    /// The layer the setting's value came from.
    pub from: Provenance,
}

/// A number with its unit.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "unit", content = "value", rename_all = "kebab-case")]
pub enum Measure {
    /// How many.
    Count(u64),
    /// A fraction of one.
    Ratio(f64),
    /// A size.
    Bytes(u64),
    /// An age.
    Seconds(u64),
}

impl Measure {
    pub(super) fn age(d: Duration) -> Self {
        Self::Seconds(d.as_secs())
    }
}

impl fmt::Display for Measure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Count(n) => write!(f, "{n}"),
            Self::Ratio(r) => f.write_str(&human_ratio(*r)),
            Self::Bytes(b) => f.write_str(&human_bytes(*b)),
            Self::Seconds(s) => f.write_str(&human_duration(Duration::from_secs(*s))),
        }
    }
}
