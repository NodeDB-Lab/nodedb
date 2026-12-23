// SPDX-License-Identifier: Apache-2.0

//! Document / sparse engine operations dispatched to the Data Plane.

pub mod check_facts;
pub mod declared_column;
pub mod enforcement_types;
pub mod index_owner;
pub mod index_probe;
pub mod merge_types;
pub mod ollp_edge;
pub mod op;
pub mod pending_columns;
pub mod register_spec;
pub mod resolved_mutation;
pub mod row_source;
pub mod sum_target;
pub mod text_field_set;
pub mod timeseries_schema;
pub mod types;
pub mod update_value;
pub mod valid_time;

pub use check_facts::{CheckFacts, CheckMembershipWire};
pub use declared_column::DeclaredColumn;
pub use enforcement_types::{
    RetentionDuration, RetentionUnit, StateTransitionDef, TransitionCheckDef, TransitionRule,
};
pub use index_owner::{DocIndexFence, DocIndexOwner, TOP_LEVEL_BUILD_PATH};
pub use index_probe::IndexProbe;
pub use merge_types::{MergeActionOp, MergeClauseKind as MergeClauseKindOp, MergeClauseOp};
pub use ollp_edge::OllpPredictedEdge;
pub use op::DocumentOp;
pub use pending_columns::PendingColumns;
pub use register_spec::DocumentRegisterSpec;
pub use resolved_mutation::{DocumentResolveOutcome, DocumentResolvedMutation};
pub use row_source::{DocumentPageSource, QuerySource, RowSource};
pub use sum_target::{RedoSumTargets, ResolvedSumTarget, SumTargetKey, resolved_sum_surrogate};
pub use text_field_set::TextFieldSet;
pub use timeseries_schema::TimeseriesSchema;
pub use types::{
    BalancedDef, CheckConstraintWire, EnforcementOptions, GeneratedColumnSpec,
    MaterializedSumBinding, PeriodLockConfig, RegisteredIndex, RegisteredIndexState,
    ReturningColumns, ReturningItem, ReturningSpec, StorageConversion, StorageMode,
};
pub use update_value::UpdateValue;
pub use valid_time::{
    EmptyValidTime, UpsertValidTime, ValidTimeBounds, ValidTimeChange, ValidTimeRowMissing,
    row_valid_time,
};
