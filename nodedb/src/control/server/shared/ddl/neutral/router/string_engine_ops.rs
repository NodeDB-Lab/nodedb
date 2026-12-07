// SPDX-License-Identifier: BUSL-1.1

//! String-recognized engine-ops DDL arms: weighted pick, rate gates, transfers,
//! sorted-index / atomic KV functions, timeseries, last-value cache,
//! materialized views, continuous aggregates, convert, retention policies, DSL
//! index extensions, CRDT ops, chunk-text / show-changes / estimate-count,
//! field definitions, and explain tiers.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::chunk_text;
use super::super::continuous_agg;
use super::super::convert;
use super::super::crdt_ops;
use super::super::dsl;
use super::super::estimate_count;
use super::super::explain_tiers;
use super::super::field_def;
use super::super::kv_atomic;
use super::super::kv_sorted_index;
use super::super::last_value;
use super::super::materialized_view;
use super::super::rate_gate;
use super::super::retention_policy;
use super::super::show_changes;
use super::super::spatial;
use super::super::timeseries;
use super::super::transfer;
use super::super::weighted_pick;
use super::helpers::{extract_last_value_args, extract_last_values_arg};
use super::read_only::{engine_ops_prefix_write, read_only_ddl_error};
use super::route_tokens::{RouteTokens, mentions};
use super::sync_wait::{confirmed, confirmed_unless_staged};

#[derive(Clone, Copy)]
enum Arm {
    WeightedPick,
    RateCheck,
    RateRemaining,
    RateReset,
    Transfer,
    TransferItem,
    CreateSortedIndex,
    DropSortedIndex,
    Rank,
    TopK,
    SortedCount,
    SortedRange,
    KvIncr,
    KvDecr,
    KvIncrFloat,
    KvCas,
    KvGetSet,
    CreateTimeseries,
    AlterTimeseries,
    RewritePartitions,
    LastValues,
    LastValue,
    RefreshMaterializedView,
    ShowMaterializedViews,
    ShowContinuousAggregates,
    ConvertCollection,
    ShowRetentionPolicies,
    SearchFusion,
    CreateVectorIndex,
    CreateFulltextIndex,
    CreateSearchIndex,
    CreateSparseIndex,
    CreateSpatialIndex,
    CrdtMerge,
    CrdtState,
    CrdtApply,
    ChunkText,
    ShowChanges,
    EstimateCount,
    DefineField,
    DefineEvent,
    RemoveEvent,
    ExplainTiers,
}

fn classify(sql: &str, upper: &str) -> Option<Arm> {
    if upper.starts_with("SELECT * FROM WEIGHTED_PICK(")
        || upper.starts_with("SELECT * FROM WEIGHTED_PICK (")
    {
        return Some(Arm::WeightedPick);
    }
    if upper.starts_with("SELECT RATE_CHECK(") || upper.starts_with("SELECT RATE_CHECK (") {
        return Some(Arm::RateCheck);
    }
    if upper.starts_with("SELECT RATE_REMAINING(") || upper.starts_with("SELECT RATE_REMAINING (") {
        return Some(Arm::RateRemaining);
    }
    if upper.starts_with("SELECT RATE_RESET(") || upper.starts_with("SELECT RATE_RESET (") {
        return Some(Arm::RateReset);
    }
    if upper.starts_with("SELECT TRANSFER(") || upper.starts_with("SELECT TRANSFER (") {
        return Some(Arm::Transfer);
    }
    if upper.starts_with("SELECT TRANSFER_ITEM(") || upper.starts_with("SELECT TRANSFER_ITEM (") {
        return Some(Arm::TransferItem);
    }
    if upper.starts_with("CREATE SORTED INDEX ") {
        return Some(Arm::CreateSortedIndex);
    }
    if upper.starts_with("DROP SORTED INDEX ") {
        return Some(Arm::DropSortedIndex);
    }
    if upper.starts_with("SELECT RANK(") || upper.starts_with("SELECT RANK (") {
        return Some(Arm::Rank);
    }
    if is_sorted_index_topk(sql) {
        return Some(Arm::TopK);
    }
    if upper.starts_with("SELECT SORTED_COUNT(") || upper.starts_with("SELECT SORTED_COUNT (") {
        return Some(Arm::SortedCount);
    }
    if is_sorted_index_range(sql) {
        return Some(Arm::SortedRange);
    }
    if upper.starts_with("SELECT KV_INCR(") || upper.starts_with("SELECT KV_INCR (") {
        return Some(Arm::KvIncr);
    }
    if upper.starts_with("SELECT KV_DECR(") || upper.starts_with("SELECT KV_DECR (") {
        return Some(Arm::KvDecr);
    }
    if upper.starts_with("SELECT KV_INCR_FLOAT(") || upper.starts_with("SELECT KV_INCR_FLOAT (") {
        return Some(Arm::KvIncrFloat);
    }
    if upper.starts_with("SELECT KV_CAS(") || upper.starts_with("SELECT KV_CAS (") {
        return Some(Arm::KvCas);
    }
    if upper.starts_with("SELECT KV_GETSET(") || upper.starts_with("SELECT KV_GETSET (") {
        return Some(Arm::KvGetSet);
    }
    if upper.starts_with("CREATE TIMESERIES ") {
        return Some(Arm::CreateTimeseries);
    }
    if upper.starts_with("ALTER TIMESERIES ") {
        return Some(Arm::AlterTimeseries);
    }
    if upper.starts_with("REWRITE PARTITIONS ") {
        return Some(Arm::RewritePartitions);
    }
    if upper.starts_with("SELECT LAST_VALUES(") && extract_last_values_arg(sql).is_some() {
        return Some(Arm::LastValues);
    }
    if upper.starts_with("SELECT LAST_VALUE(")
        && !upper.starts_with("SELECT LAST_VALUES(")
        && extract_last_value_args(sql).is_some()
    {
        return Some(Arm::LastValue);
    }
    if upper.starts_with("REFRESH MATERIALIZED VIEW") {
        return Some(Arm::RefreshMaterializedView);
    }
    if upper.starts_with("SHOW MATERIALIZED VIEW") {
        return Some(Arm::ShowMaterializedViews);
    }
    if upper.starts_with("SHOW CONTINUOUS AGGREGATE") {
        return Some(Arm::ShowContinuousAggregates);
    }
    if is_convert_collection(sql) {
        return Some(Arm::ConvertCollection);
    }
    if upper.starts_with("SHOW RETENTION POLIC") {
        return Some(Arm::ShowRetentionPolicies);
    }
    if upper.starts_with("SEARCH ") && nodedb_sql::ddl_ast::parse_search_using_fusion(sql).is_some()
    {
        return Some(Arm::SearchFusion);
    }
    if upper.starts_with("CREATE VECTOR INDEX ") {
        return Some(Arm::CreateVectorIndex);
    }
    if upper.starts_with("CREATE FULLTEXT INDEX ") {
        return Some(Arm::CreateFulltextIndex);
    }
    if upper.starts_with("CREATE SEARCH INDEX ") {
        return Some(Arm::CreateSearchIndex);
    }
    if upper.starts_with("CREATE SPARSE INDEX ") {
        return Some(Arm::CreateSparseIndex);
    }
    if upper.starts_with("CREATE SPATIAL INDEX ") {
        return Some(Arm::CreateSpatialIndex);
    }
    if upper.starts_with("CRDT MERGE ") {
        return Some(Arm::CrdtMerge);
    }
    if upper.starts_with("SELECT CRDT_STATE(") || upper.starts_with("SELECT CRDT_STATE (") {
        return Some(Arm::CrdtState);
    }
    if upper.starts_with("SELECT CRDT_APPLY(") || upper.starts_with("SELECT CRDT_APPLY (") {
        return Some(Arm::CrdtApply);
    }
    if upper.starts_with("SELECT * FROM NDB_CHUNK_TEXT(")
        || upper.starts_with("SELECT * FROM NDB_CHUNK_TEXT (")
    {
        return Some(Arm::ChunkText);
    }
    if upper.starts_with("SHOW CHANGES ") {
        return Some(Arm::ShowChanges);
    }
    if upper.starts_with("SELECT ESTIMATE_COUNT(") || upper.starts_with("SELECT ESTIMATE_COUNT (") {
        return Some(Arm::EstimateCount);
    }
    if upper.starts_with("DEFINE FIELD ") {
        return Some(Arm::DefineField);
    }
    if upper.starts_with("DEFINE EVENT ") {
        return Some(Arm::DefineEvent);
    }
    if upper.starts_with("REMOVE EVENT ") {
        return Some(Arm::RemoveEvent);
    }
    if upper.starts_with("EXPLAIN TIERS ") {
        return Some(Arm::ExplainTiers);
    }
    None
}

pub(super) fn recognizes(sql: &str, upper: &str) -> bool {
    classify(sql, upper).is_some()
}

pub(super) async fn try_string(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    upper: &str,
    database_id: DatabaseId,
    txn_ctx: &DmlTxnCtx<'_>,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    if read_only && let Some(cmd) = engine_ops_prefix_write(upper) {
        return Some(Err(read_only_ddl_error(cmd)));
    }
    // Streaming materialized view read (`SELECT * FROM <streaming_mv>`).
    if upper.starts_with("SELECT * FROM ")
        && let Some(res) =
            materialized_view::try_query_streaming_mv(state, identity, database_id, sql)
    {
        return Some(res);
    }
    let arm = classify(sql, upper)?;
    Some(match arm {
        Arm::WeightedPick => weighted_pick::weighted_pick(state, identity, database_id, sql).await,
        Arm::RateCheck => {
            if crdt_apply_forbidden_in_transaction(txn_ctx) {
                return Some(Err(DdlError::new(
                    "25001",
                    "RATE_CHECK cannot run inside a transaction block",
                )));
            }
            rate_gate::rate_check(state, identity, sql).await
        }
        Arm::RateRemaining => rate_gate::rate_remaining(state, identity, sql).await,
        Arm::RateReset => {
            if crdt_apply_forbidden_in_transaction(txn_ctx) {
                return Some(Err(DdlError::new(
                    "25001",
                    "RATE_RESET cannot run inside a transaction block",
                )));
            }
            rate_gate::rate_reset(state, identity, sql).await
        }
        Arm::Transfer => {
            let result = transfer::transfer(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::TransferItem => {
            let result = transfer::transfer_item(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::CreateSortedIndex => {
            kv_sorted_index::create_sorted_index(state, identity, database_id, sql).await
        }
        Arm::DropSortedIndex => {
            kv_sorted_index::drop_sorted_index(state, identity, database_id, sql).await
        }
        Arm::Rank => kv_sorted_index::select_rank(state, identity, database_id, sql, txn_ctx).await,
        Arm::TopK => kv_sorted_index::select_topk(state, identity, database_id, sql, txn_ctx).await,
        Arm::SortedCount => {
            kv_sorted_index::select_sorted_count(state, identity, database_id, sql, txn_ctx).await
        }
        Arm::SortedRange => {
            kv_sorted_index::select_range(state, identity, database_id, sql, txn_ctx).await
        }
        Arm::KvIncr => {
            let result =
                kv_atomic::kv_incr(state, identity, database_id, sql, false, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::KvDecr => {
            let result = kv_atomic::kv_incr(state, identity, database_id, sql, true, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::KvIncrFloat => {
            let result = kv_atomic::kv_incr_float(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::KvCas => {
            let result = kv_atomic::kv_cas(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::KvGetSet => {
            let result = kv_atomic::kv_getset(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::CreateTimeseries => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            timeseries::create_timeseries(state, identity, &parts, database_id).await
        }
        Arm::AlterTimeseries => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            timeseries::alter_timeseries(state, identity, database_id, &parts).await
        }
        Arm::RewritePartitions => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            timeseries::rewrite_partitions(state, identity, database_id, &parts).await
        }
        Arm::LastValues => {
            let collection = extract_last_values_arg(sql)?;
            last_value::query_last_values(state, identity, database_id, &collection, txn_ctx).await
        }
        Arm::LastValue => {
            let (collection, series_id) = extract_last_value_args(sql)?;
            last_value::query_last_value(
                state,
                identity,
                database_id,
                &collection,
                series_id,
                txn_ctx,
            )
            .await
        }
        Arm::RefreshMaterializedView => {
            materialized_view::refresh_materialized_view(state, identity, database_id, sql).await
        }
        Arm::ShowMaterializedViews => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            materialized_view::show_materialized_views(state, identity, database_id, &parts)
        }
        Arm::ShowContinuousAggregates => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            continuous_agg::show_continuous_aggregates(state, identity, database_id, &parts).await
        }
        Arm::ConvertCollection => {
            if read_only {
                return Some(Err(read_only_ddl_error("CONVERT COLLECTION")));
            }
            convert::convert_collection(state, identity, database_id, sql).await
        }
        Arm::ShowRetentionPolicies => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            retention_policy::show_retention_policy(state, identity, database_id, &parts)
        }
        Arm::SearchFusion => match nodedb_sql::ddl_ast::parse_search_using_fusion(sql)? {
            Ok((collection, params)) => {
                dsl::search_fusion(state, identity, database_id, collection, params, txn_ctx).await
            }
            Err(e) => Err(DdlError::from_sql_error(e, identity.tenant_id)),
        },
        Arm::CreateVectorIndex => dsl::create_vector_index(state, identity, database_id, sql).await,
        Arm::CreateFulltextIndex => {
            dsl::create_fulltext_index(state, identity, database_id, sql).await
        }
        Arm::CreateSearchIndex => dsl::create_search_index(state, identity, database_id, sql).await,
        Arm::CreateSparseIndex => dsl::create_sparse_index(state, identity, database_id, sql).await,
        Arm::CreateSpatialIndex => {
            spatial::create_spatial_index(state, identity, database_id, sql).await
        }
        Arm::CrdtMerge => {
            if crdt_apply_forbidden_in_transaction(txn_ctx) {
                return Some(Err(crdt_transaction_error()));
            }
            if read_only {
                return Some(Err(read_only_ddl_error("CRDT MERGE")));
            }
            let parts: Vec<&str> = sql.split_whitespace().collect();
            let result = dsl::crdt_merge(state, identity, database_id, &parts).await;
            confirmed(state, database_id, result).await
        }
        Arm::CrdtState => crdt_ops::crdt_state(state, identity, database_id, sql).await,
        Arm::CrdtApply => {
            if crdt_apply_forbidden_in_transaction(txn_ctx) {
                return Some(Err(crdt_transaction_error()));
            }
            if read_only {
                return Some(Err(read_only_ddl_error("crdt_apply()")));
            }
            let result = crdt_ops::crdt_apply(state, identity, database_id, sql).await;
            confirmed(state, database_id, result).await
        }
        Arm::ChunkText => chunk_text::execute_chunk_text(sql),
        Arm::ShowChanges => show_changes::show_changes(state, identity, database_id, sql).await,
        Arm::EstimateCount => {
            estimate_count::estimate_count(state, identity, database_id, sql).await
        }
        Arm::DefineField => field_def::define_field(state, identity, database_id, sql).await,
        Arm::DefineEvent => field_def::define_event(state, identity, database_id, sql).await,
        Arm::RemoveEvent => field_def::remove_event(state, identity, database_id, sql).await,
        Arm::ExplainTiers => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            explain_tiers::explain_tiers(state, identity, database_id, &parts)
        }
    })
}

fn crdt_apply_forbidden_in_transaction(txn_ctx: &DmlTxnCtx<'_>) -> bool {
    txn_ctx.sessions.transaction_state(txn_ctx.session_id)
        != crate::control::server::shared::session::TransactionState::Idle
}

fn crdt_transaction_error() -> DdlError {
    DdlError::from_error(&crate::Error::CrdtApplyForbiddenInTransaction)
}

/// `SELECT <cols> FROM TOPK(<index>, <k>)` or `SELECT TOPK(<index>, <k>)`.
pub(super) fn is_sorted_index_topk(sql: &str) -> bool {
    if !mentions(sql, "TOPK") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["SELECT", "TOPK", "("]) || is_select_from_tvf(&tokens, "TOPK")
}

/// `SELECT <cols> FROM RANGE(<index>, <min>, <max>)`, the sorted-index range read.
/// A top-level `BETWEEN` marks a standard SQL range instead.
pub(super) fn is_sorted_index_range(sql: &str) -> bool {
    if !mentions(sql, "RANGE") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    is_select_from_tvf(&tokens, "RANGE") && !tokens.has_word_from(0, "BETWEEN")
}

fn is_select_from_tvf(tokens: &RouteTokens, fn_name: &str) -> bool {
    if !tokens.leads_with(&["SELECT"]) {
        return false;
    }
    let Some(from_idx) = tokens.top_level_word_from(1, "FROM") else {
        return false;
    };
    tokens.phrase_at(from_idx + 1, &[fn_name, "("])
}

/// `CONVERT COLLECTION <name> TO <target>`, or `CONVERT <name> TO <target>`,
/// which the handler refuses for its missing `COLLECTION` keyword.
fn is_convert_collection(sql: &str) -> bool {
    if !mentions(sql, "CONVERT") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["CONVERT", "COLLECTION"])
        || (tokens.leads_with(&["CONVERT"]) && tokens.phrase_at(tokens.skip_name(1), &["TO"]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::shared::session::{SessionId, SessionStore};

    #[test]
    fn sorted_index_range_is_routed_on_its_leading_words() {
        assert!(is_sorted_index_range(
            "SELECT * FROM RANGE('scores', 10, 20)"
        ));
        assert!(is_sorted_index_range(
            "select * from range ('scores', 10, 20)"
        ));
        // `BETWEEN` inside a literal argument is data.
        assert!(is_sorted_index_range(
            "SELECT * FROM RANGE('between_scores', 10, 20)"
        ));
        assert!(!is_sorted_index_range(
            "SELECT * FROM RANGE(1, 9) WHERE x BETWEEN 2 AND 3"
        ));
        assert!(!is_sorted_index_range("SELECT * FROM ranges"));
    }

    #[test]
    fn convert_is_routed_on_its_leading_words() {
        assert!(is_convert_collection(
            "CONVERT COLLECTION events TO document_strict"
        ));
        assert!(is_convert_collection("CONVERT events TO kv"));
        // `TO` inside a literal is data.
        assert!(!is_convert_collection("CONVERT 'a TO b'"));
    }

    #[test]
    fn crdt_apply_and_merge_are_forbidden_in_active_or_failed_transactions() {
        let sessions = SessionStore::new();
        let addr = "127.0.0.1:5399".parse().expect("test address");
        sessions.ensure_session(addr);
        let ctx = DmlTxnCtx {
            sessions: &sessions,
            session_id: SessionId::from(&addr),
        };
        assert!(!crdt_apply_forbidden_in_transaction(&ctx));

        sessions.begin(addr).expect("begin");
        assert!(crdt_apply_forbidden_in_transaction(&ctx));
        sessions.fail_transaction(addr);
        assert!(crdt_apply_forbidden_in_transaction(&ctx));

        let error = crdt_transaction_error();
        assert_eq!(error.sqlstate, "25001");
        assert_eq!(
            error.code,
            nodedb_types::error::ErrorCode::ACTIVE_SQL_TRANSACTION
        );
        assert_eq!(
            error.message,
            crate::Error::CrdtApplyForbiddenInTransaction.to_string()
        );
    }
}
