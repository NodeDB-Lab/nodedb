// SPDX-License-Identifier: BUSL-1.1

//! Typed DDL arms for `StreamViewStmt`: change streams, consumer groups,
//! materialized views, and continuous aggregates.

use nodedb_sql::ddl_ast::statement::{NodedbStatement, StreamViewStmt};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::{parse_ident_token, parse_stream_ident_token};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::change_stream;
use super::super::consumer_group;
use super::super::continuous_agg;
use super::super::materialized_view;

pub(super) async fn try_typed(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
    stmt: &NodedbStatement,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    match stmt {
        NodedbStatement::StreamView(StreamViewStmt::CreateChangeStream {
            name,
            collection,
            with_clause_raw,
            if_not_exists,
        }) => Some(
            change_stream::create_change_stream(
                state,
                identity,
                database_id,
                name,
                collection,
                with_clause_raw,
                *if_not_exists,
            )
            .await,
        ),

        NodedbStatement::StreamView(StreamViewStmt::AlterChangeStream { name, action }) => Some(
            change_stream::alter_change_stream(state, identity, name, action),
        ),

        NodedbStatement::StreamView(StreamViewStmt::DropChangeStream { name, if_exists }) => {
            // IF EXISTS short-circuit: a DROP of a
            // non-existing change stream returns the tag before the token
            // handler runs. The `if_exists: false` case and the existing-stream
            // case fall through to `drop_change_stream`, which re-derives the
            // name / IF EXISTS from `parts`.
            if *if_exists
                && !change_stream::change_stream_exists(state, identity, database_id, name)
            {
                return Some(Ok(vec![DdlResult::Status {
                    command: "DROP CHANGE STREAM".to_string(),
                    rows_affected: None,
                }]));
            }
            Some(
                change_stream::drop_change_stream(state, identity, database_id, name, *if_exists)
                    .await,
            )
        }

        NodedbStatement::StreamView(StreamViewStmt::CreateConsumerGroup {
            group_name,
            stream_name,
            if_not_exists,
        }) => Some(
            consumer_group::create_consumer_group(
                state,
                identity,
                database_id,
                group_name,
                stream_name,
                *if_not_exists,
            )
            .await,
        ),

        NodedbStatement::StreamView(StreamViewStmt::DropConsumerGroup {
            name,
            stream,
            if_exists,
        }) => {
            // IF EXISTS short-circuit: a DROP of a
            // non-existing consumer group returns the tag before the token
            // handler runs. The `if_exists: false` case and the existing-group
            // case fall through to `drop_consumer_group`, which re-derives the
            // name / stream from `parts`. The guard checks the in-memory group registry for the
            // identity tenant using the parsed name / stream verbatim, with this
            // block's own CREATE and DROP counted.
            let tid = identity.tenant_id.as_u64();
            let requested_stream = match parse_stream_ident_token(stream) {
                Ok(requested_stream) => requested_stream,
                Err(error) => return Some(Err(error)),
            };
            let group = match parse_ident_token(name) {
                Ok(group) => group,
                Err(error) => return Some(Err(error)),
            };
            let stream = consumer_group::identity::canonical_stream_name(
                state,
                database_id,
                tid,
                &requested_stream,
            );
            if *if_exists
                && !crate::control::catalog_overlay::exists_in_block(
                    &crate::control::catalog_entry::incarnation::RowKey::ConsumerGroup(
                        database_id.as_u64(),
                        tid,
                        &stream,
                        &group,
                    ),
                    state
                        .group_registry
                        .get(database_id, tid, &stream, &group)
                        .is_some(),
                )
            {
                return Some(Ok(vec![DdlResult::Status {
                    command: "DROP CONSUMER GROUP".to_string(),
                    rows_affected: None,
                }]));
            }
            Some(
                consumer_group::drop_consumer_group(
                    state,
                    identity,
                    database_id,
                    &group,
                    &requested_stream,
                )
                .await,
            )
        }

        NodedbStatement::StreamView(StreamViewStmt::CreateMaterializedView {
            name,
            source,
            query_sql,
            refresh_mode,
            if_not_exists,
        }) => Some(
            materialized_view::create_materialized_view(
                state,
                identity,
                database_id,
                name,
                source,
                query_sql,
                refresh_mode,
                *if_not_exists,
            )
            .await,
        ),

        NodedbStatement::StreamView(StreamViewStmt::DropMaterializedView { name, if_exists }) => {
            Some(
                materialized_view::drop_materialized_view(
                    state,
                    identity,
                    database_id,
                    name,
                    *if_exists,
                )
                .await,
            )
        }

        NodedbStatement::StreamView(StreamViewStmt::CreateContinuousAggregate {
            name,
            source,
            bucket_raw,
            aggregate_exprs_raw,
            group_by,
            with_clause_raw,
            if_not_exists,
        }) => Some(
            continuous_agg::create_continuous_aggregate(
                state,
                identity,
                &continuous_agg::CreateContinuousAggregateRequest {
                    name,
                    source,
                    bucket_raw,
                    aggregate_exprs_raw,
                    group_by,
                    with_clause_raw,
                    if_not_exists: *if_not_exists,
                    database_id,
                },
            )
            .await,
        ),

        NodedbStatement::StreamView(StreamViewStmt::DropContinuousAggregate {
            name,
            if_exists,
        }) => {
            // IF EXISTS short-circuit: a DROP of a
            // non-existing continuous aggregate returns the tag before the token
            // handler runs. The existence check reads the in-memory registry
            // (`mv_registry`) for the identity tenant. The `if_exists: false`
            // case and the existing-aggregate case fall through to
            // `drop_continuous_aggregate`, which re-derives the name from
            // `parts[3]`.
            if *if_exists {
                match continuous_agg::continuous_aggregate_exists(
                    state,
                    identity,
                    database_id,
                    name,
                ) {
                    Ok(true) => {}
                    Ok(false) => {
                        return Some(Ok(vec![DdlResult::Status {
                            command: "DROP CONTINUOUS AGGREGATE".to_string(),
                            rows_affected: None,
                        }]));
                    }
                    Err(e) => return Some(Err(e)),
                }
            }
            let parts: Vec<&str> = sql.split_whitespace().collect();
            Some(
                continuous_agg::drop_continuous_aggregate(state, identity, database_id, &parts)
                    .await,
            )
        }

        NodedbStatement::StreamView(StreamViewStmt::RefreshContinuousAggregate { name }) => Some(
            continuous_agg::refresh_continuous_aggregate(state, identity, database_id, name).await,
        ),

        _ => None,
    }
}
