// SPDX-License-Identifier: BUSL-1.1

//! Edge-property work for one traversal hop: the `EDGE WHERE` predicate and
//! the property object a `GRAPH TRAVERSE` row carries.
//!
//! Both read the crossed edge's property map at the hop's cut on the core
//! that holds the edge. A live hop reads the current map through one read
//! transaction per hop. A historical hop resolves each edge's version at
//! its cut. A dual-homed edge is
//! stored in full on both homes, so either direction reads it locally. An
//! edge the hop's transaction staged a put of uses the staged map instead.

use std::borrow::Cow;

use nodedb_physical::physical_plan::GraphReadScope;
use nodedb_types::filter::MetadataFilter;
use nodedb_types::graph::Direction;
use nodedb_types::{DatabaseId, TenantId};

use crate::engine::graph::edge_store::{EdgePropertyReader, EdgeRef, EdgeStore};

/// What one hop does with each crossed edge's properties, and the read
/// transaction it reads them under. The read transaction opens on the first
/// crossed edge whose properties come from the store.
pub(in crate::data::executor) struct HopEdgeProperties<'a> {
    filters: &'a [MetadataFilter],
    with_properties: bool,
    store: &'a EdgeStore,
    reader: Option<EdgePropertyReader>,
    database: DatabaseId,
    tenant: TenantId,
    collection: &'a str,
    read_scope: GraphReadScope,
}

/// The verdict on one crossed edge.
pub(in crate::data::executor) enum EdgeCrossing {
    /// The predicate rejects the edge: the hop drops its row.
    Rejected,
    /// The row stays. Carries the edge's stored property image when the hop
    /// returns properties: a well-formed object, or empty bytes for `{}`.
    Admitted(Option<Vec<u8>>),
}

/// The scope a hop reads edge properties in.
pub(in crate::data::executor) struct HopPropertyScope<'a> {
    pub database: DatabaseId,
    pub tenant: TenantId,
    /// Collection that keys each edge's properties, or `None` for a
    /// label-only hop.
    pub collection: Option<&'a str>,
    /// AND-ed predicate. Empty admits every edge.
    pub filters: &'a [MetadataFilter],
    /// Each admitted row carries the edge's property object.
    pub with_properties: bool,
    /// The cut the properties are read at.
    pub read_scope: GraphReadScope,
}

impl<'a> HopEdgeProperties<'a> {
    /// `Ok(None)` when the hop neither filters nor returns properties.
    /// Either needs the collection that keys each edge's properties.
    pub(in crate::data::executor) fn open(
        store: &'a EdgeStore,
        scope: HopPropertyScope<'a>,
    ) -> crate::Result<Option<Self>> {
        let HopPropertyScope {
            database,
            tenant,
            collection,
            filters,
            with_properties,
            read_scope,
        } = scope;
        if filters.is_empty() && !with_properties {
            return Ok(None);
        }
        let Some(collection) = collection else {
            return Err(crate::Error::BadRequest {
                detail: "an edge property predicate or edge properties need a collection \
                         scope: name the collection"
                    .into(),
            });
        };
        Ok(Some(Self {
            filters,
            with_properties,
            store,
            reader: None,
            database,
            tenant,
            collection,
            read_scope,
        }))
    }

    /// Decide the physical edge `(src, label, dst, edge_id)`. `staged` is the
    /// property map of a put the hop's transaction staged for this edge, and is
    /// used in place of the stored map. An edge with no live version or no
    /// properties evaluates as an empty object.
    pub(in crate::data::executor) fn cross(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        staged: Option<&[u8]>,
    ) -> crate::Result<EdgeCrossing> {
        let properties: Cow<'_, [u8]> = match staged {
            Some(bytes) => Cow::Borrowed(bytes),
            None => Cow::Owned(self.stored(src, label, dst, edge_id)?),
        };
        let admitted = nodedb_query::metadata_filter::matches_all_msgpack(
            &properties,
            self.filters,
        )
        .map_err(|e| crate::Error::Codec {
            detail: format!("edge ({src})-[{label}]->({dst}) properties do not decode: {e}"),
        })?;
        if !admitted {
            return Ok(EdgeCrossing::Rejected);
        }
        if !self.with_properties {
            return Ok(EdgeCrossing::Admitted(None));
        }
        Ok(EdgeCrossing::Admitted(Some(property_image(
            properties, src, label, dst,
        )?)))
    }

    /// The stored property map of `(src, label, dst, edge_id)` at the hop's
    /// cut, empty when the edge has no version there. A live hop opens its read
    /// transaction on first use.
    fn stored(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
    ) -> crate::Result<Vec<u8>> {
        let edge = EdgeRef::new(self.database, self.tenant, self.collection, src, label, dst)
            .with_id(edge_id);
        if !self.read_scope.is_live() {
            let cutoff =
                self.read_scope
                    .cutoff_ordinal()
                    .ok_or_else(|| crate::Error::BadRequest {
                        detail: nodedb_physical::physical_plan::ALL_VERSIONS_REFUSED.into(),
                    })?;
            return Ok(self
                .store
                .ceiling_resolve_edge(edge, cutoff, self.read_scope.valid_at_ms)?
                .unwrap_or_default());
        }
        let reader = match &mut self.reader {
            Some(reader) => reader,
            empty => empty.insert(self.store.property_reader()?),
        };
        Ok(reader.current(edge)?.unwrap_or_default())
    }
}

/// The stored property image, checked to be one well-formed object: a
/// native tagged object or a plain map. Empty bytes stand for `{}`.
fn property_image(
    bytes: Cow<'_, [u8]>,
    src: &str,
    label: &str,
    dst: &str,
) -> crate::Result<Vec<u8>> {
    if !bytes.is_empty() {
        nodedb_types::ObjectView::new(&bytes).map_err(|e| crate::Error::Codec {
            detail: format!("edge ({src})-[{label}]->({dst}) properties are not one object: {e}"),
        })?;
    }
    Ok(bytes.into_owned())
}

/// One oriented pass of a hop: the edges leaving, or entering, the frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum Orientation {
    Out,
    In,
}

impl Orientation {
    /// The passes that read `direction`. `Both` reads outgoing, then
    /// incoming.
    pub(in crate::data::executor) fn passes(direction: Direction) -> &'static [Orientation] {
        match direction {
            Direction::Out => &[Self::Out],
            Direction::In => &[Self::In],
            Direction::Both => &[Self::Out, Self::In],
        }
    }

    /// The CSR direction this pass reads.
    pub(in crate::data::executor) fn direction(self) -> Direction {
        match self {
            Self::Out => Direction::Out,
            Self::In => Direction::In,
        }
    }

    /// Whether this pass of a `direction` read keeps the row `(frontier,
    /// neighbour)`. The incoming pass of a `Both` read skips a self-loop,
    /// because the outgoing pass already returned it.
    pub(in crate::data::executor) fn keeps_row(
        self,
        direction: Direction,
        frontier: &str,
        neighbour: &str,
    ) -> bool {
        match self {
            Self::Out => true,
            Self::In => direction.in_pass_keeps(neighbour, frontier),
        }
    }

    /// The physical `(src, dst)` of a row `(frontier, neighbour)` crossed in
    /// this pass.
    pub(in crate::data::executor) fn endpoints<'s>(
        self,
        frontier: &'s str,
        neighbour: &'s str,
    ) -> (&'s str, &'s str) {
        match self {
            Self::Out => (frontier, neighbour),
            Self::In => (neighbour, frontier),
        }
    }
}

/// The passes one hop runs.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::data::executor) enum HopPasses {
    /// One `Both` read. No crossed edge resolves to its physical orientation.
    Unoriented,
    /// One read per orientation. Each crossed edge resolves to its physical
    /// `(src, dst)`.
    Oriented(&'static [Orientation]),
}

/// The passes one hop runs. Reading an edge's properties, or merging a
/// transaction's staged writes, needs each edge's orientation, so `Both`
/// then runs outgoing then incoming.
pub(in crate::data::executor) fn hop_passes(direction: Direction, oriented: bool) -> HopPasses {
    match (direction, oriented) {
        (Direction::Both, false) => HopPasses::Unoriented,
        (direction, _) => HopPasses::Oriented(Orientation::passes(direction)),
    }
}

#[cfg(test)]
#[path = "graph_edge_predicate_tests.rs"]
mod tests;
