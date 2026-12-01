// SPDX-License-Identifier: BUSL-1.1

//! Bounded in-memory / spilled buffer for validated direct-overlay writes
//! collected while immutably scanning target rows (`for_each_target_row`).

use std::path::{Path, PathBuf};

use nodedb_physical::physical_plan::ValidTimeBounds;
use nodedb_types::{DatabaseId, RowIdentity, TenantId};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::{FrameStreamReader, SpillPartitionWriter};
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_file};
use crate::data::executor::handlers::transaction::overlay::TxnOverlay;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::types::TxnId;

/// Path for temporary spill of fast-path direct overlay mutations so
/// `for_each_target_row` can hold `&self` without conflicting with `&mut self.txn_overlays`.
pub(super) fn direct_buffer_spill_path(
    data_dir: &Path,
    core_id: usize,
    txn_id: TxnId,
    stage_id: u64,
) -> PathBuf {
    txn_spill_dir(data_dir, core_id, txn_id).join(format!("direct-{stage_id}.spill"))
}

const ENTRY_PUT: u8 = 1;
const ENTRY_TOMBSTONE: u8 = 2;

pub(super) enum DirectOverlayOp {
    Put {
        surrogate: u32,
        identity: RowIdentity,
        body: Vec<u8>,
        valid: ValidTimeBounds,
    },
    Tombstone {
        surrogate: u32,
        identity: RowIdentity,
    },
}

fn read_u32(src: &mut &[u8]) -> crate::Result<u32> {
    if src.len() < 4 {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "truncated direct overlay frame u32".into(),
        });
    }
    let mut b = [0u8; 4];
    b.copy_from_slice(&src[..4]);
    *src = &src[4..];
    Ok(u32::from_le_bytes(b))
}

fn read_i64(src: &mut &[u8]) -> crate::Result<i64> {
    if src.len() < 8 {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "truncated direct overlay frame i64".into(),
        });
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&src[..8]);
    *src = &src[8..];
    Ok(i64::from_le_bytes(b))
}

impl DirectOverlayOp {
    fn encode(&self) -> crate::Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Put {
                surrogate,
                identity,
                body,
                valid,
            } => {
                let id_bytes = identity.as_str().as_bytes();
                let id_len = u32::try_from(id_bytes.len()).map_err(|_| crate::Error::Storage {
                    engine: "staged_source".into(),
                    detail: "row identity exceeds u32::MAX".into(),
                })?;
                let body_len = u32::try_from(body.len()).map_err(|_| crate::Error::Storage {
                    engine: "staged_source".into(),
                    detail: "staged body exceeds u32::MAX".into(),
                })?;
                out.push(ENTRY_PUT);
                out.extend_from_slice(&surrogate.to_le_bytes());
                out.extend_from_slice(&id_len.to_le_bytes());
                out.extend_from_slice(id_bytes);
                out.extend_from_slice(&body_len.to_le_bytes());
                out.extend_from_slice(body);
                out.extend_from_slice(&valid.from_ms.to_le_bytes());
                out.extend_from_slice(&valid.until_ms.to_le_bytes());
            }
            Self::Tombstone {
                surrogate,
                identity,
            } => {
                let id_bytes = identity.as_str().as_bytes();
                let id_len = u32::try_from(id_bytes.len()).map_err(|_| crate::Error::Storage {
                    engine: "staged_source".into(),
                    detail: "row identity exceeds u32::MAX".into(),
                })?;
                out.push(ENTRY_TOMBSTONE);
                out.extend_from_slice(&surrogate.to_le_bytes());
                out.extend_from_slice(&id_len.to_le_bytes());
                out.extend_from_slice(id_bytes);
            }
        }
        Ok(out)
    }

    fn decode(mut src: &[u8]) -> crate::Result<Self> {
        let Some((&tag, rest)) = src.split_first() else {
            return Err(crate::Error::Storage {
                engine: "staged_source".into(),
                detail: "empty direct overlay frame".into(),
            });
        };
        src = rest;
        let surrogate = read_u32(&mut src)?;
        let id_len = read_u32(&mut src)? as usize;
        if src.len() < id_len {
            return Err(crate::Error::Storage {
                engine: "staged_source".into(),
                detail: "truncated direct overlay frame identity".into(),
            });
        }
        let id_str = std::str::from_utf8(&src[..id_len]).map_err(|e| crate::Error::Storage {
            engine: "staged_source".into(),
            detail: format!("invalid identity utf8: {e}"),
        })?;
        let identity = RowIdentity::from_user_key(id_str);
        src = &src[id_len..];
        match tag {
            ENTRY_PUT => {
                let body_len = read_u32(&mut src)? as usize;
                if src.len() < body_len {
                    return Err(crate::Error::Storage {
                        engine: "staged_source".into(),
                        detail: "truncated direct overlay frame body".into(),
                    });
                }
                let body = src[..body_len].to_vec();
                src = &src[body_len..];
                let from_ms = read_i64(&mut src)?;
                let until_ms = read_i64(&mut src)?;
                Ok(Self::Put {
                    surrogate,
                    identity,
                    body,
                    valid: ValidTimeBounds { from_ms, until_ms },
                })
            }
            ENTRY_TOMBSTONE => Ok(Self::Tombstone {
                surrogate,
                identity,
            }),
            other => Err(crate::Error::Storage {
                engine: "staged_source".into(),
                detail: format!("unknown direct overlay tag 0x{other:02x}"),
            }),
        }
    }
}

/// Apply one decoded [`DirectOverlayOp`] into `overlay`.
pub(super) fn apply_direct_op(
    overlay: &mut TxnOverlay,
    coll_key: &(DatabaseId, TenantId, String),
    op: DirectOverlayOp,
) -> crate::Result<()> {
    match op {
        DirectOverlayOp::Put {
            surrogate,
            identity,
            body,
            valid,
        } => overlay.insert_put_valid(coll_key.clone(), surrogate, &identity, body, valid),
        DirectOverlayOp::Tombstone {
            surrogate,
            identity,
        } => overlay.insert_tombstone(coll_key.clone(), surrogate, &identity),
    }
}

/// Bounded buffer (in memory up to `cap_bytes`, then spilling to disk) for
/// validated direct-overlay writes collected while scanning target rows.
pub(super) struct DirectOverlayBuffer {
    cap_bytes: usize,
    spill_path: PathBuf,
    mem: Vec<Vec<u8>>,
    mem_bytes: usize,
    writer: Option<SpillPartitionWriter>,
    lease: SpillLease,
}

impl DirectOverlayBuffer {
    pub(super) fn new(cap_bytes: usize, spill_path: PathBuf, lease: SpillLease) -> Self {
        Self {
            cap_bytes,
            spill_path,
            mem: Vec::new(),
            mem_bytes: 0,
            writer: None,
            lease,
        }
    }

    pub(super) fn push(&mut self, op: DirectOverlayOp) -> crate::Result<()> {
        let encoded = op.encode()?;
        if let Some(writer) = &mut self.writer {
            return writer.append_row_charged(&encoded, Some(&mut self.lease));
        }
        let next = self.mem_bytes.saturating_add(encoded.len());
        if self.cap_bytes != 0 && next > self.cap_bytes {
            let drain_bytes: u64 = self.mem.iter().map(|r| 4u64 + r.len() as u64).sum();
            self.lease
                .try_charge(drain_bytes.saturating_add(4u64 + encoded.len() as u64))?;
            if let Some(parent) = self.spill_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| crate::Error::Storage {
                    engine: "staged_source".into(),
                    detail: format!("create direct spill dir {}: {e}", parent.display()),
                })?;
            }
            let mut writer = SpillPartitionWriter::create(&self.spill_path)?;
            for existing in self.mem.drain(..) {
                writer.append_row(&existing)?;
            }
            self.mem_bytes = 0;
            writer.append_row(&encoded)?;
            self.writer = Some(writer);
            return Ok(());
        }
        self.mem_bytes = next;
        self.mem.push(encoded);
        Ok(())
    }

    pub(super) fn cleanup_aborted(mut self) {
        drop(self.writer);
        let _ = remove_spill_file(SpillKind::Txn, &self.spill_path);
        self.lease.release_all();
    }

    pub(super) fn apply_into_overlay(
        self,
        core: &mut CoreLoop,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
    ) -> crate::Result<()> {
        match self.writer {
            None => {
                if self.mem.is_empty() {
                    return Ok(());
                }
                let overlay = core.txn_overlay_mut(txn_id);
                for raw in self.mem {
                    apply_direct_op(overlay, coll_key, DirectOverlayOp::decode(&raw)?)?;
                }
                Ok(())
            }
            Some(writer) => {
                let path = writer.finish()?;
                let mut reader = FrameStreamReader::open(&path)?;
                let res = (|| -> crate::Result<()> {
                    while let Some(raw) = reader.next_row()? {
                        let op = DirectOverlayOp::decode(&raw)?;
                        let overlay = core.txn_overlay_mut(txn_id);
                        apply_direct_op(overlay, coll_key, op)?;
                    }
                    Ok(())
                })();
                drop(reader);
                let _ = remove_spill_file(SpillKind::Txn, &path);
                res
            }
        }
    }
}
