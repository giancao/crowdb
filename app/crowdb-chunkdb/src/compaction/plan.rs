// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Deterministic strip selection and EC/Mirror layout planning for sealed
//! shared-chunk compaction. Placement feasibility is delegated to ChunkDB's
//! authoritative [`crate::allocator::ChunkAllocator::can_place`] strategy.

use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkStrip, ChunkType, Strip};
use serde::{Deserialize, Serialize};

use crate::allocator::StripAllocType;
use crate::chunkdb_config::{CompactionConfig, DeploymentMode};

/// Kind of in-chunk compaction operation planned for a contiguous strip slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionKind {
    CollapseStrip,
    MergeStrips,
}

/// Physical redundancy layout chosen for one compacted target strip.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionTargetLayout {
    Ec { data_num: u32, code_num: u32 },
    Mirror { copy_count: u32 },
}

/// Planned target strip before physical segment allocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionTargetSpec {
    pub layout: CompactionTargetLayout,
    pub unit_count: u32,
    pub logical_units: Vec<u32>,
}

/// Complete compaction plan covering one contiguous slice of `chunk.strips`.
#[derive(Debug, Clone, PartialEq)]
pub struct CompactionPlan {
    pub kind: CompactionKind,
    pub start_index: usize,
    pub source_sequences: Vec<u16>,
    pub source_strips: Vec<ChunkStrip>,
    pub targets: Vec<CompactionTargetSpec>,
    pub old_blocks: u32,
    pub new_blocks: u32,
}

#[derive(Clone, Copy)]
struct PlanPolicy {
    deployment_mode: DeploymentMode,
    max_node_failures: u32,
    default_ec_data: u32,
    default_ec_code: u32,
}

/// Plan the highest-savings contiguous compaction range in a sealed shared
/// chunk, delegating every candidate layout's placement check to `can_place`.
#[must_use]
pub fn plan_compaction<F>(
    chunk: &Chunk,
    deployment_mode: Option<DeploymentMode>,
    max_node_failures: u32,
    default_ec_data: u32,
    default_ec_code: u32,
    config: &CompactionConfig,
    can_place: F,
) -> Option<CompactionPlan>
where
    F: Fn(StripAllocType, u32) -> bool,
{
    if !config.enabled || chunk.state != ChunkState::Sealed as i32 || chunk.bitmap_unit_bytes == 0 {
        return None;
    }
    let kind = ChunkType::try_from(chunk.chunk_type).ok()?;
    if !kind.is_shared_object() {
        return None;
    }
    let policy = PlanPolicy {
        deployment_mode: deployment_mode.unwrap_or(DeploymentMode::Production),
        max_node_failures,
        default_ec_data: default_ec_data.max(1),
        default_ec_code: default_ec_code.max(1),
    };
    let mut best: Option<CompactionPlan> = None;
    let mut index = 0_usize;
    while index < chunk.strips.len() {
        let Some(first_unit_count) =
            eligible_strip_unit_count(&chunk.strips[index], chunk.bitmap_unit_bytes, config)
        else {
            index += 1;
            continue;
        };
        let run_start = index;
        let first_unit_kb = chunk.strips[run_start].unit_kb;
        while index < chunk.strips.len()
            && chunk.strips[index].unit_kb == first_unit_kb
            && eligible_strip_unit_count(&chunk.strips[index], chunk.bitmap_unit_bytes, config)
                == Some(first_unit_count)
        {
            index += 1;
        }
        if let Some(plan) = evaluate_run(
            chunk,
            run_start..index,
            first_unit_count,
            policy,
            config,
            &can_place,
        ) {
            let better = best.as_ref().map_or(true, |current| {
                plan.old_blocks.saturating_sub(plan.new_blocks)
                    > current.old_blocks.saturating_sub(current.new_blocks)
            });
            if better {
                best = Some(plan);
            }
        }
    }
    best
}

fn eligible_strip_unit_count(strip: &ChunkStrip, unit_bytes: u32, config: &CompactionConfig) -> Option<u32> {
    if strip.capacity == 0
        || strip.unit_kb == 0
        || !strip.unavailable_segments.is_empty()
        || strip.placement_repair_required
        || !chunk_bitmap::is_well_formed(&strip.usage_bitmap, strip.capacity, unit_bytes)
        || !chunk_bitmap::is_compacted_strip_well_formed(strip, unit_bytes)
    {
        return None;
    }
    let cap_units = chunk_bitmap::bit_count(strip.capacity, unit_bytes)?;
    if cap_units == 0 {
        return None;
    }
    let live_units = chunk_bitmap::popcount(&strip.usage_bitmap);
    if live_units == 0
        || u64::from(live_units).saturating_mul(100)
            > u64::from(cap_units).saturating_mul(u64::from(config.max_live_ratio_percent))
    {
        return None;
    }
    uniform_strip_unit_count(strip)
}

fn evaluate_run<F>(
    chunk: &Chunk,
    range: std::ops::Range<usize>,
    shard_unit_count: u32,
    policy: PlanPolicy,
    config: &CompactionConfig,
    can_place: &F,
) -> Option<CompactionPlan>
where
    F: Fn(StripAllocType, u32) -> bool,
{
    let source = &chunk.strips[range.clone()];
    let unit_bytes = chunk.bitmap_unit_bytes;
    let mut live_units = Vec::new();
    let mut old_blocks = 0_u32;
    let mut has_ec = false;
    for strip in source {
        let units = chunk_bitmap::strip_live_logical_units(strip, unit_bytes)?;
        live_units.extend(units);
        old_blocks = old_blocks.checked_add(strip_physical_blocks(strip)?)?;
        has_ec |= matches!(strip.strip, Some(Strip::EcStrip(_)));
    }
    if live_units.is_empty() || (source.len() == 1 && !has_ec) {
        return None;
    }
    let shard_bytes = u64::from(shard_unit_count)
        .checked_mul(u64::from(source[0].unit_kb))?
        .checked_mul(1024)?;
    let units_per_shard = u32::try_from(shard_bytes / u64::from(unit_bytes)).ok()?;
    if units_per_shard == 0 {
        return None;
    }
    let (ec_data_max, ec_code) = source_ec_scheme(source, policy);
    let mirror_copies = target_mirror_copies(source, policy);
    let mirror_placeable = can_place(
        StripAllocType::Mirror {
            copy_count: mirror_copies as usize,
        },
        shard_unit_count,
    )
    .then_some(mirror_copies);
    // Keep pure-Mirror sparse merges as Mirror; only produce EC when source
    // already contains EC and deployment permits EC.
    let allow_ec = has_ec && policy.deployment_mode != DeploymentMode::Local;
    let targets = build_targets(
        &live_units,
        units_per_shard,
        shard_unit_count,
        ec_data_max,
        ec_code,
        mirror_placeable,
        allow_ec,
        can_place,
    )?;
    let new_blocks: u32 = targets
        .iter()
        .try_fold(0_u32, |acc, target| acc.checked_add(target_blocks(target)))?;
    let savings = old_blocks.checked_sub(new_blocks)?;
    let min_savings = if has_ec {
        config.min_ec_reclaim_blocks
    } else {
        config.min_mirror_reclaim_blocks
    };
    if savings < min_savings {
        return None;
    }
    let kind = if source.len() == 1 {
        CompactionKind::CollapseStrip
    } else {
        CompactionKind::MergeStrips
    };
    Some(CompactionPlan {
        kind,
        start_index: range.start,
        source_sequences: source.iter().map(|strip| strip.strip_sequence).collect(),
        source_strips: source.to_vec(),
        targets,
        old_blocks,
        new_blocks,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_targets<F>(
    live_units: &[u32],
    units_per_shard: u32,
    shard_unit_count: u32,
    ec_data_max: u32,
    ec_code: u32,
    mirror_copies: Option<u32>,
    allow_ec: bool,
    can_place: &F,
) -> Option<Vec<CompactionTargetSpec>>
where
    F: Fn(StripAllocType, u32) -> bool,
{
    let mut targets = Vec::new();
    let max_ec_units = usize::try_from(ec_data_max.checked_mul(units_per_shard)?).ok()?;
    let shard_units_usize = usize::try_from(units_per_shard).ok()?;
    let mut offset = 0_usize;
    while offset < live_units.len() {
        let remaining = live_units.len() - offset;
        if allow_ec
            && remaining >= max_ec_units
            && can_place(
                StripAllocType::Ec {
                    data_num: ec_data_max as usize,
                    code_num: ec_code as usize,
                },
                shard_unit_count,
            )
        {
            targets.push(CompactionTargetSpec {
                layout: CompactionTargetLayout::Ec {
                    data_num: ec_data_max,
                    code_num: ec_code,
                },
                unit_count: shard_unit_count,
                logical_units: live_units[offset..offset + max_ec_units].to_vec(),
            });
            offset += max_ec_units;
            continue;
        }
        let shards_needed = u32::try_from(remaining.div_ceil(shard_units_usize)).ok()?;
        let ec_placeable = allow_ec
            && shards_needed <= ec_data_max
            && can_place(
                StripAllocType::Ec {
                    data_num: shards_needed as usize,
                    code_num: ec_code as usize,
                },
                shard_unit_count,
            );
        let prefer_mirror = match (ec_placeable, mirror_copies) {
            (false, Some(copies)) => Some(copies),
            (true, Some(copies))
                if shards_needed.saturating_mul(copies) < shards_needed.saturating_add(ec_code) =>
            {
                Some(copies)
            }
            _ => None,
        };
        if let Some(copies) = prefer_mirror {
            for chunk in live_units[offset..].chunks(shard_units_usize) {
                targets.push(CompactionTargetSpec {
                    layout: CompactionTargetLayout::Mirror { copy_count: copies },
                    unit_count: shard_unit_count,
                    logical_units: chunk.to_vec(),
                });
            }
            break;
        }
        if !ec_placeable {
            return None;
        }
        targets.push(CompactionTargetSpec {
            layout: CompactionTargetLayout::Ec {
                data_num: shards_needed,
                code_num: ec_code,
            },
            unit_count: shard_unit_count,
            logical_units: live_units[offset..].to_vec(),
        });
        break;
    }
    Some(targets)
}

fn source_ec_scheme(source: &[ChunkStrip], policy: PlanPolicy) -> (u32, u32) {
    let mut max_data = policy.default_ec_data;
    let mut max_code = 0_u32;
    for strip in source {
        if let Some(Strip::EcStrip(ec)) = &strip.strip {
            max_data = max_data.max(ec.data_num);
            max_code = max_code.max(ec.code_num);
        }
    }
    let code = if max_code == 0 {
        policy.default_ec_code
    } else {
        max_code
    };
    (max_data, code)
}

/// Mirror replica count comes from deployment policy (`max_node_failures + 1`,
/// at least 2 in non-Local modes) and never shrinks an existing Mirror strip's
/// replica count. All node/rack distribution checks live in `ChunkAllocator::can_place`.
fn target_mirror_copies(source: &[ChunkStrip], policy: PlanPolicy) -> u32 {
    let source_mirror_copies = source
        .iter()
        .filter_map(|strip| match &strip.strip {
            Some(Strip::MirrorStrip(mirror)) => u32::try_from(mirror.segments.len()).ok(),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    if policy.deployment_mode == DeploymentMode::Local {
        return source_mirror_copies.max(1);
    }
    let policy_copies = policy.max_node_failures.saturating_add(1).max(2);
    policy_copies.max(source_mirror_copies)
}

fn strip_physical_blocks(strip: &ChunkStrip) -> Option<u32> {
    let segments = match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => &mirror.segments,
        Some(Strip::EcStrip(ec)) => &ec.segments,
        None => return None,
    };
    segments
        .iter()
        .try_fold(0_u32, |acc, segment| acc.checked_add(segment.unit_count))
}

fn uniform_strip_unit_count(strip: &ChunkStrip) -> Option<u32> {
    let segments = match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => &mirror.segments,
        Some(Strip::EcStrip(ec)) => &ec.segments,
        None => return None,
    };
    let first = segments.first()?.unit_count;
    (first > 0 && segments.iter().all(|segment| segment.unit_count == first)).then_some(first)
}

fn target_blocks(target: &CompactionTargetSpec) -> u32 {
    let members = match target.layout {
        CompactionTargetLayout::Ec { data_num, code_num } => data_num.saturating_add(code_num),
        CompactionTargetLayout::Mirror { copy_count } => copy_count,
    };
    members.saturating_mul(target.unit_count)
}
