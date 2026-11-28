use stratats::{
    blocks::{BlockId, BlockRef, Kind},
    manifest::StorageAudit,
    query::ReadEvidence,
    retention::DurableMaintenance,
    AppendReceipt, CoarsePlan, CoarseResult, Decision, FlushReceipt, Inspect, MaintenancePlan,
    MaintenanceReceipt, QueryPlan, RawResult, Series, WindowResult,
};

pub fn appended(receipt: &AppendReceipt) {
    println!(
        "appended seq={} samples={} new_series={}",
        receipt.sequence,
        receipt.samples,
        receipt.new_series.len()
    );
    series(&receipt.new_series);
}

pub fn flushed(receipt: &FlushReceipt) {
    println!(
        "flushed gen={} covered={} rows={} block={}",
        receipt.generation,
        receipt.covered_sequence,
        receipt.rows,
        optional(receipt.block)
    );
}

pub fn raw(result: &RawResult) {
    evidence(&result.evidence);
    for span in &result.coverage {
        println!(
            "coverage start={} end={} tier={} reason={}",
            span.span.start,
            span.span.end,
            span.coverage.name(),
            optional(span.gap.map(|reason| reason.name()))
        );
    }
    series(&result.series);
    for row in &result.rows {
        println!(
            "sample series={} time={} value={} batch={} ordinal={}",
            row.series, row.time, row.value, row.stamp.batch_seq, row.stamp.ordinal
        );
    }
}

pub fn windows(result: &WindowResult) {
    evidence(&result.evidence);
    series(&result.series);
    for window in &result.windows {
        print!(
            "window series={} grid={} start={} end={} tier={} block={}",
            window.series,
            window.bucket_start,
            window.span.start,
            window.span.end,
            window.coverage.name(),
            optional(window.rollup_block)
        );
        if let Some(stats) = window.stats {
            println!(
                " count={} sum={} min={} max={}",
                stats.count,
                stats.sum,
                optional(stats.min),
                optional(stats.max)
            );
        } else {
            println!(" count=null sum=null min=null max=null");
        }
    }
}

pub fn explain(result: &QueryPlan) {
    evidence(&result.evidence);
    println!(
        "candidates raw={:?} rollup={:?}",
        result.raw_candidates, result.rollup_candidates
    );
    series(&result.series);
    for bucket in &result.buckets {
        println!(
            "select start={} end={} tier={} block={} reason={}",
            bucket.span.start,
            bucket.span.end,
            bucket.tier.name(),
            optional(bucket.block),
            optional(bucket.gap.map(|reason| reason.name()))
        );
    }
}

pub fn coarse(result: &CoarseResult) {
    evidence(&result.evidence);
    series(&result.series);
    for window in &result.windows {
        print!(
            "coarse series={} grid={} width={} start={} end={} tier={} complete={} blocks={:?}",
            window.series,
            window.bucket_start,
            window.width,
            window.span.start,
            window.span.end,
            window.coverage.name(),
            window.complete,
            window.blocks
        );
        if let Some(stats) = window.stats {
            println!(
                " count={} sum={} min={} max={}",
                stats.count,
                stats.sum,
                optional(stats.min),
                optional(stats.max)
            );
        } else {
            println!(" count=null sum=null min=null max=null");
        }
        for part in &window.parts {
            println!(
                "  part start={} end={} tier={} block={} reason={}",
                part.span.start,
                part.span.end,
                part.coverage.name(),
                optional(part.block),
                optional(part.gap.map(|reason| reason.name()))
            );
        }
    }
}

pub fn explain_coarse(result: &CoarsePlan) {
    evidence(&result.evidence);
    println!(
        "coarse_candidates width={} raw={:?} rollup={:?}",
        result.width, result.raw_candidates, result.rollup_candidates
    );
    series(&result.series);
    for window in &result.windows {
        println!(
            "coarse_select series={} grid={} width={} start={} end={}",
            window.series, window.bucket_start, window.width, window.span.start, window.span.end
        );
        for part in &window.parts {
            println!(
                "  part start={} end={} tier={} block={} reason={}",
                part.span.start,
                part.span.end,
                part.coverage.name(),
                optional(part.block),
                optional(part.gap.map(|reason| reason.name()))
            );
        }
    }
}

pub fn plan(decision: &Decision) {
    println!(
        "plan gen={} now={} raw={}->{} rollup={}->{} target_raw={} source_seq={} stop={}",
        decision.view_gen,
        decision.now_ms,
        decision.raw_before,
        decision.raw_after,
        decision.rollup_before,
        decision.rollup_after,
        decision.target_raw,
        decision.source_sequence,
        decision.stop.name()
    );
}

pub fn preview(item: &MaintenancePlan) {
    plan(item.decision());
    let work = item.work();
    println!(
        "work retiring={:?} retained={:?} sources={:?}",
        work.retiring, work.retained_cover, work.candidates
    );
    for tile in work.tiles {
        println!(
            "tile_plan start={} end={} keep={} sources={:?} last_head_write={}",
            tile.time.start,
            tile.time.end,
            tile.keep_rollup,
            tile.raw_candidates,
            tile.last_head_write,
        );
    }
}

pub fn maintenance(receipt: &MaintenanceReceipt) {
    plan(&receipt.decision);
    println!("maintenance gen={} tiles={} buckets={} output={} source={:?} retired={:?} pages={} bytes={}",
        receipt.final_gen, receipt.covered_tiles, receipt.buckets, optional(receipt.output_block),
        receipt.source_blocks, receipt.retired_blocks, receipt.pages, receipt.bytes);
    for tile in &receipt.tiles {
        let latest = tile
            .latest
            .map(|stamp| format!("{}:{}", stamp.batch_seq, stamp.ordinal));
        println!(
            "tile_proof start={} end={} rollup={} winners={} buckets={} latest={}",
            tile.time.start,
            tile.time.end,
            tile.keep_rollup,
            tile.raw_winners,
            tile.bucket_rows,
            optional(latest),
        );
    }
}

pub fn inspect(result: &Inspect) {
    let view = &result.view;
    println!("view gen={} history={} raw_floor={} rollup_floor={} covered={} visible={} series={} head_rows={} replayed={} torn_tail={}",
        view.generation, view.history_start, view.raw_floor, view.rollup_floor, view.covered_sequence,
        result.visible_sequence, result.known_series, result.head_rows, result.replayed_batches, result.removed_torn_wal_tail);
    for block in &view.active {
        block_line(block);
    }
    inventory("retired", &result.retired);
    inventory("orphaned", &result.orphaned);
    inventory("reclaimable", &result.reclaimable);
    println!("pinned {:?}", result.pinned_old_generations);
    println!("prior_manifests {}", result.prior_manifest_count);
    for item in &result.staged {
        println!(
            "artifact name={} kind={} bytes={}",
            item.name,
            item.kind.name(),
            item.bytes
        );
    }
    if let Some(record) = &result.last_committed_maintenance {
        durable_maintenance(record);
    }
    if let Some(last) = &result.last_maintenance {
        plan(last);
    }
}

pub fn audit(audit: &StorageAudit) {
    println!(
        "audit gen={} covered={} visible={} durable_series={} live_series={}",
        audit.generation,
        audit.publication_sequence,
        audit.active_sequence,
        audit.durable_series,
        audit.live_series,
    );
    for (metric, count) in &audit.live_catalog.metrics {
        println!("catalog_metric name={} count={}", metric, count);
    }
    for label in &audit.live_catalog.labels {
        println!(
            "catalog_label name={} present={} values={}",
            label.name, label.present_series, label.distinct_values,
        );
    }
    for tier in [&audit.raw, &audit.rollup] {
        println!(
            "tier kind={} blocks={} pages={} bytes={} records={}",
            tier.kind.name(),
            tier.blocks,
            tier.pages,
            tier.bytes,
            tier.records,
        );
    }
    for proof in &audit.cover {
        println!(
            "proof block={} physical=[{},{}) retained=[{},{}) tiles={} positions={} stored={} through={} sources={:?} checksum={:016x}",
            proof.block, proof.physical.start, proof.physical.end, proof.retained.start,
            proof.retained.end, proof.complete_tiles, proof.bucket_positions, proof.materialized_rows,
            proof.input_sequence, proof.input_blocks, proof.checksum,
        );
    }
    for item in &audit.reclaimable_artifacts {
        println!(
            "artifact name={} kind={} bytes={}",
            item.name,
            item.kind.name(),
            item.bytes
        );
    }
    if let Some(last) = &audit.last_maintenance {
        durable_maintenance(last);
    }
}

fn durable_maintenance(record: &DurableMaintenance) {
    println!(
        "published_maintenance gen={} input_gen={} now={} raw_floor={} rollup_floor={} tiles={} rows={} through={} output={} source={:?} retired={:?}",
        record.generation, record.decision.view_gen, record.decision.now_ms,
        record.decision.raw_after, record.decision.rollup_after, record.covered_tiles,
        record.bucket_rows, record.decision.source_sequence, optional(record.output_block),
        record.source_blocks, record.retired_blocks,
    );
}

fn block_line(block: &BlockRef) {
    println!(
        "block id={} tier={} start={} end={} rows={} pages={} bytes={} through={} sources={:?}",
        block.id,
        block.kind.name(),
        block.span.start,
        block.span.end,
        block.rows,
        block.pages,
        block.bytes,
        block.source_sequence,
        block.source_blocks
    );
}

fn inventory(label: &str, values: &[(Kind, BlockId)]) {
    let values: Vec<_> = values
        .iter()
        .map(|(kind, id)| format!("{}/{}", kind.name(), id))
        .collect();
    println!("{label} {}", values.join(","));
}

fn evidence(evidence: &ReadEvidence) {
    println!(
        "read gen={} visible={} candidates={} blocks={:?} pages={} bytes={}",
        evidence.view_gen,
        evidence.visible_sequence,
        evidence.examined_series,
        evidence.blocks,
        evidence.pages,
        evidence.bytes
    );
    println!(
        "raw_merge decoded={} disk={} head={} winners={} shadowed={}",
        evidence.decoded_raw,
        evidence.eligible_raw,
        evidence.eligible_head,
        evidence.winner_count,
        evidence.shadowed_versions,
    );
}

fn series(series: &[Series]) {
    for item in series {
        println!(
            "series id={} metric={} labels={:?}",
            item.id,
            item.key.metric(),
            item.key.labels()
        );
    }
}

fn optional(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "null".to_owned(), |item| item.to_string())
}
