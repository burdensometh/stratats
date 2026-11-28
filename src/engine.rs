use std::{
    collections::BTreeSet,
    fs::File,
    path::Path,
    sync::{Arc, Mutex, MutexGuard, Weak},
};

use crate::{
    blocks::{BlockFiles, BlockId, Kind},
    ingest::{Batch, Head, Journal, WAL_FILE},
    manifest::{
        self, Artifact, Clock, FaultInjector, FaultPoint, NoFault, RetentionView, StorageAudit,
        Store, SystemClock, View,
    },
    query::{self, QueryOptions, QueryPlan, RawResult, WindowResult},
    retention::{
        self, Decision, DurableMaintenance, MaintenancePlan, MaintenanceReceipt,
        PreparedMaintenance,
    },
    series::Catalog,
    Config, Error, Input, Result, SeriesId, Span,
};

pub struct Engine {
    store: Store,
    files: BlockFiles,
    journal: Journal,
    state: Mutex<State>,
    clock: Arc<dyn Clock>,
    faults: Arc<dyn FaultInjector>,
}

struct State {
    view: Arc<View>,
    catalog: Arc<Catalog>,
    head: Arc<Head>,
    sequence: u64,
    pinned: Vec<Weak<View>>,
    truncated_wal: bool,
    replayed_batches: usize,
    last_maintenance: Option<Decision>,
    poisoned: bool,
}

#[derive(Clone)]
pub struct Snapshot {
    pub(crate) view: Arc<View>,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) head: Arc<Head>,
    pub(crate) sequence: u64,
    pub(crate) files: BlockFiles,
    _lease: Arc<File>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendReceipt {
    pub sequence: u64,
    pub samples: usize,
    pub new_series: Vec<crate::Series>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillReceipt {
    /// Sequence of the batch carrying the fills, or `None` when every input
    /// position was already occupied and nothing was appended.
    pub sequence: Option<u64>,
    /// Samples written into positions that had no winning sample.
    pub filled: usize,
    /// Input rows skipped because a winning sample already existed.
    pub skipped: usize,
    pub new_series: Vec<crate::Series>,
}

pub struct FlushPlan {
    snapshot: Snapshot,
}

impl FlushPlan {
    pub fn covered_before(&self) -> u64 {
        self.snapshot.view.state.covered_sequence
    }
    pub fn covers_through(&self) -> u64 {
        self.snapshot.sequence
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushReceipt {
    pub generation: u64,
    pub covered_sequence: u64,
    pub block: Option<BlockId>,
    pub rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inspect {
    pub view: RetentionView,
    pub head_rows: usize,
    pub visible_sequence: u64,
    pub known_series: usize,
    pub prior_manifest_count: usize,
    pub staged: Vec<Artifact>,
    pub replayed_batches: usize,
    pub removed_torn_wal_tail: bool,
    pub pinned_old_generations: Vec<u64>,
    pub retired: Vec<(Kind, BlockId)>,
    pub orphaned: Vec<(Kind, BlockId)>,
    pub reclaimable: Vec<(Kind, BlockId)>,
    pub last_maintenance: Option<Decision>,
    pub last_committed_maintenance: Option<DurableMaintenance>,
}

impl Engine {
    pub fn create(path: impl AsRef<Path>, config: Config) -> Result<Self> {
        Self::create_with(path, config, Arc::new(SystemClock), Arc::new(NoFault))
    }

    pub fn create_with(
        path: impl AsRef<Path>,
        config: Config,
        clock: Arc<dyn Clock>,
        faults: Arc<dyn FaultInjector>,
    ) -> Result<Self> {
        config.validate()?;
        let store = Store::lock(path.as_ref(), true)?;
        store.ensure_empty()?;
        let id = store.new_store_id()?;
        let view = View::empty(id, config);
        let journal = Journal::create(&store.dir, id)?;
        store.save_candidate(&view)?;
        store.publish_current(&view)?;
        let state = State::new(view, Catalog::default(), Head::default(), 0, 0, false);
        Ok(Self::new(store, journal, state, clock, faults))
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(path, Arc::new(SystemClock), Arc::new(NoFault))
    }

    pub fn open_with(
        path: impl AsRef<Path>,
        clock: Arc<dyn Clock>,
        faults: Arc<dyn FaultInjector>,
    ) -> Result<Self> {
        let store = Store::lock(path.as_ref(), false)?;
        let view = store.open_store()?;
        let mut catalog = view.catalog.clone();
        let mut head = Head::default();
        let journal = Journal::open(&store.dir, view.store);
        let replay = journal.replay_tail(view.state.covered_sequence, |batch, offset| {
            batch.validate_replay(&catalog, view.state.history_start, WAL_FILE, offset)?;
            if catalog.len().saturating_add(batch.catalog.len()) > view.config.max_series
                || batch.samples.len() > view.config.max_batch
            {
                return Err(Error::corrupt(
                    WAL_FILE,
                    offset,
                    "WAL batch exceeded durable database limits",
                ));
            }
            apply_batch(&mut catalog, &mut head, batch, view.state.raw_floor);
            Ok(())
        })?;
        store.validate_blocks(&view, &catalog, replay.last)?;
        journal.repair_tail(&replay)?;
        let state = State::new(
            view,
            catalog,
            head,
            replay.last,
            replay.batches,
            replay.truncated,
        );
        Ok(Self::new(store, journal, state, clock, faults))
    }

    pub fn append_batch(&self, inputs: Vec<Input>) -> Result<AppendReceipt> {
        let mut state = self.available()?;
        let sequence = state
            .sequence
            .checked_add(1)
            .ok_or(Error::Limit("batch sequence"))?;
        let config = state.view.config;
        let floor = state.view.state.raw_floor;
        let batch = Batch::new(
            sequence,
            inputs,
            &state.catalog,
            floor,
            (config.max_batch, config.max_series),
        )?;
        if let Err(error) = self.journal.append(&batch) {
            if matches!(error, Error::Io { .. }) {
                state.poisoned = true;
            }
            return Err(error);
        }
        if let Err(error) = self.hit(FaultPoint::AfterWalSync) {
            state.poisoned = true;
            return Err(error);
        }

        let receipt = AppendReceipt {
            sequence,
            samples: batch.samples.len(),
            new_series: batch.catalog.clone(),
        };
        let State { catalog, head, .. } = &mut *state;
        apply_batch(Arc::make_mut(catalog), Arc::make_mut(head), batch, floor);
        state.sequence = sequence;
        Ok(receipt)
    }

    /// Imports measurements recovered from an old site without disturbing
    /// existing values. The whole input is validated with the same rules as
    /// an online append, so a batch holding any sample older than the raw
    /// retention frontier is rejected wholesale. Each position that already
    /// has a winning sample in the head or an active raw block is skipped and
    /// preserved; only empty positions are written, as one ordinary WAL
    /// batch, so interleaved online writes keep winning the final view. A
    /// batch whose positions are all occupied writes nothing and consumes no
    /// batch sequence, which keeps a repeated backfill idempotent.
    pub fn backfill_batch(&self, inputs: Vec<Input>) -> Result<BackfillReceipt> {
        let mut state = self.available()?;
        let config = state.view.config;
        let floor = state.view.state.raw_floor;
        let limits = (config.max_batch, config.max_series);
        Batch::check(&inputs, floor, limits)?;
        let (ids, _) = state
            .catalog
            .resolve_or_allocate(inputs.iter().map(|input| input.series.clone()), limits.1)?;
        let wanted: BTreeSet<(SeriesId, i64)> = ids
            .iter()
            .copied()
            .zip(inputs.iter().map(|input| input.time))
            .collect();
        let occupied = self.occupied(&state, &wanted)?;

        let mut fills = Vec::new();
        let mut skipped = 0;
        for (id, input) in ids.into_iter().zip(inputs) {
            if occupied.contains(&(id, input.time)) {
                skipped += 1;
            } else {
                fills.push(input);
            }
        }
        if fills.is_empty() {
            return Ok(BackfillReceipt {
                sequence: None,
                filled: 0,
                skipped,
                new_series: Vec::new(),
            });
        }
        let sequence = state
            .sequence
            .checked_add(1)
            .ok_or(Error::Limit("batch sequence"))?;
        let batch = Batch::new(sequence, fills, &state.catalog, floor, limits)?;
        let receipt = BackfillReceipt {
            sequence: Some(sequence),
            filled: batch.samples.len(),
            skipped,
            new_series: batch.catalog.clone(),
        };
        if let Err(error) = self.journal.append(&batch) {
            if matches!(error, Error::Io { .. }) {
                state.poisoned = true;
            }
            return Err(error);
        }
        if let Err(error) = self.hit(FaultPoint::AfterWalSync) {
            state.poisoned = true;
            return Err(error);
        }
        let State { catalog, head, .. } = &mut *state;
        apply_batch(Arc::make_mut(catalog), Arc::make_mut(head), batch, floor);
        state.sequence = sequence;
        Ok(receipt)
    }

    /// Finds which of the wanted `(series, millisecond)` positions already
    /// have a sample in the head or in an active raw block.
    fn occupied(
        &self,
        state: &State,
        wanted: &BTreeSet<(SeriesId, i64)>,
    ) -> Result<BTreeSet<(SeriesId, i64)>> {
        let mut occupied = BTreeSet::new();
        for &(series, time) in wanted {
            if state.head.contains(series, time) {
                occupied.insert((series, time));
            }
        }
        if occupied.len() == wanted.len() {
            return Ok(occupied);
        }
        let (mut start, mut end) = (i64::MAX, i64::MIN);
        for &(_, time) in wanted {
            start = start.min(time);
            end = end.max(time + 1);
        }
        let span = Span::new(start, end)?;
        for block in state
            .view
            .state
            .active
            .iter()
            .filter(|block| block.kind == Kind::Raw && block.span.overlaps(span))
        {
            self.files.walk_raw(block, |sample| {
                if wanted.contains(&sample.key()) {
                    occupied.insert(sample.key());
                }
                Ok(())
            })?;
            if occupied.len() == wanted.len() {
                break;
            }
        }
        Ok(occupied)
    }

    pub fn pin_view(&self) -> Result<Snapshot> {
        let state = self.available()?;
        Ok(Snapshot {
            view: state.view.clone(),
            catalog: state.catalog.clone(),
            head: state.head.clone(),
            sequence: state.sequence,
            files: self.files.clone(),
            _lease: self.store.lease.clone(),
        })
    }

    pub fn scan_raw(&self, span: Span, options: &QueryOptions) -> Result<RawResult> {
        self.pin_view()?.scan_raw(span, options)
    }

    pub fn run_window(&self, span: Span, options: &QueryOptions) -> Result<WindowResult> {
        self.pin_view()?.run_window(span, options)
    }

    pub fn explain_window(&self, span: Span, options: &QueryOptions) -> Result<QueryPlan> {
        self.pin_view()?.explain_window(span, options)
    }

    pub fn freeze_prefix(&self) -> Result<FlushPlan> {
        let snapshot = self.pin_view()?;
        Ok(FlushPlan { snapshot })
    }

    pub fn flush(&self) -> Result<FlushReceipt> {
        self.publish_flush(self.freeze_prefix()?)
    }

    pub fn publish_flush(&self, plan: FlushPlan) -> Result<FlushReceipt> {
        let frozen = plan.snapshot;
        let floor = frozen.view.state.raw_floor;
        let rows: Vec<_> = frozen
            .head
            .all()
            .filter(|sample| sample.time >= floor)
            .collect();
        let mut state = self.available()?;
        if !Arc::ptr_eq(&state.view, &frozen.view) {
            return Err(Error::StalePlan);
        }
        let sequence = frozen.sequence;
        let mut receipt = FlushReceipt {
            generation: state.view.state.generation,
            covered_sequence: state.view.state.covered_sequence,
            block: None,
            rows: 0,
        };
        if sequence == receipt.covered_sequence {
            return Ok(receipt);
        }
        let mut candidate = state.view.next()?;
        if !rows.is_empty() {
            let id = self.allocate(&candidate)?;
            let block = self.files.write_raw(id, &rows, sequence)?;
            self.hit(FaultPoint::AfterBlockSync)?;
            receipt.block = Some(id);
            receipt.rows = rows.len();
            candidate.add_block(block);
        }
        candidate.catalog = (*frozen.catalog).clone();
        candidate.state.covered_sequence = sequence;
        self.publish(&mut state, candidate)?;
        Arc::make_mut(&mut state.head).discard_through(sequence);
        receipt.generation = state.view.state.generation;
        receipt.covered_sequence = sequence;
        self.hit(FaultPoint::BeforeWalTrim)?;
        self.journal.trim_covered(sequence, state.sequence)?;
        Ok(receipt)
    }

    pub fn plan_tick(&self, now_ms: i64) -> Result<MaintenancePlan> {
        let snapshot = self.pin_view()?;
        Ok(retention::plan_tick(snapshot, now_ms))
    }

    pub fn tick(&self) -> Result<MaintenanceReceipt> {
        self.apply_tick(self.plan_tick(self.clock.now_ms())?)
    }

    pub fn apply_tick(&self, plan: MaintenancePlan) -> Result<MaintenanceReceipt> {
        self.publish_tick(plan.prepare()?)
    }

    pub fn publish_tick(&self, prepared: PreparedMaintenance) -> Result<MaintenanceReceipt> {
        let PreparedMaintenance { plan, result } = prepared;
        let mut state = self.available()?;
        let decision = plan.decision.clone();
        if !Arc::ptr_eq(&state.view, &plan.snapshot.view)
            || plan
                .retiring()
                .is_some_and(|span| state.head.last_touch(span) > decision.source_sequence)
        {
            return Err(Error::StalePlan);
        }
        let mut receipt = MaintenanceReceipt::base(decision.clone());
        if decision.raw_before == decision.raw_after
            && decision.rollup_before == decision.rollup_after
        {
            state.last_maintenance = Some(decision);
            return Ok(receipt);
        }

        let mut candidate = state.view.next()?;
        if let Some(rollup) = result {
            let mut evidence = rollup.reads;
            receipt.tiles = rollup.tiles;
            receipt.pages = evidence.pages;
            receipt.bytes = evidence.bytes;
            evidence.blocks.sort_unstable();
            evidence.blocks.dedup();
            receipt.source_blocks = evidence.blocks;
            if let Some(span) = plan.keeps_rollup() {
                let kept: Vec<_> = rollup
                    .rows
                    .into_iter()
                    .filter(|bucket| span.contains(bucket.start))
                    .collect();
                let id = self.allocate(&candidate)?;
                let block = self.files.write_rollup(
                    id,
                    span,
                    decision.source_sequence,
                    receipt.source_blocks.clone(),
                    &kept,
                )?;
                self.hit(FaultPoint::AfterBlockSync)?;
                receipt.output_block = Some(id);
                receipt.buckets = kept.len();
                candidate.add_block(block);
            }
        }
        let active = candidate
            .state
            .active
            .iter()
            .map(|block| block.id)
            .collect::<Vec<_>>();
        candidate.advance(decision.raw_after, decision.rollup_after);
        receipt.retired_blocks = active
            .into_iter()
            .filter(|id| candidate.retired.contains_key(id))
            .collect();
        candidate.maintenance = Some(DurableMaintenance::new(
            &receipt,
            candidate.state.generation,
        ));
        self.publish(&mut state, candidate)?;
        Arc::make_mut(&mut state.head).discard_before(decision.raw_after);
        state.last_maintenance = Some(decision);
        receipt.final_gen = state.view.state.generation;
        Ok(receipt)
    }

    pub fn inspect_view(&self) -> Result<Inspect> {
        let mut state = self.available()?;
        self.inspect_locked(&mut state)
    }

    pub fn collect(&self) -> Result<Vec<BlockId>> {
        let mut state = self.available()?;
        let inspection = self.inspect_locked(&mut state)?;
        let mut removed = Vec::new();
        for (kind, id) in inspection.reclaimable {
            self.hit(FaultPoint::BeforeUnlink)?;
            if self.files.unlink_retired(kind, id)? {
                removed.push(id);
            }
        }
        Ok(removed)
    }

    pub fn audit_storage(&self) -> Result<StorageAudit> {
        let state = self.available()?;
        manifest::validate_live(&self.store, &state.view, &state.catalog, state.sequence)
    }

    pub fn collect_artifacts(&self) -> Result<Vec<Artifact>> {
        let state = self.available()?;
        let generation = state.view.state.generation;
        let inventory = manifest::inventory_artifacts(&self.store.dir, generation)?;
        let mut removed = Vec::new();
        for item in inventory.reclaimable {
            self.hit(FaultPoint::BeforeUnlink)?;
            if manifest::sweep_artifact(&self.store.dir, &item, generation)? {
                removed.push(item);
            }
        }
        Ok(removed)
    }

    fn inspect_locked(&self, state: &mut State) -> Result<Inspect> {
        let active: BTreeSet<_> = state
            .view
            .state
            .active
            .iter()
            .map(|block| (block.id, block.kind.name()))
            .collect();
        let mut pins = Vec::new();
        let mut protected = BTreeSet::new();
        state.pinned.retain(|weak| {
            let Some(view) = weak.upgrade() else {
                return false;
            };
            pins.push(view.state.generation);
            for block in &view.state.active {
                protected.insert((block.id, block.kind.name()));
            }
            true
        });
        let mut retired = Vec::new();
        let mut orphaned = Vec::new();
        let mut reclaimable = Vec::new();
        for (kind, id) in self.files.inventory()? {
            if active.contains(&(id, kind.name())) {
                continue;
            }
            if state.view.retired.get(&id) == Some(&kind) {
                retired.push((kind, id));
            } else {
                orphaned.push((kind, id));
            }
            if !protected.contains(&(id, kind.name())) {
                reclaimable.push((kind, id));
            }
        }
        let artifacts =
            manifest::inventory_artifacts(&self.store.dir, state.view.state.generation)?;
        Ok(Inspect {
            view: state.view.state.clone(),
            head_rows: state.head.all().count(),
            visible_sequence: state.sequence,
            known_series: state.catalog.len(),
            prior_manifest_count: artifacts.prior_manifest_count,
            staged: artifacts.reclaimable,
            replayed_batches: state.replayed_batches,
            removed_torn_wal_tail: state.truncated_wal,
            pinned_old_generations: pins,
            retired,
            orphaned,
            reclaimable,
            last_maintenance: state.last_maintenance.clone(),
            last_committed_maintenance: state.view.maintenance.clone(),
        })
    }

    fn allocate(&self, view: &View) -> Result<BlockId> {
        let durable = view
            .highest_block
            .checked_add(1)
            .ok_or(Error::Limit("block ID"))?;
        Ok(self.files.next_id()?.max(durable))
    }

    fn publish(&self, state: &mut State, candidate: View) -> Result<()> {
        manifest::validate_publication(&state.view, &candidate, state.sequence)?;
        self.store.save_candidate(&candidate)?;
        self.hit(FaultPoint::BeforeCurrent)?;
        if let Err(error) = self
            .store
            .publish_current(&candidate)
            .and_then(|()| self.hit(FaultPoint::AfterCurrent))
        {
            state.poisoned = true;
            return Err(error);
        }
        if Arc::strong_count(&state.view) > 1 {
            state.pinned.push(Arc::downgrade(&state.view));
        }
        state.pinned.retain(|item| item.strong_count() > 0);
        state.view = Arc::new(candidate);
        Ok(())
    }

    fn hit(&self, point: FaultPoint) -> Result<()> {
        self.faults
            .hit(point)
            .map_err(|_| Error::Injected(point.name()))
    }

    fn available(&self) -> Result<MutexGuard<'_, State>> {
        let guard = self.state.lock().map_err(|_| Error::Unavailable)?;
        if guard.poisoned {
            Err(Error::Unavailable)
        } else {
            Ok(guard)
        }
    }

    fn new(
        store: Store,
        journal: Journal,
        state: State,
        clock: Arc<dyn Clock>,
        faults: Arc<dyn FaultInjector>,
    ) -> Self {
        let files = BlockFiles::new(&store.dir, state.view.store);
        Self {
            store,
            files,
            journal,
            state: Mutex::new(state),
            clock,
            faults,
        }
    }
}

impl Snapshot {
    pub fn explain_window(&self, span: Span, options: &QueryOptions) -> Result<QueryPlan> {
        query::explain(self, span, options)
    }

    pub fn view(&self) -> &RetentionView {
        &self.view.state
    }
    pub fn visible_sequence(&self) -> u64 {
        self.sequence
    }

    pub fn scan_raw(&self, span: Span, options: &QueryOptions) -> Result<RawResult> {
        query::raw(self, span, options)
    }

    pub fn run_window(&self, span: Span, options: &QueryOptions) -> Result<WindowResult> {
        query::windows(self, span, options)
    }
}

impl State {
    fn new(
        view: View,
        catalog: Catalog,
        head: Head,
        sequence: u64,
        replayed_batches: usize,
        truncated_wal: bool,
    ) -> Self {
        Self {
            view: Arc::new(view),
            catalog: Arc::new(catalog),
            head: Arc::new(head),
            sequence,
            pinned: Vec::new(),
            truncated_wal,
            replayed_batches,
            last_maintenance: None,
            poisoned: false,
        }
    }
}

fn apply_batch(catalog: &mut Catalog, head: &mut Head, batch: Batch, floor: i64) {
    for series in batch.catalog {
        catalog.install(series);
    }
    for sample in batch.samples {
        if sample.time >= floor {
            head.insert(sample);
        }
    }
}
