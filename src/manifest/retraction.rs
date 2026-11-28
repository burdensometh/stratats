use crate::{
    series::{Catalog, Series, SeriesId, SeriesKey},
    wire::{Decode, Encode},
    QueryOptions, Result, Sample, Span,
};

/// A durable record that hides samples of one series inside one time range.
///
/// Only samples written through `through` are hidden. Later writes with a
/// greater batch sequence may reuse the same millisecond and remain visible,
/// and a read view pinned before the retraction keeps its original rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retraction {
    pub series: SeriesId,
    pub span: Span,
    pub through: u64,
}

impl Retraction {
    pub fn hides(self, sample: &Sample) -> bool {
        self.series == sample.series
            && self.span.contains(sample.time)
            && sample.stamp.batch_seq <= self.through
    }

    pub(crate) fn encode(&self, out: &mut Encode) {
        out.u64(self.series);
        out.span(self.span);
        out.u64(self.through);
    }

    pub(crate) fn decode(input: &mut Decode<'_>) -> Result<Self> {
        let series = input.u64()?;
        let span = input.span()?;
        let through = input.u64()?;
        if series == 0 || through == 0 {
            return Err(input.bad("invalid retraction identity"));
        }
        Ok(Self {
            series,
            span,
            through,
        })
    }
}

/// Whether any accepted retraction hides this exact stored version.
pub(crate) fn hides_any(retractions: &[Retraction], sample: &Sample) -> bool {
    retractions.iter().any(|item| item.hides(sample))
}

/// The result of an accepted retraction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetractReceipt {
    /// Manifest generation published by the retraction.
    pub generation: u64,
    /// Highest write sequence hidden by this retraction. Later writes may reuse
    /// the same millisecond and are visible.
    pub through: u64,
    /// Existing series that the request covered, in canonical order.
    pub series: Vec<Series>,
    /// Distinct `(series, time)` points that this request hid across every
    /// overlapping raw block and the write head.
    pub removed: usize,
    /// The complete durable retraction set that applies after this call.
    pub retractions: Vec<Retraction>,
}

pub type RetractionReceipt = RetractReceipt;
pub type WithdrawReceipt = RetractReceipt;

impl RetractReceipt {
    /// Stable series IDs covered by this request, in canonical order.
    pub fn series_ids(&self) -> Vec<SeriesId> {
        self.series.iter().map(|entry| entry.id).collect()
    }
}

/// A target selector for [`crate::Engine::retract`].
///
/// Every implementation names existing series; a retraction never creates new
/// series identity, and an unmatched selector rejects the whole request.
pub trait RetractTarget {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>>;
}

fn existing(catalog: &Catalog, id: SeriesId) -> Result<SeriesId> {
    if catalog.key(id).is_some() {
        Ok(id)
    } else {
        Err(crate::Error::Invalid(format!(
            "retraction names unknown series {id}"
        )))
    }
}

fn key_id(catalog: &Catalog, key: &SeriesKey) -> Result<SeriesId> {
    catalog
        .id(key)
        .ok_or_else(|| crate::Error::Invalid("retraction names an unknown series".to_owned()))
}

fn select(catalog: &Catalog, options: &QueryOptions) -> Result<Vec<SeriesId>> {
    options.validate()?;
    let (series, _) = catalog.match_series(options.metric.as_deref(), &options.labels);
    if series.is_empty() {
        return Err(crate::Error::Invalid(
            "retraction selected no existing series".to_owned(),
        ));
    }
    Ok(series.into_iter().map(|entry| entry.id).collect())
}

impl RetractTarget for SeriesId {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        Ok(vec![existing(catalog, *self)?])
    }
}

impl RetractTarget for SeriesKey {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        Ok(vec![key_id(catalog, self)?])
    }
}

impl RetractTarget for &SeriesKey {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        Ok(vec![key_id(catalog, self)?])
    }
}

impl RetractTarget for Series {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        if catalog.key(self.id) == Some(&self.key) {
            Ok(vec![self.id])
        } else {
            Err(crate::Error::Invalid(
                "retraction names an unknown series".to_owned(),
            ))
        }
    }
}

impl RetractTarget for &Series {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        (*self).retract_ids(catalog)
    }
}

impl RetractTarget for QueryOptions {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        select(catalog, self)
    }
}

impl RetractTarget for &QueryOptions {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        select(catalog, self)
    }
}

impl RetractTarget for &str {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        select(catalog, &QueryOptions::metric(*self))
    }
}

impl RetractTarget for String {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        select(catalog, &QueryOptions::metric(self.clone()))
    }
}

impl RetractTarget for [SeriesKey] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.iter().map(|key| key_id(catalog, key)).collect()
    }
}

impl RetractTarget for &[SeriesKey] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        (**self).retract_ids(catalog)
    }
}

impl RetractTarget for Vec<SeriesKey> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

impl RetractTarget for &Vec<SeriesKey> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

impl RetractTarget for [SeriesId] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.iter().map(|id| existing(catalog, *id)).collect()
    }
}

impl RetractTarget for &[SeriesId] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        (**self).retract_ids(catalog)
    }
}

impl RetractTarget for Vec<SeriesId> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

impl RetractTarget for &Vec<SeriesId> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

impl RetractTarget for [Series] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.iter()
            .map(|series| {
                if catalog.key(series.id) == Some(&series.key) {
                    Ok(series.id)
                } else {
                    Err(crate::Error::Invalid(
                        "retraction names an unknown series".to_owned(),
                    ))
                }
            })
            .collect()
    }
}

impl RetractTarget for &[Series] {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        (**self).retract_ids(catalog)
    }
}

impl RetractTarget for Vec<Series> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

impl RetractTarget for &Vec<Series> {
    fn retract_ids(&self, catalog: &Catalog) -> Result<Vec<SeriesId>> {
        self.as_slice().retract_ids(catalog)
    }
}

/// One argument of [`crate::Engine::retract`].
///
/// Exactly one argument supplies the time span and the other supplies the
/// existing series, so both natural call orders work:
/// `retract(span, &key)` and `retract(&key, span)`.
pub trait RetractArg {
    fn retract_span(&self) -> Option<Span>;
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>>;
}

impl RetractArg for Span {
    fn retract_span(&self) -> Option<Span> {
        Some(*self)
    }
    fn retract_selection(&self, _: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        None
    }
}

impl RetractArg for &Span {
    fn retract_span(&self) -> Option<Span> {
        Some(**self)
    }
    fn retract_selection(&self, _: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        None
    }
}

macro_rules! target_arg {
    ($($target:ty),+ $(,)?) => {
        $(
            impl RetractArg for $target {
                fn retract_span(&self) -> Option<Span> {
                    None
                }
                fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
                    Some(RetractTarget::retract_ids(self, catalog))
                }
            }
        )+
    };
}

target_arg!(
    SeriesId,
    SeriesKey,
    &SeriesKey,
    Series,
    &Series,
    QueryOptions,
    &QueryOptions,
    [SeriesKey],
    &[SeriesKey],
    Vec<SeriesKey>,
    [SeriesId],
    &[SeriesId],
    Vec<SeriesId>,
    [Series],
    &[Series],
    Vec<Series>,
);

impl RetractArg for &Vec<SeriesKey> {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(*self, catalog))
    }
}

impl RetractArg for &Vec<Series> {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(*self, catalog))
    }
}

impl RetractArg for &Vec<SeriesId> {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(*self, catalog))
    }
}

impl RetractArg for &str {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self, catalog))
    }
}

impl RetractArg for String {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self, catalog))
    }
}

impl RetractArg for str {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(select(catalog, &QueryOptions::metric(self)))
    }
}

impl<const N: usize> RetractArg for [SeriesKey; N] {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self.as_slice(), catalog))
    }
}

impl<const N: usize> RetractArg for [SeriesId; N] {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self.as_slice(), catalog))
    }
}

impl<const N: usize> RetractArg for &[SeriesKey; N] {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self.as_slice(), catalog))
    }
}

impl<const N: usize> RetractArg for &[SeriesId; N] {
    fn retract_span(&self) -> Option<Span> {
        None
    }
    fn retract_selection(&self, catalog: &Catalog) -> Option<Result<Vec<SeriesId>>> {
        Some(RetractTarget::retract_ids(self.as_slice(), catalog))
    }
}

/// Split the two arguments into a validated span and selected series.
pub(crate) fn resolve(
    left: &(impl RetractArg + ?Sized),
    right: &(impl RetractArg + ?Sized),
    catalog: &Catalog,
) -> Result<(Span, Vec<SeriesId>)> {
    fn finish(
        span: Span,
        target: &(impl RetractArg + ?Sized),
        catalog: &Catalog,
    ) -> Result<(Span, Vec<SeriesId>)> {
        let ids = target.retract_selection(catalog).ok_or_else(|| {
            crate::Error::Invalid(
                "retract expects exactly one time span and one series selector".to_owned(),
            )
        })??;
        if ids.is_empty() {
            return Err(crate::Error::Invalid(
                "retraction selected no existing series".to_owned(),
            ));
        }
        let mut ids = ids;
        ids.sort_unstable();
        ids.dedup();
        Ok((span, ids))
    }
    match (left.retract_span(), right.retract_span()) {
        (Some(span), None) => finish(span, right, catalog),
        (None, Some(span)) => finish(span, left, catalog),
        _ => Err(crate::Error::Invalid(
            "retract expects exactly one time span and one series selector".to_owned(),
        )),
    }
}

/// Sort retractions into canonical durable order and drop exact repeats.
pub(crate) fn normalise(mut items: Vec<Retraction>) -> Vec<Retraction> {
    items.sort_unstable_by_key(|item| (item.series, item.span.start, item.span.end, item.through));
    items.dedup();
    items
}

/// Validate the durable retraction table.
///
/// The durable catalog can lag the write-ahead log, so a retraction may name a
/// series that only becomes durable when its WAL batch is later flushed. The
/// live existence check therefore happens after replay in [`crate::Engine`];
/// here we only enforce canonical order and the managed time domain.
pub(crate) fn validate(items: &[Retraction], history_start: i64) -> Result<()> {
    let mut prior: Option<(SeriesId, i64, i64, u64)> = None;
    for item in items {
        item.span.validate()?;
        if item.span.start < history_start {
            return Err(crate::Error::Invalid(
                "retraction is outside the managed time domain".to_owned(),
            ));
        }
        let key = (item.series, item.span.start, item.span.end, item.through);
        if prior.is_some_and(|previous| previous >= key) {
            return Err(crate::Error::Invalid(
                "retractions are not in canonical order".to_owned(),
            ));
        }
        prior = Some(key);
    }
    Ok(())
}

/// Check the retraction table against the fully recovered live catalog.
pub(crate) fn validate_live(
    items: &[Retraction],
    catalog: &Catalog,
    visible: u64,
    history_start: i64,
) -> Result<()> {
    validate(items, history_start)?;
    for item in items {
        if catalog.key(item.series).is_none() || item.through > visible {
            return Err(crate::Error::corrupt(
                "manifest",
                0,
                "retraction names an unknown series or future write sequence",
            ));
        }
    }
    Ok(())
}
