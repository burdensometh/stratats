use crate::{
    blocks::{BlockId, Statistics},
    Error, Result, Sample, Series, SeriesId, Span,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Raw,
    Rollup,
    Uncovered,
}

impl Coverage {
    pub fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Rollup => "rollup",
            Self::Uncovered => "uncovered",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoverageSpan {
    pub span: Span,
    pub coverage: Coverage,
    pub gap: Option<super::Gap>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryOptions {
    pub metric: Option<String>,
    pub labels: Vec<super::Predicate>,
}

impl QueryOptions {
    pub fn metric(metric: impl Into<String>) -> Self {
        Self {
            metric: Some(metric.into()),
            labels: Vec::new(),
        }
    }

    pub fn with(mut self, predicate: super::Predicate) -> Self {
        self.labels.push(predicate);
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.labels.len() > 64 {
            return Err(Error::Limit("label predicates"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadEvidence {
    pub view_gen: u64,
    pub visible_sequence: u64,
    pub examined_series: usize,
    pub blocks: Vec<BlockId>,
    pub pages: usize,
    pub bytes: u64,
    pub decoded_raw: usize,
    pub eligible_raw: usize,
    pub eligible_head: usize,
    pub winner_count: usize,
    pub shadowed_versions: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawResult {
    pub series: Vec<Series>,
    pub rows: Vec<Sample>,
    pub coverage: Vec<CoverageSpan>,
    pub evidence: ReadEvidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub series: SeriesId,
    pub bucket_start: i64,
    pub span: Span,
    pub coverage: Coverage,
    pub stats: Option<Statistics>,
    pub rollup_block: Option<BlockId>,
    pub gap: Option<super::Gap>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueActivity {
    pub value: String,
    pub series: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityResult {
    pub series: Vec<Series>,
    pub name: String,
    pub values: Vec<ValueActivity>,
    pub unknown: Vec<CoverageSpan>,
    pub evidence: ReadEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowResult {
    pub series: Vec<Series>,
    pub windows: Vec<Window>,
    pub evidence: ReadEvidence,
}
