use crate::{
    wire::{Decode, Encode, MAX_FILE},
    Result, Span,
};

pub type BlockId = u64;
pub(crate) const MAX_BLOCKS: usize = 1_000_000;
pub(crate) const MAX_RECORDS: usize = 10_000_000;
pub(crate) const PAGE_ROWS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Raw,
    Rollup,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Rollup => "rollup",
        }
    }

    pub(crate) fn encode(self, output: &mut Encode) {
        output.byte(match self {
            Self::Raw => 1,
            Self::Rollup => 2,
        });
    }

    pub(crate) fn decode(input: &mut Decode<'_>) -> Result<Self> {
        match input.byte()? {
            1 => Ok(Self::Raw),
            2 => Ok(Self::Rollup),
            _ => Err(input.bad("invalid block type")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockRef {
    pub id: BlockId,
    pub kind: Kind,
    pub span: Span,
    pub rows: usize,
    pub pages: usize,
    pub source_sequence: u64,
    pub bytes: u64,
    pub digest: u64,
    pub source_blocks: Vec<BlockId>,
    /// Retention classes whose data this block carries. v1 manifests omit
    /// this field, so decoded legacy blocks hold exactly the default class.
    /// Sorted and deduplicated.
    pub classes: Vec<String>,
}

impl BlockRef {
    pub fn name(&self) -> String {
        name(self.kind, self.id)
    }

    /// v1 descriptor layout, without the class list.
    pub(crate) fn encode(&self, writer: &mut Encode) -> Result<()> {
        self.encode_versioned(writer, false)
    }

    pub(crate) fn encode_versioned(&self, writer: &mut Encode, v2: bool) -> Result<()> {
        writer.u64(self.id);
        self.kind.encode(writer);
        writer.span(self.span);
        writer.count(self.rows)?;
        writer.count(self.pages)?;
        writer.u64(self.source_sequence);
        writer.u64(self.bytes);
        writer.u64(self.digest);
        writer.count(self.source_blocks.len())?;
        for id in &self.source_blocks {
            writer.u64(*id);
        }
        if v2 {
            writer.count(self.classes.len())?;
            for class in &self.classes {
                writer.str(class)?;
            }
        }
        Ok(())
    }

    pub(crate) fn decode(reader: &mut Decode<'_>) -> Result<Self> {
        Self::decode_versioned(reader, false)
    }

    pub(crate) fn decode_versioned(reader: &mut Decode<'_>, v2: bool) -> Result<Self> {
        let id = reader.u64()?;
        let kind = Kind::decode(reader)?;
        let span = reader.span()?;
        let rows = reader.count(MAX_RECORDS)?;
        let pages = reader.count(MAX_RECORDS / PAGE_ROWS + 1)?;
        let source_sequence = reader.u64()?;
        let bytes = reader.u64()?;
        let digest = reader.u64()?;
        let mut source_blocks = Vec::new();
        for _ in 0..reader.count(MAX_BLOCKS)? {
            let id: u64 = reader.u64()?;
            if id == 0 || source_blocks.last().is_some_and(|previous| *previous >= id) {
                return Err(reader.bad("noncanonical block provenance"));
            }
            source_blocks.push(id);
        }
        let mut classes = Vec::new();
        if v2 {
            let mut previous: Option<String> = None;
            for _ in 0..reader.count(MAX_BLOCKS)? {
                let class = reader.str(64)?;
                if previous.as_deref().is_some_and(|prior| prior >= class.as_str()) {
                    return Err(reader.bad("block class list must be sorted and unique"));
                }
                previous = Some(class.clone());
                classes.push(class);
            }
        } else {
            classes.push(String::new());
        }
        if id == 0
            || bytes > MAX_FILE as u64
            || pages != rows.div_ceil(PAGE_ROWS)
            || (kind == Kind::Raw
                && (rows == 0 || !source_blocks.is_empty() || source_sequence == 0))
            || source_blocks.iter().any(|source| *source >= id)
            || v2 && classes.is_empty()
        {
            return Err(reader.bad("invalid block descriptor"));
        }
        Ok(Self {
            id,
            kind,
            span,
            rows,
            pages,
            source_sequence,
            bytes,
            digest,
            source_blocks,
            classes,
        })
    }
}

pub(crate) fn name(kind: Kind, id: BlockId) -> String {
    format!("{}-{id:016x}.blk.v1", kind.name())
}

pub(crate) fn from_name(path: &str) -> Option<(Kind, BlockId)> {
    let raw = path.strip_suffix(".blk.v1")?;
    let (kind, value) = raw.split_once('-')?;
    let kind = match kind {
        "raw" => Kind::Raw,
        "rollup" => Kind::Rollup,
        _ => return None,
    };
    let id = u64::from_str_radix(value, 16).ok()?;
    (id > 0 && name(kind, id) == path).then_some((kind, id))
}
