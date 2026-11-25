use std::{error, fmt, io};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Invalid(String),
    Limit(&'static str),
    Io {
        action: &'static str,
        path: String,
        reason: String,
    },
    Corrupt {
        file: String,
        offset: u64,
        reason: String,
    },
    InUse,
    Exists,
    Unavailable,
    TooLate {
        time: i64,
        floor: i64,
    },
    StalePlan,
    Injected(&'static str),
}

impl Error {
    pub(crate) fn io(action: &'static str, path: &std::path::Path, err: io::Error) -> Self {
        Self::Io {
            action,
            path: path.display().to_string(),
            reason: err.to_string(),
        }
    }

    pub(crate) fn corrupt(file: &str, offset: u64, reason: impl Into<String>) -> Self {
        Self::Corrupt {
            file: file.to_owned(),
            offset,
            reason: reason.into(),
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "INVALID",
            Self::Limit(_) => "LIMIT",
            Self::Io { .. } => "IO",
            Self::Corrupt { .. } => "CORRUPT",
            Self::InUse => "IN_USE",
            Self::Exists => "EXISTS",
            Self::Unavailable => "UNAVAILABLE",
            Self::TooLate { .. } => "TOO_LATE",
            Self::StalePlan => "STALE_PLAN",
            Self::Injected(_) => "INJECTED",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => out.write_str(reason),
            Self::Limit(limit) => write!(out, "limit exceeded: {limit}"),
            Self::Io {
                action,
                path,
                reason,
            } => write!(out, "{action} {path}: {reason}"),
            Self::Corrupt {
                file,
                offset,
                reason,
            } => write!(out, "{file}:{offset}: {reason}"),
            Self::InUse => out.write_str("database directory is already open"),
            Self::Exists => out.write_str("a durable database already occupies this directory"),
            Self::Unavailable => out.write_str("the database must be reopened"),
            Self::TooLate { time, floor } => {
                write!(out, "sample at {time} is below raw floor {floor}")
            }
            Self::StalePlan => out.write_str("maintenance input changed before publication"),
            Self::Injected(name) => write!(out, "fault at {name}"),
        }
    }
}
impl error::Error for Error {}
