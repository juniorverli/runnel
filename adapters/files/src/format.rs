//! Supported file formats and per-stream format options for the `files` source family.

/// File formats the `files` source family decodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Format {
    #[default]
    Parquet,
    Csv,
    Json,
    Jsonl,
    Avro,
    Orc,
    Xlsx,
}

impl Format {
    /// Every format supported by `kind: files`.
    pub const ALL: [Self; 7] = [
        Self::Parquet,
        Self::Csv,
        Self::Json,
        Self::Jsonl,
        Self::Avro,
        Self::Orc,
        Self::Xlsx,
    ];

    /// Parses the `format` field of a `kind: files` document.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "parquet" => Some(Self::Parquet),
            "csv" => Some(Self::Csv),
            "json" => Some(Self::Json),
            "jsonl" => Some(Self::Jsonl),
            "avro" => Some(Self::Avro),
            "orc" => Some(Self::Orc),
            "xlsx" => Some(Self::Xlsx),
            _ => None,
        }
    }

    /// Canonical format name written in `kind: files`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Jsonl => "jsonl",
            Self::Avro => "avro",
            Self::Orc => "orc",
            Self::Xlsx => "xlsx",
        }
    }

    /// File extensions recognized for this format (lower-case, with leading dot).
    #[must_use]
    pub const fn extensions(self) -> &'static [&'static str] {
        match self {
            Self::Parquet => &[".parquet"],
            Self::Csv => &[".csv"],
            Self::Json => &[".json", ".jsonl", ".ndjson"],
            Self::Jsonl => &[".jsonl", ".ndjson", ".json"],
            Self::Avro => &[".avro"],
            Self::Orc => &[".orc"],
            Self::Xlsx => &[".xlsx"],
        }
    }

    /// Whether `file_name` (the last path segment) matches this format's extensions.
    #[must_use]
    pub fn matches_file_name(self, file_name: &str) -> bool {
        let lower = file_name.to_ascii_lowercase();
        self.extensions()
            .iter()
            .any(|ext| lower.len() > ext.len() && lower.ends_with(ext))
    }
}

/// Optional format-specific settings carried per stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatOptions {
    /// Field delimiter byte for CSV files (default `,`).
    pub delimiter: u8,
    /// Worksheet name for Excel `.xlsx` files (default: first worksheet).
    pub sheet: Option<String>,
}

impl Default for FormatOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            sheet: None,
        }
    }
}
