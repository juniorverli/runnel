//! `runnel-transform develop`: develop Runnel Transform SQL against a local Parquet file. One Parquet file in, one SQL
//! file, a printed table or a Parquet file out. It reads no connection and touches no cloud
//! storage: `runnel-transform run` is the production command.

use runnel_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS};
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use arrow::array::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use clap::Args;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use runnel_transform::Limits;

#[derive(Args)]
pub struct DevelopArgs {
    /// Local Parquet file, read as the input relation.
    #[arg(long)]
    input: PathBuf,
    /// SQL file holding one SELECT. The output table is named after the file: orders.sql gives orders.
    #[arg(long)]
    sql: PathBuf,
    /// Write the result to this Parquet file instead of printing a table.
    #[arg(long)]
    output: Option<PathBuf>,
    /// Name of the input relation in the SQL.
    #[arg(long, default_value = "raw")]
    relation: String,
    /// Largest input and working memory, in bytes.
    #[arg(long, default_value_t = 1 << 30)]
    max_memory_bytes: u64,
    /// Largest number of input rows.
    #[arg(long, default_value_t = 10_000_000)]
    max_input_rows: u64,
}

/// Runs the command and returns its exit code: 0, or 1 after one `transform:` line on standard error.
pub fn develop(args: &DevelopArgs) -> ExitCode {
    match run_command(args) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => {
            eprintln!("transform: {message}");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}

fn run_command(args: &DevelopArgs) -> Result<(), String> {
    let batches = read_parquet(&args.input)
        .map_err(|e| format!("cannot read input {}: {e}", args.input.display()))?;
    let sql = std::fs::read_to_string(&args.sql)
        .map_err(|e| format!("cannot read SQL file {}: {e}", args.sql.display()))?;
    let name = args
        .sql
        .file_stem()
        .and_then(|stem| stem.to_str())
        .ok_or_else(|| "the SQL file name is not valid UTF-8".to_string())?
        .to_string();

    let inputs = BTreeMap::from([(args.relation.clone(), batches)]);
    let limits = Limits {
        max_memory_bytes: args.max_memory_bytes,
        max_input_rows: args.max_input_rows,
        max_input_bytes: args.max_memory_bytes,
    };
    let mut result = runnel_transform::run(&inputs, &[(name.as_str(), sql.as_str())], &limits)
        .map_err(|e| e.to_string())?;
    let batches = result.remove(&name).unwrap_or_default();

    match &args.output {
        Some(path) => write_parquet(path, &batches),
        None => {
            let table = pretty_format_batches(&batches).map_err(|e| e.to_string())?;
            println!("{table}");
            Ok(())
        }
    }
}

fn read_parquet(path: &Path) -> Result<Vec<RecordBatch>, Box<dyn Error>> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(reader.collect::<Result<Vec<_>, _>>()?)
}

fn write_parquet(path: &Path, batches: &[RecordBatch]) -> Result<(), String> {
    let first = batches
        .first()
        .ok_or_else(|| "the result has no batches".to_string())?;
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file =
        File::create(path).map_err(|e| format!("cannot create output {}: {e}", path.display()))?;
    let mut writer =
        ArrowWriter::try_new(file, first.schema(), Some(props)).map_err(|e| e.to_string())?;
    for batch in batches {
        writer.write(batch).map_err(|e| e.to_string())?;
    }
    writer.close().map_err(|e| e.to_string())?;
    Ok(())
}
