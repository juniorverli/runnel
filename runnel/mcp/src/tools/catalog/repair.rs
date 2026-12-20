//! The four `runnel repair` tools of the catalog. A repair is proven on `gcs`, `local`, `s3`, `azure_blob`, `duckdb`,
//! `postgres`, `mysql` and `mssql` and experimental on `snowflake` and `redshift`: see `docs/reference/repair.md`.
use super::*;

pub(super) const REPAIR_PLAN: Tool = command_tool!(
    "repair_plan",
    "Run `runnel repair plan --json`: resolve the range, windows, deduplication and counts of one stream's repair behind the live cursor and print the `run_arguments` that run it. It writes nothing: it reads the commit pointer of the destination (`gcs`, `local`, `s3` or `azure_blob`) or the stream's table (`duckdb`, `postgres`, `mysql` or `mssql`), and with `count` set to `source` it also sends requests to the source. `snowflake` and `redshift` take part too and are experimental: only fakes have exercised them. Any other destination type is refused with RNL-REPAIR-DESTINATION-UNSUPPORTED.",
    Class::Read,
    true,
    None,
    ["repair", "plan"],
    [
        required("pipeline", Kind::Pipeline(Use::Write), PIPELINE),
        required(
            "stream",
            Kind::Text,
            "The stream: its name, or `namespace/name`."
        ),
        optional(
            "from",
            Kind::Text,
            "First instant of the range, included. Default the stream's start date."
        ),
        optional(
            "to",
            Kind::Text,
            "Instant the range ends before, excluded. Default the live cursor."
        ),
        optional(
            "dedup",
            Kind::Choice(&["replace", "skip_existing", "when_changed"]),
            "Which rows of a window are written. Default `skip_existing` with a primary key, else `replace`. Leave it out for an append_deduped stream: its own rule decides, and any value is refused."
        ),
        optional(
            "step",
            Kind::Text,
            "Length of one window, an ISO 8601 duration. Default the manifest's step, else `P1D`."
        ),
        optional(
            "allow_before_start_date",
            Kind::Boolean,
            "Allow a range that starts before the stream's start date."
        ),
        optional(
            "client_side_range",
            Kind::Boolean,
            "For an API that takes no window start or end: read each partition to the present in one window and keep only the rows of the range. Use it when the plan says the stream sends no window bound."
        ),
        optional(
            "count",
            Kind::Choice(&["metadata", "data", "source"]),
            "Where the counts per day come from. Default `metadata`; `source` reads the range from the source."
        ),
        optional(
            "low_ratio",
            Kind::Text,
            "A day with rows is `low` under this fraction of the median of the days that have rows. Default 0.5."
        ),
    ],
    [],
    ["--json"]
);

/// The class of a table repair that can delete or replace committed rows: it needs the typed
/// confirmation and counts against the destructive-call budget.
pub(crate) const REPAIR_REPLACE: Class = Class::Deletes {
    effect: "repair_replace",
    scope: Some("stream"),
};

/// Whether the `dedup` argument of `repair_run` replaces rows (`replace`, `when_changed`, or none
/// at all, which an `append_deduped` stream takes and merges by its own rule).
pub(crate) fn replaces_rows(arguments: &Map<String, Value>) -> bool {
    matches!(
        arguments.get("dedup").and_then(Value::as_str),
        None | Some("replace" | "when_changed")
    )
}

pub(super) const REPAIR_RUN: Tool = command_tool!(
    "repair_run",
    "Run `runnel repair run --json`: extract the range of one stream again, behind the live cursor, and commit it window by window with its own state. This writes to the destination (`gcs`, `local`, `s3`, `azure_blob`, or the stream's table in `duckdb`, `postgres`, `mysql` or `mssql`; `snowflake` and `redshift` are experimental: only fakes have exercised them) and never moves the live cursor. Take every argument from the `run_arguments` of `repair_plan`.",
    Class::Writes("writes_destination"),
    true,
    None,
    ["repair", "run"],
    [
        required("pipeline", Kind::Pipeline(Use::Write), PIPELINE),
        required(
            "stream",
            Kind::Text,
            "The stream: its name, or `namespace/name`."
        ),
        required("from", Kind::Text, "First instant of the range, included."),
        required("to", Kind::Text, "Instant the range ends before, excluded."),
        optional(
            "dedup",
            Kind::Choice(&["replace", "skip_existing", "when_changed"]),
            "Which rows of a window are written. Leave it out for an append_deduped stream: its own rule decides, and any value is refused."
        ),
        required(
            "step",
            Kind::Text,
            "Length of one window, an ISO 8601 duration."
        ),
        optional(
            "allow_before_start_date",
            Kind::Boolean,
            "Allow a range that starts before the stream's start date."
        ),
        optional(
            "client_side_range",
            Kind::Boolean,
            "For an API that takes no window start or end: read each partition to the present in one window and keep only the rows of the range. Use it when the plan says the stream sends no window bound."
        ),
        optional(
            "max_runs",
            Kind::Integer { min: 1, max: 1000 },
            "Runs in all, up to 1000, while each succeeds and windows remain. Default 1."
        ),
        optional(
            "confirm",
            Kind::Confirm,
            "Required for replace and when_changed, and when dedup is left out: <pipeline id>:repair_replace:<stream>."
        ),
    ],
    [],
    ["--json"]
);

pub(super) const REPAIR_LIST: Tool = command_tool!(
    "repair_list",
    "Run `runnel repair list --json`: the open and complete repairs of a pipeline, read from the commit pointer of its destination (kept in the control table of a table destination). It writes nothing and reads no source.",
    Class::Read,
    true,
    None,
    ["repair", "list"],
    [DESTINATION_PIPELINE],
    [],
    ["--json"]
);

pub(super) const REPAIR_ABANDON: Tool = command_tool!(
    "repair_abandon",
    "Run `runnel repair abandon --json <id>`: end one repair. Its committed windows stay and its range is released. This changes the repair state in the commit pointer of the destination (kept in the control table of a table destination).",
    Class::Writes("changes_state"),
    true,
    None,
    ["repair", "abandon"],
    [
        DESTINATION_PIPELINE,
        required(
            "id",
            Kind::Text,
            "The repair's ID, as `repair_list` prints it."
        ),
    ],
    ["id"],
    ["--json"]
);
