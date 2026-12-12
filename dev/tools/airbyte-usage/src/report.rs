//! Aggregation, rendering, rerun diffs, and matrix disposition updates.
//! Pure functions over counts; no I/O.

use crate::licence;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::count::{ManifestCounts, SchemaIndex};

pub const FORMAT: &str = "runnel-airbyte-component-usage/v2";
pub const SCHEMA_CDK_VERSION: &str = runnel_core::PINNED_AIRBYTE_CDK_VERSION;
pub const IN_SCOPE_LANGUAGE: &str = "manifest-only";
pub const INVALID_NAME: &str = "(invalid registry name)";
/// The run fails when more than this percentage of in-scope connectors is
/// not counted.
pub const MAX_NOT_COUNTED_PERCENT: u64 = 5;

pub struct Group {
    pub id: &'static str,
    pub title: &'static str,
    pub components: &'static [&'static str],
    pub root_behaviors: &'static [&'static str],
}

/// Component groups and the schema definitions each one covers.
pub const GROUPS: &[Group] = &[
    Group {
        id: "7.1",
        title: "Paginate with cursor tokens and next-page links",
        // `RequestPath` injects a next-page URL as the request path.
        components: &["CursorPagination", "RequestPath"],
        root_behaviors: &[],
    },
    Group {
        id: "7.2",
        title: "Authenticate with OAuth 2.0",
        components: &["OAuthAuthenticator"],
        root_behaviors: &[],
    },
    Group {
        id: "7.3",
        title: "Authenticate with JWT, session tokens, and selective auth",
        components: &[
            "JwtAuthenticator",
            "SessionTokenAuthenticator",
            "SessionTokenRequestApiKeyAuthenticator",
            "SessionTokenRequestBearerAuthenticator",
            "LegacySessionTokenAuthenticator",
            "SelectiveAuthenticator",
        ],
        root_behaviors: &[],
    },
    Group {
        id: "7.4",
        title: "Respect provider rate limits and server-directed backoff",
        components: &[
            "ExponentialBackoffStrategy",
            "WaitTimeFromHeader",
            "WaitUntilTimeFromHeader",
            "HTTPAPIBudget",
            "FixedWindowCallRatePolicy",
            "MovingWindowCallRatePolicy",
            "UnlimitedCallRatePolicy",
            "Rate",
            "HttpRequestRegexMatcher",
        ],
        root_behaviors: &["api_budget"],
    },
    Group {
        id: "7.5",
        title: "Transform and filter records declared in the manifest",
        components: &[
            "AddFields",
            "AddedFieldDefinition",
            "ValueType",
            "RemoveFields",
            "KeysToLower",
            "KeysToSnakeCase",
            "KeysReplace",
            "FlattenFields",
            "DpathFlattenFields",
            "KeyTransformation",
            "RecordFilter",
        ],
        root_behaviors: &[],
    },
    Group {
        id: "7.6",
        title: "Support additional cursor and state-delegation forms",
        components: &["IncrementingCountCursor", "StateDelegatingStream"],
        root_behaviors: &[],
    },
    Group {
        id: "7.7",
        title: "Send GraphQL, form, and plain-text request bodies",
        components: &[
            "RequestBodyGraphQL",
            "RequestBodyGraphQlQuery",
            "RequestBodyUrlEncodedForm",
            "RequestBodyPlainText",
        ],
        root_behaviors: &[],
    },
    Group {
        id: "7.8",
        title: "Decode non-JSON responses",
        components: &[
            "CsvDecoder",
            "JsonlDecoder",
            "XmlDecoder",
            "JsonItemsDecoder",
            "IterableDecoder",
            "GzipDecoder",
            "ZipfileDecoder",
        ],
        root_behaviors: &[],
    },
    Group {
        id: "7.9",
        title: "Run asynchronous export jobs",
        components: &[
            "AsyncRetriever",
            "AsyncJobStatusMap",
            "ResponseToFileExtractor",
        ],
        root_behaviors: &["max_concurrent_async_job_count"],
    },
    Group {
        id: "7.10",
        title: "Discover streams and schemas dynamically",
        components: &[
            "DynamicDeclarativeStream",
            "HttpComponentsResolver",
            "ConfigComponentsResolver",
            "ParametrizedComponentsResolver",
            "ComponentMappingDefinition",
            "StreamConfig",
            "StreamParametersDefinition",
            "DynamicSchemaLoader",
            "SchemaTypeIdentifier",
            "TypesMap",
            "ComplexFieldType",
            "JsonFileSchemaLoader",
            "Schemas",
        ],
        root_behaviors: &["dynamic_streams"],
    },
    Group {
        id: "7.11",
        title: "Query properties and grouped partitions",
        components: &[
            "QueryProperties",
            "PropertiesFromEndpoint",
            "PropertyChunking",
            "GroupByKeyMergeStrategy",
            "JsonSchemaPropertySelector",
            "GroupingPartitionRouter",
            "CombinedExtractor",
            "CombineMode",
        ],
        root_behaviors: &[],
    },
    Group {
        id: "7.12",
        title: "Run streams concurrently within bounds",
        components: &[
            "ConcurrencyLevel",
            "StreamGroup",
            "BlockSimultaneousSyncsAction",
        ],
        root_behaviors: &["concurrency_level", "stream_groups"],
    },
    Group {
        id: "7.13",
        title: "Split failed datetime request windows",
        components: &["RequestWindowSplitting"],
        root_behaviors: &[],
    },
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    High,
    Medium,
    Low,
    Unknown,
}

impl Tier {
    fn from_registry(value: Option<&str>) -> Self {
        match value {
            Some("high") => Tier::High,
            Some("medium") => Tier::Medium,
            Some("low") => Tier::Low,
            _ => Tier::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierCounts {
    pub high: u64,
    pub medium: u64,
    pub low: u64,
    pub unknown: u64,
}

impl TierCounts {
    fn add(&mut self, tier: Tier) {
        match tier {
            Tier::High => self.high += 1,
            Tier::Medium => self.medium += 1,
            Tier::Low => self.low += 1,
            Tier::Unknown => self.unknown += 1,
        }
    }

    fn rank_key(&self) -> (u64, u64, u64) {
        (self.high, self.medium, self.low)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disposition: Option<String>,
    pub connectors: u64,
    pub occurrences: u64,
    pub tiers: TierCounts,
    pub connector_names: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Provenance {
    pub airbyte_commit: String,
    pub registry_url: String,
    pub registry_sha256: String,
    pub fetched_at: String,
    pub schema_cdk_version: String,
    pub schema_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub in_scope: u64,
    pub counted: u64,
    pub not_counted: u64,
    pub in_scope_tiers: TierCounts,
    pub out_of_scope: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupRank {
    pub rank: u64,
    pub group: String,
    pub title: String,
    pub connectors: u64,
    pub tiers: TierCounts,
    pub components_used: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorsUnblockedRank {
    pub rank: u64,
    pub group: String,
    pub title: String,
    pub connectors_unblocked: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotCounted {
    pub connector: String,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Warning {
    pub connector: String,
    pub kind: String,
    pub count: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemDiff {
    pub name: String,
    pub connectors_before: u64,
    pub connectors_after: u64,
    pub occurrences_before: u64,
    pub occurrences_after: u64,
    pub added_connectors: Vec<String>,
    pub removed_connectors: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diff {
    pub previous_commit: String,
    pub previous_registry_sha256: String,
    pub in_scope_before: u64,
    pub in_scope_after: u64,
    pub components: Vec<ItemDiff>,
    pub root_behaviors: Vec<ItemDiff>,
    pub not_in_schema: Vec<ItemDiff>,
    pub group_order_before: Vec<String>,
    pub group_order_after: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub format: String,
    pub provenance: Provenance,
    pub scope: Scope,
    pub group_order: Vec<GroupRank>,
    /// Legacy v2 field. Never emit an acceptance estimate from component counts.
    #[serde(default)]
    pub connectors_unblocked_order: Vec<ConnectorsUnblockedRank>,
    pub components: Vec<Usage>,
    pub root_behaviors: Vec<Usage>,
    pub oauth_grant_types: Vec<Usage>,
    pub oauth_refresh_token_updater: Usage,
    pub not_in_schema: Vec<Usage>,
    /// Components present only in `definitions` entries no stream reaches.
    pub unreferenced_only: Vec<Usage>,
    /// Rejected, non-permanent typed components (other than the root `Spec`)
    /// with usage that no group implements.
    pub uncovered_with_usage: Vec<String>,
    /// Zero-usage, non-permanent rejected components.
    pub deferred_until_requested: Vec<String>,
    pub not_counted: Vec<NotCounted>,
    pub warnings: Vec<Warning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<Diff>,
}

// ---------------------------------------------------------------- registry

pub struct Registry {
    /// In-scope connectors by name (registry `dockerRepository` without the
    /// `airbyte/` prefix). Only connectors whose registry entry states the MIT licence are here.
    pub in_scope: BTreeMap<String, Tier>,
    /// One message per in-scope connector refused for its licence. Nothing of it is fetched.
    pub refused: Vec<String>,
    pub invalid_in_scope: u64,
    pub out_of_scope: BTreeMap<String, u64>,
}

pub fn valid_connector_name(name: &str) -> bool {
    (1..=100).contains(&name.len())
        && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

pub fn parse_registry(bytes: &[u8]) -> Result<Registry, String> {
    let registry: Value =
        serde_json::from_slice(bytes).map_err(|_| "registry is not valid JSON".to_owned())?;
    let sources = registry
        .get("sources")
        .and_then(Value::as_array)
        .ok_or("registry has no `sources` list")?;
    let mut parsed = Registry {
        in_scope: BTreeMap::new(),
        refused: Vec::new(),
        invalid_in_scope: 0,
        out_of_scope: BTreeMap::new(),
    };
    for source in sources {
        let language = source
            .get("language")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        if language != IN_SCOPE_LANGUAGE {
            let label = if valid_connector_name(language) {
                language
            } else {
                "unknown"
            };
            *parsed.out_of_scope.entry(label.to_owned()).or_default() += 1;
            continue;
        }
        let name = source
            .get("dockerRepository")
            .and_then(Value::as_str)
            .and_then(|repository| repository.strip_prefix("airbyte/"))
            .filter(|name| valid_connector_name(name));
        let tier = Tier::from_registry(
            source
                .pointer("/generated/metrics/all/usage")
                .and_then(Value::as_str),
        );
        match name {
            Some(name) if !parsed.in_scope.contains_key(name) => {
                match licence::refusal(name, source.get("license").and_then(Value::as_str)) {
                    Some(message) => parsed.refused.push(message),
                    None => {
                        parsed.in_scope.insert(name.to_owned(), tier);
                    }
                }
            }
            _ => parsed.invalid_in_scope += 1,
        }
    }
    Ok(parsed)
}

// ------------------------------------------------------------------ matrix

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Approved,
    Rejected,
    RejectedPermanent,
    RejectedDeferred,
}

const REJECTED: &str = "Rejected";
const REJECTED_PERMANENT: &str = "Rejected (permanent)";
const REJECTED_DEFERRED: &str = "Rejected (deferred until requested)";

impl Disposition {
    pub fn label(self) -> &'static str {
        match self {
            Disposition::Approved => "Approved",
            Disposition::Rejected => REJECTED,
            Disposition::RejectedPermanent => REJECTED_PERMANENT,
            Disposition::RejectedDeferred => REJECTED_DEFERRED,
        }
    }

    pub(crate) fn classify(cell: &str) -> Option<Self> {
        let cell = cell.trim_start();
        if cell.starts_with("Approved") {
            Some(Disposition::Approved)
        } else if cell.starts_with(REJECTED_PERMANENT) {
            Some(Disposition::RejectedPermanent)
        } else if cell.starts_with(REJECTED_DEFERRED) {
            Some(Disposition::RejectedDeferred)
        } else if cell.starts_with(REJECTED) {
            Some(Disposition::Rejected)
        } else {
            None
        }
    }

    pub(crate) fn not_supported_yet(self) -> bool {
        matches!(self, Disposition::Rejected | Disposition::RejectedDeferred)
    }
}

/// Split a definition row into (`| ID |`, name, disposition cell, rest).
fn split_row(line: &str) -> Option<(&str, String, &str, &str)> {
    if !line.starts_with("| ABM-DEF-") {
        return None;
    }
    let mut cut = line.match_indices('|').map(|(i, _)| i);
    let (_, second, third, fourth) = (cut.next()?, cut.next()?, cut.next()?, cut.next()?);
    let name = line[second + 1..third].trim().trim_matches('`').to_owned();
    Some((
        &line[..third + 1],
        name,
        &line[third + 1..fourth],
        &line[fourth..],
    ))
}

pub fn parse_matrix(text: &str) -> Result<BTreeMap<String, Disposition>, String> {
    let mut rows = BTreeMap::new();
    for line in text.lines() {
        let Some((_, name, cell, _)) = split_row(line) else {
            continue;
        };
        let disposition = Disposition::classify(cell)
            .ok_or_else(|| format!("matrix row for `{name}` has no disposition"))?;
        rows.insert(name, disposition);
    }
    if rows.is_empty() {
        return Err("matrix has no ABM-DEF rows".to_owned());
    }
    Ok(rows)
}

/// Do not silently treat missing or stale matrix rows as supported.
pub fn validate_matrix(
    matrix: &BTreeMap<String, Disposition>,
    schema: &SchemaIndex,
) -> Result<(), String> {
    let rows: BTreeSet<String> = matrix.keys().cloned().collect();
    if &rows != schema.definitions() {
        return Err("matrix definitions do not match the pinned schema".to_owned());
    }
    Ok(())
}

/// Make each non-permanent rejected row read `Rejected (deferred until
/// requested)` exactly when its component is in `deferred`. Approved and
/// permanent rows, and all other text, are left byte-for-byte unchanged.
pub fn update_matrix(text: &str, deferred: &BTreeSet<String>) -> (String, Vec<String>) {
    let mut out = String::with_capacity(text.len() + 1024);
    let mut changed = Vec::new();
    for line in text.split_inclusive('\n') {
        let rewritten = split_row(line).and_then(|(head, name, cell, rest)| {
            let body = cell.trim_start();
            let lead = &cell[..cell.len() - body.len()];
            let replacement = match Disposition::classify(cell)? {
                Disposition::Rejected if deferred.contains(&name) => {
                    format!("{REJECTED_DEFERRED}{}", &body[REJECTED.len()..])
                }
                Disposition::RejectedDeferred if !deferred.contains(&name) => {
                    format!("{REJECTED}{}", &body[REJECTED_DEFERRED.len()..])
                }
                _ => return None,
            };
            changed.push(name);
            Some(format!("{head}{lead}{replacement}{rest}"))
        });
        out.push_str(rewritten.as_deref().unwrap_or(line));
    }
    (out, changed)
}

// ------------------------------------------------------------- aggregation

pub enum Outcome {
    Counted(ManifestCounts),
    NotCounted(String),
}

pub struct ConnectorInput {
    pub name: String,
    pub tier: Tier,
    pub outcome: Outcome,
}

#[derive(Default)]
struct Accumulator {
    connectors: BTreeSet<String>,
    occurrences: u64,
    tiers: TierCounts,
}

impl Accumulator {
    fn add(&mut self, connector: &str, tier: Tier, occurrences: u64) {
        if self.connectors.insert(connector.to_owned()) {
            self.tiers.add(tier);
        }
        self.occurrences += occurrences;
    }

    fn usage(&self, name: &str) -> Usage {
        Usage {
            name: name.to_owned(),
            schema_type: None,
            disposition: None,
            connectors: self.connectors.len() as u64,
            occurrences: self.occurrences,
            tiers: self.tiers,
            connector_names: self.connectors.iter().cloned().collect(),
        }
    }
}

fn sort_usage(rows: &mut [Usage]) {
    rows.sort_by(|a, b| {
        b.connectors
            .cmp(&a.connectors)
            .then_with(|| b.tiers.rank_key().cmp(&a.tiers.rank_key()))
            .then_with(|| b.occurrences.cmp(&a.occurrences))
            .then_with(|| a.name.cmp(&b.name))
    });
}

fn usages(map: &BTreeMap<String, Accumulator>) -> Vec<Usage> {
    let mut rows: Vec<Usage> = map.iter().map(|(name, acc)| acc.usage(name)).collect();
    sort_usage(&mut rows);
    rows
}

pub fn build_report(
    provenance: Provenance,
    registry: &Registry,
    inputs: &[ConnectorInput],
    schema: &SchemaIndex,
    matrix: &BTreeMap<String, Disposition>,
) -> Report {
    let mut components: BTreeMap<String, Accumulator> = schema
        .definitions()
        .iter()
        .map(|name| (name.clone(), Accumulator::default()))
        .collect();
    let mut roots: BTreeMap<String, Accumulator> = crate::count::ROOT_BEHAVIORS
        .iter()
        .map(|name| ((*name).to_owned(), Accumulator::default()))
        .collect();
    let mut grants: BTreeMap<String, Accumulator> = BTreeMap::new();
    let mut updater = Accumulator::default();
    let mut unknown: BTreeMap<String, Accumulator> = BTreeMap::new();
    let mut dead: BTreeMap<String, Accumulator> = BTreeMap::new();
    let mut not_counted = Vec::new();
    let mut warnings = Vec::new();
    let mut in_scope_tiers = TierCounts::default();

    for input in inputs {
        in_scope_tiers.add(input.tier);
        let counts = match &input.outcome {
            Outcome::Counted(counts) => counts,
            Outcome::NotCounted(reason) => {
                not_counted.push(NotCounted {
                    connector: input.name.clone(),
                    reason: reason.clone(),
                });
                continue;
            }
        };
        for (name, occurrences) in &counts.components {
            components
                .entry(name.clone())
                .or_default()
                .add(&input.name, input.tier, *occurrences);
        }
        for name in &counts.root_behaviors {
            roots
                .entry(name.clone())
                .or_default()
                .add(&input.name, input.tier, 1);
        }
        for (grant, occurrences) in &counts.oauth_grant_types {
            grants
                .entry(grant.clone())
                .or_default()
                .add(&input.name, input.tier, *occurrences);
        }
        if counts.oauth_refresh_token_updater > 0 {
            updater.add(&input.name, input.tier, counts.oauth_refresh_token_updater);
        }
        for (name, occurrences) in &counts.unknown_types {
            unknown
                .entry(name.clone())
                .or_default()
                .add(&input.name, input.tier, *occurrences);
        }
        for name in &counts.unreferenced_only {
            dead.entry(name.clone())
                .or_default()
                .add(&input.name, input.tier, 1);
        }
        for (kind, count) in &counts.warnings {
            warnings.push(Warning {
                connector: input.name.clone(),
                kind: kind.clone(),
                count: *count,
            });
        }
    }
    for _ in 0..registry.invalid_in_scope {
        in_scope_tiers.add(Tier::Unknown);
        not_counted.push(NotCounted {
            connector: INVALID_NAME.to_owned(),
            reason: "invalid-name".to_owned(),
        });
    }

    let mut component_rows = usages(&components);
    for row in &mut component_rows {
        row.schema_type = schema
            .type_for_definition(&row.name)
            .filter(|kind| *kind != row.name)
            .map(str::to_owned);
        row.disposition = Some(
            matrix
                .get(&row.name)
                .map_or("Not in matrix", |d| d.label())
                .to_owned(),
        );
    }
    let disposition_of = |name: &str| matrix.get(name).copied();
    let deferred_until_requested: Vec<String> = {
        let mut names: Vec<String> = component_rows
            .iter()
            .filter(|row| {
                // A component left in a dead definition still fails preflight
                // for that connector, so it is not deferred.
                row.connectors == 0
                    && !dead.contains_key(&row.name)
                    && disposition_of(&row.name).is_some_and(Disposition::not_supported_yet)
            })
            .map(|row| row.name.clone())
            .collect();
        names.sort();
        names
    };
    let group_components: BTreeSet<&str> = GROUPS
        .iter()
        .flat_map(|group| group.components.iter().copied())
        .collect();
    let uncovered_with_usage = component_rows
        .iter()
        .filter(|row| {
            // Only typed components are gated by preflight, and the root
            // `Spec` is accepted at `/spec`.
            row.connectors > 0
                && row.name != "Spec"
                && schema.type_for_definition(&row.name).is_some()
                && disposition_of(&row.name).is_some_and(Disposition::not_supported_yet)
                && !group_components.contains(row.name.as_str())
        })
        .map(|row| row.name.clone())
        .collect();

    let tier_of: BTreeMap<&str, Tier> = inputs
        .iter()
        .map(|input| (input.name.as_str(), input.tier))
        .collect();
    let mut group_order: Vec<GroupRank> = GROUPS
        .iter()
        .map(|group| {
            let mut union = Accumulator::default();
            let mut used = Vec::new();
            for name in group.components {
                if let Some(acc) = components.get(*name).filter(|a| !a.connectors.is_empty()) {
                    used.push((*name).to_owned());
                    for connector in &acc.connectors {
                        union.add(connector, tier_of[connector.as_str()], 0);
                    }
                }
            }
            for name in group.root_behaviors {
                if let Some(acc) = roots.get(*name) {
                    for connector in &acc.connectors {
                        union.add(connector, tier_of[connector.as_str()], 0);
                    }
                }
            }
            GroupRank {
                rank: 0,
                group: group.id.to_owned(),
                title: group.title.to_owned(),
                connectors: union.connectors.len() as u64,
                tiers: union.tiers,
                components_used: used,
            }
        })
        .collect();
    group_order.sort_by(|a, b| {
        b.connectors
            .cmp(&a.connectors)
            .then_with(|| b.tiers.rank_key().cmp(&a.tiers.rank_key()))
    });
    for (index, group) in group_order.iter_mut().enumerate() {
        group.rank = index as u64 + 1;
    }
    let in_scope = inputs.len() as u64 + registry.invalid_in_scope;
    let not_counted_total = not_counted.len() as u64;
    Report {
        format: FORMAT.to_owned(),
        provenance,
        scope: Scope {
            in_scope,
            counted: in_scope - not_counted_total,
            not_counted: not_counted_total,
            in_scope_tiers,
            out_of_scope: registry.out_of_scope.clone(),
        },
        group_order,
        connectors_unblocked_order: Vec::new(),
        components: component_rows,
        root_behaviors: usages(&roots),
        oauth_grant_types: usages(&grants),
        oauth_refresh_token_updater: updater.usage("refresh_token_updater"),
        not_in_schema: usages(&unknown),
        unreferenced_only: usages(&dead),
        uncovered_with_usage,
        deferred_until_requested,
        not_counted,
        warnings,
        diff: None,
    }
}

pub fn enforce_not_counted_gate(report: &Report) -> Result<(), String> {
    let scope = &report.scope;
    if scope.in_scope == 0 {
        return Err("no in-scope connectors in the registry; no report written".to_owned());
    }
    if scope.not_counted * 100 > scope.in_scope * MAX_NOT_COUNTED_PERCENT {
        return Err(format!(
            "{} of {} in-scope connectors were not counted (limit {MAX_NOT_COUNTED_PERCENT}%); no report written",
            scope.not_counted, scope.in_scope
        ));
    }
    Ok(())
}

/// Add newly introduced single-component groups to a previous aggregate and
/// recompute the group order without refetching the manifest corpus.
pub fn refresh_group_ranking_from_snapshot(report: &mut Report) -> Result<(), String> {
    for group in GROUPS {
        if report.group_order.iter().any(|rank| rank.group == group.id) {
            continue;
        }
        if group.components.len() != 1 || !group.root_behaviors.is_empty() {
            return Err(format!(
                "cannot derive new group {} from an aggregate snapshot without per-connector tier data",
                group.id
            ));
        }
        let component = group.components[0];
        let usage = report.components.iter().find(|row| row.name == component);
        report.group_order.push(GroupRank {
            rank: 0,
            group: group.id.to_owned(),
            title: group.title.to_owned(),
            connectors: usage.map_or(0, |usage| usage.connectors),
            tiers: usage.map_or_else(TierCounts::default, |usage| usage.tiers),
            components_used: usage
                .filter(|usage| usage.connectors > 0)
                .map_or_else(Vec::new, |_| vec![component.to_owned()]),
        });
    }
    report.group_order.sort_by(|a, b| {
        b.connectors.cmp(&a.connectors).then_with(|| {
            (b.tiers.high, b.tiers.medium, b.tiers.low).cmp(&(
                a.tiers.high,
                a.tiers.medium,
                a.tiers.low,
            ))
        })
    });
    for (index, group) in report.group_order.iter_mut().enumerate() {
        group.rank = index as u64 + 1;
    }
    Ok(())
}

// -------------------------------------------------------------------- diff

fn diff_rows(before: &[Usage], after: &[Usage]) -> Vec<ItemDiff> {
    let index = |rows: &[Usage]| -> BTreeMap<String, Usage> {
        rows.iter().map(|r| (r.name.clone(), r.clone())).collect()
    };
    let (before, after) = (index(before), index(after));
    let names: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    let mut diffs = Vec::new();
    for name in names {
        let empty = BTreeSet::new();
        let (b, a) = (before.get(name), after.get(name));
        let set = |row: Option<&Usage>| -> BTreeSet<String> {
            row.map_or_else(
                || empty.clone(),
                |r| r.connector_names.iter().cloned().collect(),
            )
        };
        let (bs, as_) = (set(b), set(a));
        let occurrences = |row: Option<&Usage>| row.map_or(0, |r| r.occurrences);
        if bs == as_ && occurrences(b) == occurrences(a) {
            continue;
        }
        diffs.push(ItemDiff {
            name: name.clone(),
            connectors_before: bs.len() as u64,
            connectors_after: as_.len() as u64,
            occurrences_before: occurrences(b),
            occurrences_after: occurrences(a),
            added_connectors: as_.difference(&bs).cloned().collect(),
            removed_connectors: bs.difference(&as_).cloned().collect(),
        });
    }
    diffs
}

/// Compare with an earlier report. Both must be measured against the same
/// pinned schema, or the counts are not comparable.
pub fn diff(previous: &Report, current: &Report) -> Result<Diff, String> {
    if previous.format != current.format {
        return Err(format!(
            "previous report format `{}` does not match `{}`",
            previous.format, current.format
        ));
    }
    let (was, now) = (&previous.provenance, &current.provenance);
    if was.schema_sha256 != now.schema_sha256 || was.schema_cdk_version != now.schema_cdk_version {
        return Err(format!(
            "schema baseline mismatch: previous report used CDK {} schema {}, this tool pins CDK {} schema {}; regenerate the baseline instead of diffing",
            was.schema_cdk_version, was.schema_sha256, now.schema_cdk_version, now.schema_sha256
        ));
    }
    let order = |report: &Report| report.group_order.iter().map(|s| s.group.clone()).collect();
    Ok(Diff {
        previous_commit: was.airbyte_commit.clone(),
        previous_registry_sha256: was.registry_sha256.clone(),
        in_scope_before: previous.scope.in_scope,
        in_scope_after: current.scope.in_scope,
        components: diff_rows(&previous.components, &current.components),
        root_behaviors: diff_rows(&previous.root_behaviors, &current.root_behaviors),
        not_in_schema: diff_rows(&previous.not_in_schema, &current.not_in_schema),
        group_order_before: order(previous),
        group_order_after: order(current),
    })
}

mod render;
pub use render::render_markdown;

#[cfg(test)]
#[path = "../tests/unit/report/tests.rs"]
mod tests;
