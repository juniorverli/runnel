//! What a template reads, asked of the template without running it: the components, slice and
//! config keys, the context it needs, and whether it reads the clock.
use super::{EXTRA_FIELDS, Expr, Op, PageRoot, Part, Segment, Template};

/// The secrets a URL template reads plainly, and whether it also reads a literal sibling of one.
#[derive(Default)]
pub(crate) struct SecretReads {
    pub(crate) leaves: Vec<String>,
    pub(crate) sibling: bool,
}

impl Expr {
    /// As `walk`, minus what `a or b` may leave unread: `b` is the fallback, so a key `a` reads
    /// need not exist (`config['api_url'] or 'https://...'`, as Jinja's `Undefined or x` is `x`).
    pub(super) fn walk_required<'a>(&'a self, out: &mut Vec<&'a Expr>) {
        match self {
            Self::Binary(_, Op::Or, fallback) => fallback.walk_required(out),
            other => other.walk(out),
        }
    }
}

impl Template {
    /// Whether a request template interpolates the named interval bound directly.
    pub(crate) fn interpolates_interval_bound(&self, bound: &str) -> bool {
        self.0
            .iter()
            .any(|part| matches!(part, Part::Expression(Expr::Interval(key)) if key == bound))
    }

    /// The secret references the template reads, each as one plain `{{ config[...] }}` between
    /// text or beside other reads (full dotted paths: `credentials.client_secret` for
    /// `config['credentials']['client_secret']`). `None` when a secret is read in any other form
    /// (a filter, an alternative, a block, the engine) or as the object that holds it, where
    /// the caller cannot tell what a read hands on.
    pub(crate) fn plain_secret_reads(
        &self,
        secrets: &crate::execution::SecretRefs,
    ) -> Option<SecretReads> {
        let mut reads = SecretReads::default();
        let mut plain = 0;
        for part in &self.0 {
            plain += match part {
                Part::Expression(Expr::Config(key) | Expr::OptionalConfig(key)) => {
                    Self::plain_secret_read(key, secrets, &mut reads)?
                }
                Part::Expression(Expr::ConfigPath(keys)) => {
                    Self::plain_secret_read(&keys.join("."), secrets, &mut reads)?
                }
                // Whether a secret is set may choose between two literals; its value is not read.
                Part::Expression(Expr::Conditional(condition, then, otherwise))
                    if matches!(**then, Expr::Literal(_))
                        && matches!(**otherwise, Expr::Literal(_)) =>
                {
                    match condition.as_ref() {
                        Expr::Config(key) => usize::from(secrets.contains_key(key)),
                        Expr::Not(inner) => match inner.as_ref() {
                            Expr::Config(key) => usize::from(secrets.contains_key(key)),
                            _ => 0,
                        },
                        _ => 0,
                    }
                }
                _ => 0,
            };
        }
        // Every other mention of a secret-bearing key, in a filter, an alternative, a block or the
        // interpreter, is a read this cannot vouch for.
        let mentioned = self
            .config_keys()
            .iter()
            .filter(|key| secrets.contains_key(key))
            .count();
        (mentioned == plain).then_some(reads)
    }

    /// The full config paths the template reads, each as one plain `{{ config[...] }}`
    /// (`credentials.tenant_id` for `config['credentials']['tenant_id']`); `None` when it reads
    /// config in any other form.
    pub(crate) fn plain_config_paths(&self) -> Option<Vec<String>> {
        let mut paths = Vec::new();
        for part in &self.0 {
            match part {
                Part::Expression(Expr::Config(key) | Expr::OptionalConfig(key)) => {
                    paths.push(key.clone());
                }
                Part::Expression(Expr::ConfigPath(keys)) => paths.push(keys.join(".")),
                _ => {}
            }
        }
        (self.config_keys().len() == paths.len()).then_some(paths)
    }

    /// The config path a template opens with when its text starts with exactly one plain
    /// `{{ config[...] }}` followed at once by `/` (`{{ config['host'] }}/open-apis/...`): the
    /// part that fixes the origin before the path begins.
    pub(crate) fn opening_origin_read(&self) -> Option<String> {
        match self.0.as_slice() {
            [
                Part::Expression(Expr::Config(key) | Expr::OptionalConfig(key)),
                Part::Text(rest),
                ..,
            ] if rest.starts_with('/') => Some(key.clone()),
            [
                Part::Expression(Expr::ConfigPath(keys)),
                Part::Text(rest),
                ..,
            ] if rest.starts_with('/') => Some(keys.join(".")),
            _ => None,
        }
    }

    /// Records one plain read; 1 when it touches a secret-bearing key, 0 when it does not.
    fn plain_secret_read(
        path: &str,
        secrets: &crate::execution::SecretRefs,
        reads: &mut SecretReads,
    ) -> Option<usize> {
        if secrets.resource(path).is_some() {
            reads.leaves.push(path.to_owned());
            Some(1)
        } else if secrets.contains_key(path) {
            None
        } else if path
            .split_once('.')
            .is_some_and(|(object, _)| secrets.contains_key(object))
        {
            // A literal sibling shares the object with a secret leaf, which is secret-bearing as
            // a whole: it goes only where a secret leaf may.
            reads.sibling = true;
            Some(1)
        } else {
            Some(0)
        }
    }

    /// The values of a request parameter. A template that is one expression and gives a list of
    /// scalars (`{{ config['categories'] }}`) gives one value per item, as the CDK reads the
    /// rendered list and `requests` repeats the key; anything else is the one rendered text, and
    /// an empty text or an empty list is no value at all.
    pub(crate) fn option_values(&self, ctx: &super::Context<'_>) -> super::Result<Vec<String>> {
        const MAX_VALUES: usize = 64;
        if let Ok(serde_json::Value::Array(items)) = self.value(ctx) {
            if items.len() > MAX_VALUES {
                return Err(super::invalid());
            }
            return items
                .iter()
                .filter(|item| !item.is_null())
                .map(|item| match item {
                    serde_json::Value::String(_)
                    | serde_json::Value::Number(_)
                    | serde_json::Value::Bool(_) => super::scalar(item),
                    _ => Err(super::invalid()),
                })
                .collect();
        }
        Ok(match self.render_option(ctx)? {
            text if text.is_empty() => Vec::new(),
            text => vec![text],
        })
    }

    /// The `components_values` paths the template reads.
    pub(crate) fn component_paths(&self) -> Vec<Vec<String>> {
        if let Some(engine) = self.engine() {
            return engine
                .component_keys()
                .iter()
                .map(|key| vec![key.clone()])
                .collect();
        }
        self.nodes()
            .into_iter()
            .filter_map(|e| match e {
                Expr::Component(path) => Some(path.clone()),
                _ => None,
            })
            .collect()
    }
    /// The partition keys (`stream_slice.<key>`) and `extra_fields` names the template reads.
    pub(crate) fn slice_reads(&self) -> (Vec<String>, Vec<String>) {
        let (mut keys, mut extras) = (Vec::new(), Vec::new());
        for e in self.nodes() {
            match e {
                Expr::Partition(k) => keys.push(k.clone()),
                Expr::SliceExtra(k) => extras.push(k.clone()),
                _ => {}
            }
        }
        (keys, extras)
    }
    pub(crate) fn permits_context(&self, partition: Option<&str>, interval: bool) -> bool {
        self.permits_context_in(partition.as_slice(), interval)
    }
    /// As `permits_context`, for a stream whose partition holds several fields.
    pub(crate) fn permits_context_in(&self, partitions: &[&str], interval: bool) -> bool {
        if let Some(engine) = self.engine() {
            // A stream with no partition has no slice to read, and one with no cursor has no
            // interval; every other name is the context's own.
            let mut missing = Vec::new();
            // The slice of a stream with a cursor carries its interval (`start_time`).
            if partitions.is_empty() {
                missing.push("stream_partition");
                if !interval {
                    missing.push("stream_slice");
                }
            }
            if !interval {
                missing.push("stream_interval");
            }
            return !engine.reads_any(&missing);
        }
        self.nodes().into_iter().all(|e| match e {
            Expr::Partition(k) => partitions.contains(&k.split('.').next().unwrap_or_default()),
            Expr::SliceExtra(_) => partitions.contains(&EXTRA_FIELDS),
            Expr::Interval(_) | Expr::IntervalPresent => interval,
            _ => true,
        })
    }
    /// Whether the template reads nothing but `config` and the clock: no
    /// stream partition, interval, or state.
    pub(crate) fn config_only(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&["config"]);
        }
        self.permits_context(None, false)
            && !self
                .nodes()
                .into_iter()
                .any(|e| matches!(e, Expr::State(_) | Expr::StateEmpty))
    }
    /// Whether the template may read any of `roots` of the page, or (for the engine, whose
    /// reads are only known by name) any of `names`.
    fn may_read_page(&self, roots: &[PageRoot], names: &[&str], page_size: bool) -> bool {
        self.0
            .iter()
            .any(|part| matches!(part, Part::Engine(engine) if engine.reads_any(names)))
            || self.nodes().into_iter().any(|e| match e {
                Expr::Page(root, _) => roots.contains(root),
                Expr::LastPageSize => page_size,
                _ => false,
            })
    }
    /// Whether the template may read what a page held whole: its decoded `response`, its last
    /// record, or how many records it had. A page read incrementally has none of these when a
    /// record is judged.
    pub(crate) fn may_read_whole_page(&self) -> bool {
        self.may_read_page(
            &[PageRoot::Response, PageRoot::LastRecord],
            &["response", "last_record", "last_page_size"],
            true,
        )
    }
    /// Whether the template may read the decoded response document.
    pub(crate) fn may_read_response(&self) -> bool {
        self.may_read_page(&[PageRoot::Response], &["response"], false)
    }
    /// The object-key paths the template reads from `response`: `Some(vec![])` when it does not
    /// read `response`, `Some` of the paths when every read is one, and `None` otherwise (a bare
    /// `response`, an index, or the engine, whose reads are known only by name).
    pub(crate) fn fixed_response_paths(&self) -> Option<Vec<Vec<String>>> {
        if !self.may_read_response() {
            return Some(Vec::new());
        }
        // The engine names `response` but not the path it reads.
        if self.uses_engine() {
            return None;
        }
        let mut paths = Vec::new();
        for node in self.nodes() {
            if let Expr::Page(PageRoot::Response, segments) = node {
                // Only object keys: an empty path is the whole document, and an index is an array.
                let keys: Option<Vec<String>> = segments
                    .iter()
                    .map(|segment| match segment {
                        Segment::Key(key) | Segment::KeyOr(key, _) => Some(key.clone()),
                        Segment::Index(_) | Segment::FromEnd(_) => None,
                    })
                    .collect();
                paths.push(keys.filter(|keys| !keys.is_empty())?);
            }
        }
        // A read no node shows is one this cannot follow: refuse rather than guess.
        (!paths.is_empty()).then_some(paths)
    }
    /// Whether the template may read the page's last record (`last_record`, or `record` where
    /// the page grammar binds it to the last record).
    pub(crate) fn may_read_last_record(&self) -> bool {
        self.may_read_page(
            &[PageRoot::LastRecord, PageRoot::Record],
            &["last_record", "record"],
            false,
        )
    }
    /// Whether the template reads `stream_slice`.
    pub(crate) fn reads_stream_slice(&self) -> bool {
        self.nodes()
            .into_iter()
            .any(|e| matches!(e, Expr::Page(PageRoot::Slice, _)))
    }
    /// Whether the template reads the clock (`today_utc()`).
    pub(crate) fn reads_clock(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.nondeterministic();
        }
        self.nodes()
            .into_iter()
            .any(|e| matches!(e, Expr::Today | Expr::Now | Expr::DayDelta(..)))
    }
}
