use super::{Next, ResumePosition};
use crate::commit::{CommittedRun, ObjectRef};

/// The history entries of one run, oldest first: its streams and its checkpoints, in commit order.
pub(super) struct RunBlock<'a> {
    pub(super) run_id: String,
    pub(super) entries: Vec<&'a CommittedRun>,
    /// The index of the run's first entry among the pending entries.
    pub(super) first_entry: usize,
    pub(super) objects: usize,
    pub(super) rows: u64,
}

impl RunBlock<'_> {
    /// The run's `index`th committed object: its entries in commit order, each entry's objects in order.
    pub(super) fn object(&self, index: usize) -> Option<&ObjectRef> {
        self.entries
            .iter()
            .flat_map(|entry| entry.objects.iter())
            .nth(index)
    }
}

/// Groups consecutive history entries by run. A run is covered whole, because the cursor names runs.
pub(super) fn run_blocks(runs: &[CommittedRun]) -> Vec<RunBlock<'_>> {
    let mut blocks: Vec<RunBlock<'_>> = Vec::new();
    for (index, entry) in runs.iter().enumerate() {
        let objects = entry.objects.len();
        let rows: u64 = entry.objects.iter().map(|object| object.records).sum();
        match blocks.last_mut() {
            Some(block) if block.run_id == entry.run_id => {
                block.entries.push(entry);
                block.objects += objects;
                block.rows += rows;
            }
            _ => blocks.push(RunBlock {
                run_id: entry.run_id.clone(),
                entries: vec![entry],
                first_entry: index,
                objects,
                rows,
            }),
        }
    }
    blocks
}

/// Where a publication starts inside its first run: the object and the rows of it already handled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Start {
    pub(super) object: usize,
    pub(super) row: usize,
}

/// The start the cursor's position names, or `None` when the position is stale: it names a run other
/// than the first pending one, an object the run no longer holds or holds under another digest or
/// record count, or a row past the end of the object.
pub(super) fn validated_start(blocks: &[RunBlock<'_>], position: &ResumePosition) -> Option<Start> {
    let block = blocks
        .first()
        .filter(|block| block.run_id == position.run_id)?;
    let object = block.object(position.object)?;
    let row = usize::try_from(position.row).ok()?;
    (object.sha256 == position.object_sha256
        && object.records == position.records
        && position.row <= position.records)
        .then_some(Start {
            object: position.object,
            row,
        })
}

/// How many of `blocks`, from the first, a publication may send. With a `through` run, those up to and
/// including it: the runs after it wait for a publication whose snapshot covers them. `None` means every block
/// is durable. A `through` that names no block after the cursor covers none, so nothing is sent.
pub(super) fn durable_blocks(blocks: &[RunBlock<'_>], through: Option<&str>) -> usize {
    match through {
        None => blocks.len(),
        Some(run) => blocks
            .iter()
            .rposition(|block| block.run_id == run)
            .map_or(0, |index| index + 1),
    }
}

/// How many runs one publication takes, from the first, within `max_objects`. The first run is always
/// taken, so a publication makes progress even when one run is larger than the budget.
pub(super) fn blocks_within(blocks: &[RunBlock<'_>], max_objects: usize) -> usize {
    let mut objects = 0;
    let mut count = 0;
    for block in blocks {
        if count > 0 && objects + block.objects > max_objects {
            break;
        }
        objects += block.objects;
        count += 1;
    }
    count
}

pub(super) fn progress_of(blocks: &[RunBlock<'_>], next: &Next) -> (usize, Option<ResumePosition>) {
    let Some(block) = blocks.get(next.block) else {
        return (blocks.len(), None);
    };
    if block.objects != 0 && next.object >= block.objects {
        return (next.block + 1, None);
    }
    if next.object == 0 && next.row == 0 {
        return (next.block, None);
    }
    let position = block.object(next.object).map(|object| ResumePosition {
        run_id: block.run_id.clone(),
        object: next.object,
        object_sha256: object.sha256.clone(),
        records: object.records,
        row: next.row as u64,
    });
    (next.block, position)
}
