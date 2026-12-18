use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};

use super::{BucketSource, Cut, FETCH_HARD_MAX_BYTES, FetchOptions};
use crate::cursor;
use crate::error::fail;
use crate::ops::public_result;
use crate::protocol::SessionState;
use crate::state::FrozenResult;

/// One Session bucket as committed so far.
struct Committed {
    session: Value,
    requests: Vec<Value>,
    /// Pending Requests exist that this response does not carry.
    requests_truncated: bool,
    gaps: Vec<Value>,
    results: Vec<Value>,
    events: Vec<Value>,
    messages: Vec<Value>,
    include_messages: bool,
    /// Watermarks for exactly the units committed above.
    position: cursor::SessionCursor,
}

impl Committed {
    fn value(&self) -> Value {
        let mut bucket = json!({
            "session": self.session,
            "requests": self.requests,
            "gaps": self.gaps,
            "results": self.results,
            "events": self.events,
        });
        if self.requests_truncated {
            bucket["requests_truncated"] = json!(true);
        }
        if self.include_messages {
            bucket["messages"] = json!(self.messages);
        }
        bucket
    }
}

/// A committed unit, recorded so a rollback can undo exactly what it did.
enum Unit {
    Bucket,
    Request {
        bucket: usize,
    },
    Result {
        bucket: usize,
        previous: cursor::SessionCursor,
    },
    Event {
        bucket: usize,
    },
    Message {
        bucket: usize,
        previous: cursor::SessionCursor,
    },
}

pub(super) struct Rendered {
    pub(super) value: Value,
    /// Watermarks for exactly what `value` carries. The caller stores this and
    /// substitutes the handle it gets back.
    pub(super) cursor: cursor::Cursor,
    /// The long poll is finished: either something wake-worthy happened or the
    /// requested binding is satisfied.
    pub(super) settled: bool,
    /// Unused bytes remaining under the response byte budget.
    pub(super) headroom: usize,
}

/// Assembles a response one unit at a time.
///
/// A watermark is recorded only when the unit it describes is committed, and
/// the published vector is derived last from the committed set, so shedding
/// cannot leave a watermark past data the caller never received. The position
/// number is reserved before rendering, so the document can carry its own
/// number while it is being measured. Byte accounting is exact
/// per unit; the finished document is measured once and units are rolled back
/// until it fits, which can only shrink the cursor further.
///
/// Measuring the full document per committed unit is bounded-quadratic in the
/// unit count (page caps keep the worst case around a few hundred cycles of a
/// ≤256 KiB serialization). Accepted trade-off for exactness; benchmark before
/// optimizing.
struct Builder<'a> {
    cut: &'a Cut,
    options: &'a FetchOptions,
    buckets: Vec<Committed>,
    units: Vec<Unit>,
}

/// How many times a chunk is resized before the unit is abandoned. Each
/// attempt strictly shrinks, so this only bounds pathological input.
const MAX_FIT_ATTEMPTS: usize = 24;

impl<'a> Builder<'a> {
    const fn new(cut: &'a Cut, options: &'a FetchOptions) -> Self {
        Self {
            cut,
            options,
            buckets: Vec::new(),
            units: Vec::new(),
        }
    }

    /// Keep everything committed since `mark` only if the finished document
    /// fits the budget, and report by how much it did not.
    ///
    /// Every commit is measured rather than estimated. No arithmetic can
    /// predict the encoded size, because committing a unit also lengthens the
    /// cursor the same document has to carry.
    fn verify(&mut self, mark: usize) -> Result<Option<usize>> {
        let length = serialized_len(&self.document())?;
        let budget = self.budget();
        if length <= budget {
            return Ok(None);
        }
        while self.units.len() > mark {
            self.rollback();
        }
        Ok(Some(length - budget))
    }

    /// Bytes available to the daemon's document. The caller's budget covers
    /// the complete compact CLI line, so the wrapper the client adds around
    /// this document is reserved up front.
    fn budget(&self) -> usize {
        self.options
            .max_bytes
            .saturating_sub(cli_wrapper_overhead())
    }

    fn empty_bucket(source: &BucketSource) -> Committed {
        Committed {
            session: source.session.clone(),
            requests: Vec::new(),
            requests_truncated: source.requests_more,
            gaps: source.gaps.clone(),
            results: Vec::new(),
            events: Vec::new(),
            messages: Vec::new(),
            include_messages: source.include_messages,
            // A bucket without messages carries the message head forward:
            // the cut placed it in `incoming.m`.
            position: source.incoming,
        }
    }

    /// Commit the mandatory part of each Session bucket: identity and gaps.
    fn commit_buckets(&mut self) -> Result<()> {
        for source in &self.cut.sources {
            let mark = self.units.len();
            self.buckets.push(Self::empty_bucket(source));
            self.units.push(Unit::Bucket);
            if self.verify(mark)?.is_some() {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Commit pending Requests, oldest first. They are not positioned by the
    /// cursor, so one that does not fit is flagged rather than paged.
    fn commit_requests(&mut self) -> Result<()> {
        for index in 0..self.buckets.len() {
            for request in &self.cut.sources[index].requests {
                let mark = self.units.len();
                self.buckets[index].requests.push(request.clone());
                self.units.push(Unit::Request { bucket: index });
                if self.verify(mark)?.is_some() {
                    self.buckets[index].requests_truncated = true;
                    break;
                }
            }
        }
        Ok(())
    }

    fn commit_results(&mut self) -> Result<()> {
        for index in 0..self.buckets.len() {
            for position in 0..self.cut.sources[index].results.len() {
                let complete = self.commit_result(index, position)?;
                if !complete {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Commit one result, chunked to fit. Returns whether the whole body
    /// shipped; anything else ends the results for this response.
    fn commit_result(&mut self, index: usize, position: usize) -> Result<bool> {
        let turn = Arc::clone(&self.cut.sources[index].results[position]);
        let offset = if self.buckets[index].position.px == Some(turn.execution_seq()) {
            self.buckets[index].position.po
        } else {
            0
        };
        // Try the whole body first. Chunking adds continuation fields to the
        // cursor, so a chunk can cost more than the complete record it
        // replaces; only measurement can tell.
        let mut hint = usize::MAX;
        for _ in 0..MAX_FIT_ATTEMPTS {
            let separator = usize::from(!self.buckets[index].results.is_empty());
            let Some((value, take, complete)) =
                fit_result(&turn, offset, hint.saturating_sub(separator))
            else {
                return Ok(false);
            };
            let attempted = serialized_len(&value)?;
            let mark = self.units.len();
            let previous = self.buckets[index].position;
            self.buckets[index].results.push(value);
            let watermark = &mut self.buckets[index].position;
            if complete {
                watermark.x = turn.execution_seq();
                watermark.px = None;
                watermark.po = 0;
            } else {
                watermark.px = Some(turn.execution_seq());
                watermark.po = offset + u64::try_from(take).unwrap_or(0);
            }
            self.units.push(Unit::Result {
                bucket: index,
                previous,
            });
            let Some(excess) = self.verify(mark)? else {
                return Ok(complete);
            };
            // Trim from what was actually attempted by exactly the overshoot,
            // rather than dropping a result the caller is waiting for.
            hint = attempted.saturating_sub(excess.max(1));
            if hint == 0 {
                return Ok(false);
            }
        }
        Ok(false)
    }

    /// Commit events as a global sequence-ascending prefix.
    ///
    /// Delivering a later event while an earlier one is unreachable would
    /// leave a hole the watermark can never pass, so the caller would receive
    /// the same later events on every call forever. Committing in order and
    /// stopping at the first refusal makes the watermark a true prefix by
    /// construction.
    fn commit_events(&mut self) -> Result<()> {
        // Anything belonging to a Session this response cannot carry is a
        // hole: nothing at or after it may be committed.
        let mut limit = self.cut.dropped_event_seq.unwrap_or(i64::MAX);
        for source in self.cut.sources.iter().skip(self.buckets.len()) {
            for event in &source.events {
                limit = limit.min(event_seq(event));
            }
        }
        let mut queue = Vec::new();
        for (index, source) in self.cut.sources.iter().enumerate().take(self.buckets.len()) {
            for (offset, event) in source.events.iter().enumerate() {
                queue.push((event_seq(event), index, offset));
            }
        }
        queue.sort_unstable();
        for (seq, index, offset) in queue {
            if seq >= limit {
                return Ok(());
            }
            let event = self.cut.sources[index].events[offset].clone();
            let mark = self.units.len();
            self.buckets[index].events.push(event);
            self.units.push(Unit::Event { bucket: index });
            if self.verify(mark)?.is_some() {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Commit messages as an ascending prefix. A message is never split: one
    /// that does not fit ends the messages for this response.
    fn commit_messages(&mut self) -> Result<()> {
        for index in 0..self.buckets.len() {
            if !self.cut.sources[index].include_messages {
                continue;
            }
            for offset in 0..self.cut.sources[index].messages.len() {
                let message = self.cut.sources[index].messages[offset].clone();
                let mark = self.units.len();
                let previous = self.buckets[index].position;
                self.buckets[index].position.m = message_seq(&message);
                self.buckets[index].messages.push(message);
                self.units.push(Unit::Message {
                    bucket: index,
                    previous,
                });
                if self.verify(mark)?.is_some() {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Undo the most recent commit, including the watermark it recorded.
    fn rollback(&mut self) -> bool {
        match self.units.pop() {
            Some(Unit::Message { bucket, previous }) => {
                self.buckets[bucket].messages.pop();
                self.buckets[bucket].position = previous;
                true
            }
            Some(Unit::Event { bucket }) => {
                self.buckets[bucket].events.pop();
                true
            }
            Some(Unit::Result { bucket, previous }) => {
                self.buckets[bucket].results.pop();
                self.buckets[bucket].position = previous;
                true
            }
            Some(Unit::Request { bucket }) => {
                self.buckets[bucket].requests.pop();
                self.buckets[bucket].requests_truncated = true;
                true
            }
            Some(Unit::Bucket) => {
                self.buckets.pop();
                true
            }
            None => false,
        }
    }

    fn pending(&self) -> bool {
        if self.buckets.len() < self.cut.sources.len() {
            return true;
        }
        if self.cut.events_more || self.cut.dropped_event_seq.is_some() {
            return true;
        }
        self.buckets
            .iter()
            .zip(&self.cut.sources)
            .any(|(committed, source)| {
                source.results_more
                    || source.messages_more
                    || committed.events.len() < source.events.len()
                    || committed.results.len() < source.results.len()
                    || committed.messages.len() < source.messages.len()
                    || committed.position.px.is_some()
            })
    }

    fn delivered(&self) -> bool {
        self.buckets.iter().any(|bucket| {
            !bucket.events.is_empty() || !bucket.results.is_empty() || !bucket.messages.is_empty()
        })
    }

    /// Whether this response moves the caller forward at all.
    fn progress(&self) -> bool {
        if self.cut.baseline {
            return !self.buckets.is_empty();
        }
        self.delivered()
    }

    fn blocked_request_missing(&self) -> bool {
        self.cut.state == Some(SessionState::Blocked)
            && self
                .cut
                .sources
                .iter()
                .any(|source| !source.requests.is_empty())
            && !self
                .buckets
                .iter()
                .any(|bucket| !bucket.requests.is_empty())
    }

    /// Derive the cursor from the committed set only.
    fn cursor(&self) -> cursor::Cursor {
        let mut next = cursor::Cursor::new();
        if let Some(previous) = self.options.cursor.as_ref() {
            next.set_session(previous.p);
        }
        for bucket in &self.buckets {
            next.set_session(bucket.position);
        }
        // Events are committed as an ascending prefix, so the highest one
        // this document carries is a watermark with no holes behind it. The
        // scan watermark may be published only when nothing was left behind,
        // since it also covers events that normalize away.
        let held_back = self.cut.dropped_event_seq.is_some()
            || self
                .cut
                .sources
                .iter()
                .skip(self.buckets.len())
                .any(|source| !source.events.is_empty())
            || self
                .buckets
                .iter()
                .zip(&self.cut.sources)
                .any(|(committed, source)| committed.events.len() < source.events.len());
        next.e = if held_back {
            self.buckets
                .iter()
                .flat_map(|bucket| bucket.events.iter())
                .map(event_seq)
                .max()
                .unwrap_or_else(|| self.options.event_position())
        } else {
            self.cut.full_event_watermark
        };
        next
    }

    fn gapped(&self) -> bool {
        !self.cut.scope_gaps.is_empty() || self.buckets.iter().any(|bucket| !bucket.gaps.is_empty())
    }

    fn result_ready(&self) -> bool {
        self.cut.bound_terminal
            && self.cut.bound_seq.is_some_and(|seq| {
                self.buckets
                    .first()
                    .is_some_and(|bucket| seq <= bucket.position.x)
            })
    }

    /// Why this response returned. Computed from the committed set so it is
    /// part of the measured document; a reason decided afterwards could be
    /// longer than the placeholder and push an exact-budget response over.
    fn reason(&self) -> &'static str {
        if self.gapped() {
            "gap"
        } else if self.cut.state == Some(SessionState::Blocked) {
            "blocked"
        } else if self.options.wait > Duration::ZERO && self.result_ready() {
            "result"
        } else if self.pending() {
            "page_full"
        } else if self.cut.baseline {
            "snapshot"
        } else if self.delivered() {
            "change"
        } else {
            "timeout"
        }
    }

    fn document(&self) -> Value {
        json!({
            "schema_version": SCHEMA_VERSION,
            "runtime": {
                "version": env!("CARGO_PKG_VERSION"),
                "instance_id": self.options.instance_id,
            },
            "reason": self.reason(),
            "has_more": self.pending(),
            "gaps": self.cut.scope_gaps,
            "cursor": self.options.position.to_string(),
            "sessions": self
                .buckets
                .iter()
                .map(Committed::value)
                .collect::<Vec<_>>(),
        })
    }

    /// A budget that demonstrably works for this cut, or `None` if none does.
    ///
    /// Only a value that has actually rendered is ever returned. Searching is
    /// not an option: whether a budget makes progress is not monotonic in the
    /// budget, so a bisection can converge on a value that fails.
    fn workable_budget(&self) -> Result<Option<usize>> {
        let mut probe = Builder::new(self.cut, self.options);
        probe.commit_minimum();
        let floor = serialized_len(&probe.document())? + cli_wrapper_overhead();
        // Recommend something strictly larger than the budget that just
        // failed, so the advice cannot repeat the caller's mistake.
        let mut candidate = floor.max(self.options.max_bytes.saturating_add(1)).max(1);
        loop {
            let clamped = candidate.min(FETCH_HARD_MAX_BYTES);
            if self.renders_at(clamped)? {
                return Ok(Some(clamped));
            }
            if clamped == FETCH_HARD_MAX_BYTES {
                // Chunking means the hard limit should always suffice; report
                // no recommendation rather than one that was never verified.
                return Ok(None);
            }
            candidate = clamped.saturating_mul(2);
        }
    }

    /// Whether a real attempt at `max_bytes` would succeed.
    fn renders_at(&self, max_bytes: usize) -> Result<bool> {
        let options = FetchOptions {
            max_bytes,
            ..self.options.clone()
        };
        let mut trial = Builder::new(self.cut, &options);
        trial.commit_all()?;
        let value = trial.settle()?;
        Ok(serialized_len(&value)? <= trial.budget()
            && (!trial.pending() || trial.progress())
            && !trial.blocked_request_missing())
    }

    /// Commit one bucket and one unit of progress, ignoring the budget.
    fn commit_minimum(&mut self) {
        let Some(source) = self.cut.sources.first() else {
            return;
        };
        self.buckets.push(Self::empty_bucket(source));
        self.units.push(Unit::Bucket);
        if self.cut.state == Some(SessionState::Blocked)
            && let Some(request) = source.requests.first()
        {
            self.buckets[0].requests.push(request.clone());
            self.buckets[0].requests_truncated = source.requests_more || source.requests.len() > 1;
            self.units.push(Unit::Request { bucket: 0 });
        } else if let Some(turn) = source.results.first() {
            self.buckets[0].results.push(minimum_result_value(turn));
        } else if let Some(event) = source.events.first() {
            self.buckets[0].events.push(event.clone());
        } else if let Some(message) = source.messages.first() {
            self.buckets[0].messages.push(message.clone());
        }
    }

    /// State first, then pending Requests, terminal results, and events.
    /// Messages go last, so they are what a squeezed response drops first.
    fn commit_all(&mut self) -> Result<()> {
        self.commit_buckets()?;
        self.commit_requests()?;
        self.commit_results()?;
        self.commit_events()?;
        self.commit_messages()
    }

    /// Roll units back until the encoded document fits the budget.
    fn settle(&mut self) -> Result<Value> {
        let mut value = self.document();
        while serialized_len(&value)? > self.budget() {
            if !self.rollback() {
                break;
            }
            value = self.document();
        }
        Ok(value)
    }

    fn finish(mut self) -> Result<Rendered> {
        let value = self.settle()?;
        let length = serialized_len(&value)?;
        if length > self.budget()
            || (self.pending() && !self.progress())
            || self.blocked_request_missing()
        {
            // Progress must come from chunking, never from oversizing. If not
            // even one chunk fits, the request itself is unsatisfiable.
            let Some(minimum) = self.workable_budget()? else {
                fail!(
                    InvalidArgument,
                    "invalid max_bytes {}: too small to carry one unit of progress",
                    self.options.max_bytes,
                );
            };
            fail!(
                InvalidArgument,
                "invalid max_bytes {}: too small to carry one unit of progress; --max-bytes {minimum} is verified to work for the current state",
                self.options.max_bytes,
            );
        }
        // New messages alone never complete a long poll: they ride along when
        // something else wakes it or the deadline fires.
        let settled = self.gapped()
            || self.cut.state == Some(SessionState::Blocked)
            || self.pending()
            || if self.options.wait > Duration::ZERO {
                self.result_ready()
            } else {
                self.cut.baseline || self.delivered()
            };
        let headroom = self.budget().saturating_sub(length);
        Ok(Rendered {
            value,
            cursor: self.cursor(),
            settled,
            headroom,
        })
    }
}

impl Cut {
    pub(super) fn render(self, options: &FetchOptions) -> Result<Rendered> {
        let mut builder = Builder::new(&self, options);
        builder.commit_all()?;
        builder.finish()
    }
}

/// Version of the fetch document and lifecycle event schemas.
pub(super) const SCHEMA_VERSION: u32 = 2;

fn message_seq(message: &Value) -> u64 {
    message.get("seq").and_then(Value::as_u64).unwrap_or(0)
}

/// Largest index at or below `index` that is a UTF-8 character boundary.
fn char_floor(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

/// Encode a result, chunking `final_text` at a UTF-8 boundary to fit `budget`.
/// `None` when the record cannot carry even an empty body.
fn fit_result(turn: &FrozenResult, offset: u64, budget: usize) -> Option<(Value, usize, bool)> {
    let mut value = public_result(turn);
    let text = turn.final_message().unwrap_or_default();
    let start = char_floor(text, usize::try_from(offset).unwrap_or(usize::MAX));
    let remainder = &text[start..];
    value["final_text_offset"] = json!(offset);
    let mut take = remainder.len();
    loop {
        value["final_text"] = json!(&remainder[..take]);
        value["final_text_complete"] = json!(take == remainder.len());
        if encoded_len(&value) <= budget {
            return Some((value, take, take == remainder.len()));
        }
        if take == 0 {
            return None;
        }
        let next = char_floor(remainder, take * 3 / 4);
        take = if next == take {
            char_floor(remainder, take - 1)
        } else {
            next
        };
    }
}

/// A result record carrying one character of body.
fn minimum_result_value(turn: &FrozenResult) -> Value {
    let mut value = public_result(turn);
    let text = turn.final_message().unwrap_or_default();
    let head = text.chars().next().map(String::from).unwrap_or_default();
    value["final_text"] = json!(head);
    value["final_text_offset"] = json!(0);
    value["final_text_complete"] = json!(false);
    value
}

/// Bytes the client adds when it prints a daemon result as one compact line:
/// the injected `"ok":true` member, its separating comma, and the newline.
/// Derived rather than guessed so it cannot drift from `print_success`.
pub(super) fn cli_wrapper_overhead() -> usize {
    // `{"ok":true}` without its braces, plus a comma and a newline.
    serde_json::to_string(&json!({"ok": true})).map_or(11, |text| text.len() - 2) + 2
}

fn event_seq(event: &Value) -> i64 {
    event.get("seq").and_then(Value::as_i64).unwrap_or(0)
}

/// Encoded length of a value, saturating when it cannot be encoded so a
/// caller sizing a chunk never admits one by accident.
fn encoded_len(value: &Value) -> usize {
    serde_json::to_string(value).map_or(usize::MAX, |text| text.len())
}

fn serialized_len(value: &Value) -> Result<usize> {
    Ok(serde_json::to_string(value)?.len())
}

pub(super) fn retention_gap(component: &str) -> Value {
    json!({"component": component, "reason": "retention_overrun"})
}

/// A continuation offset is caller-supplied. Reject one that does not name a
/// UTF-8 boundary inside the unit it claims to continue, rather than indexing
/// with it.
pub(super) fn validate_continuation(
    position: &cursor::SessionCursor,
    results: &[Arc<FrozenResult>],
) -> Result<()> {
    if let Some(execution_seq) = position.px
        && let Some(turn) = results
            .first()
            .filter(|turn| turn.execution_seq() == execution_seq)
    {
        let text = turn.final_message().unwrap_or_default();
        let offset = usize::try_from(position.po).unwrap_or(usize::MAX);
        if offset > text.len() || !text.is_char_boundary(offset) {
            fail!(
                CursorInvalid,
                "continuation offset is not a character boundary in the retained result"
            );
        }
    }
    Ok(())
}
