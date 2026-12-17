//! Forward-observation cursors: per-scope ordinal positions.
//!
//! A cursor is a plain number. Every acceptance, and every fetch response
//! whose watermark vector advanced, mints the addressed scope's next position
//! -- 1, 2, 3 -- and the daemon keeps the watermark vector behind it. A fetch
//! whose vector did not move returns the caller's own position.
//!
//! The vector used to be encoded into the token itself, which bought nothing:
//! it was bound to the daemon instance either way, because the state it points
//! at is memory-only. A compact ordinal keeps the caller's context small.
//!
//! A position is meaningful only within one daemon lifetime. Nothing marks a
//! number as belonging to a previous daemon, so a stale number resolves
//! against the current table -- returning the current daemon's window of that
//! position, or `CURSOR_EXPIRED` if it has not minted that far. That behavior
//! is defined but potentially lossy: used as a starting position, a stale
//! number skips whatever the current daemon recorded before that window.
//! Callers must therefore discard remembered numbers after a restart and
//! re-enter through a resume acceptance cursor or a cursorless baseline.
//!
//! Scope binds to the immutable internal Session key, never to the public
//! Session ID, because Claude rotates that ID on rekey.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

use anyhow::Result;

use crate::error::fail;

/// Vectors retained per single-Session scope.
pub(crate) const MAX_SESSION_CURSORS: usize = 64;
/// Vectors retained across every scope.
const MAX_TOTAL_CURSORS: usize = 4096;

/// The watermarks one observation position stands for. Internal: a caller
/// only ever sees the position number.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cursor {
    /// Global lifecycle event watermark.
    pub e: i64,
    /// Watermarks for the addressed Session.
    pub p: SessionCursor,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionCursor {
    /// Message watermark: the last message sequence delivered.
    pub m: u64,
    /// Highest fully delivered terminal result execution sequence.
    pub x: i64,
    /// Execution sequence of a partially delivered final text, if any.
    pub px: Option<i64>,
    /// Byte offset already delivered for that final text.
    pub po: u64,
}

impl Cursor {
    pub const fn new() -> Self {
        Self {
            e: 0,
            p: SessionCursor {
                m: 0,
                x: 0,
                px: None,
                po: 0,
            },
        }
    }

    pub const fn session(&self) -> SessionCursor {
        self.p
    }

    pub const fn set_session(&mut self, session: SessionCursor) {
        self.p = session;
    }
}

/// Ordinal positions and the vectors behind them.
///
/// Numbering is per scope, so a number denotes *that* scope's Nth observation
/// position. Using one scope's number against another is therefore not an
/// error: it names a genuine position in the scope addressed. The cursor is a
/// position, not a capability; `request_id` carries idempotency.
pub struct CursorTable<S> {
    entries: HashMap<(S, u64), Cursor>,
    next: HashMap<S, u64>,
    /// Issue order per scope, so one busy Session cannot evict another's.
    order: HashMap<S, VecDeque<u64>>,
    /// Issue order across all scopes, for the total bound.
    issued: VecDeque<(S, u64)>,
}

impl<S> Default for CursorTable<S> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            next: HashMap::new(),
            order: HashMap::new(),
            issued: VecDeque::new(),
        }
    }
}

impl<S: Copy + Eq + Hash> CursorTable<S> {
    /// Take the scope's next position. The vector is stored afterwards, so a
    /// response can carry its own number while it is still being measured.
    pub fn reserve(&mut self, scope: S) -> u64 {
        let next = self.next.entry(scope).or_insert(0);
        *next += 1;
        *next
    }

    /// Bind a reserved position to the watermarks it stands for. The vector
    /// behind a position is never mutated, which is what makes replaying a
    /// number return an identical window. Returns each scope that lost a
    /// position to retention, which a caller resolving it can observe.
    pub fn store(&mut self, scope: S, number: u64, cursor: Cursor) -> Vec<S> {
        self.entries.insert((scope, number), cursor);
        self.issued.push_back((scope, number));
        let limit = MAX_SESSION_CURSORS;
        let order = self.order.entry(scope).or_default();
        order.push_back(number);
        let mut retired = Vec::new();
        while order.len() > limit {
            if let Some(expired) = order.pop_front() {
                retired.push((scope, expired));
            }
        }
        while self.issued.len() > MAX_TOTAL_CURSORS {
            retired.extend(self.issued.pop_front());
        }
        let mut evicted = Vec::new();
        for expired in retired {
            // The total bound also reaches positions that their own scope's
            // bound, or `forget`, already dropped.
            if self.entries.remove(&expired).is_some() && !evicted.contains(&expired.0) {
                evicted.push(expired.0);
            }
        }
        evicted
    }

    /// Resolve a caller-supplied position within one scope.
    ///
    /// The lookup is `(scope, number)` and nothing else, so a number minted by
    /// a previous daemon is not detectable and resolves as this daemon's
    /// position of the same number. The window returned is always current
    /// data, never a stale world -- but as a starting position a stale number
    /// skips whatever this daemon recorded before it, so the documented rule
    /// is to discard remembered numbers after a restart.
    ///
    /// Every failure is structured and non-zero, and the recovery for both is
    /// one cursorless baseline fetch.
    pub fn resolve(&self, scope: S, value: &str) -> Result<Cursor> {
        let Ok(number) = value.parse::<u64>() else {
            fail!(CursorInvalid, "{value:?} is not a cursor position");
        };
        let Some(cursor) = self.entries.get(&(scope, number)) else {
            fail!(
                CursorExpired,
                "this daemon no longer holds position {number}; fetch without --cursor to recover"
            );
        };
        Ok(cursor.clone())
    }

    /// Forget everything a Session ever positioned, when it is replaced.
    pub fn forget(&mut self, scope: S) {
        self.entries.retain(|(entry, _), _| *entry != scope);
        self.order.remove(&scope);
        self.next.remove(&scope);
    }
}

#[cfg(test)]
mod tests {
    use super::{Cursor, CursorTable, MAX_SESSION_CURSORS, MAX_TOTAL_CURSORS, SessionCursor};

    fn sample(_scope: &str, row: u64) -> Cursor {
        let mut cursor = Cursor::new();
        cursor.e = 104;
        cursor.set_session(SessionCursor {
            m: row,
            x: 7,
            px: Some(8),
            po: 4_096,
        });
        cursor
    }

    fn mint(table: &mut CursorTable<&'static str>, scope: &'static str, row: u64) -> u64 {
        let number = table.reserve(scope);
        table.store(scope, number, sample(scope, row));
        number
    }

    #[test]
    fn positions_count_up_from_one_per_scope() {
        let mut table = CursorTable::default();
        assert_eq!(mint(&mut table, "su_abc", 1), 1);
        assert_eq!(mint(&mut table, "su_abc", 2), 2);
        assert_eq!(mint(&mut table, "su_abc", 3), 3);
        // A second Session numbers independently.
        assert_eq!(mint(&mut table, "su_other", 1), 1);
        assert_eq!(mint(&mut table, "su_abc", 4), 4);
    }

    #[test]
    fn a_position_resolves_to_the_identical_vector_every_time() {
        let mut table = CursorTable::default();
        mint(&mut table, "su_abc", 10);
        let second = mint(&mut table, "su_abc", 20);

        for _ in 0..3 {
            assert_eq!(
                table
                    .resolve("su_abc", &second.to_string())
                    .unwrap_or_else(|error| panic!("failed to resolve: {error}")),
                sample("su_abc", 20),
                "replaying a position must return the same watermarks"
            );
        }
        assert_eq!(
            table
                .resolve("su_abc", "1")
                .unwrap_or_else(|error| panic!("failed to resolve: {error}")),
            sample("su_abc", 10)
        );
    }

    #[test]
    fn a_position_names_the_addressed_scope_not_the_one_that_minted_it() {
        let mut table = CursorTable::default();
        mint(&mut table, "su_abc", 10);
        mint(&mut table, "su_other", 99);

        // Not an error: position 1 of su_other is a genuine position.
        assert_eq!(
            table
                .resolve("su_other", "1")
                .unwrap_or_else(|error| panic!("failed to resolve: {error}")),
            sample("su_other", 99)
        );
        // A position that Session never reached is simply not held.
        assert!(
            table
                .resolve("su_other", "2")
                .err()
                .is_some_and(|error| crate::error::code_of(&error)
                    == Some(crate::error::Code::CursorExpired))
        );
    }

    #[test]
    fn a_non_numeric_position_is_invalid_and_an_unminted_one_is_expired() {
        let mut table = CursorTable::default();
        mint(&mut table, "su_abc", 10);

        for malformed in ["", "one", "c_AAAA", "f1.eyJ2IjoxfQ", "-1", "1.5", " 1"] {
            let error = table
                .resolve("su_abc", malformed)
                .err()
                .unwrap_or_else(|| panic!("{malformed:?} unexpectedly resolved"));
            assert!(
                crate::error::code_of(&error) == Some(crate::error::Code::CursorInvalid),
                "{malformed:?} produced {error}"
            );
        }

        // Well formed but never minted.
        for unminted in ["0", "2", "9999999999"] {
            let error = table
                .resolve("su_abc", unminted)
                .err()
                .unwrap_or_else(|| panic!("{unminted:?} unexpectedly resolved"));
            assert!(
                crate::error::code_of(&error) == Some(crate::error::Code::CursorExpired),
                "{unminted:?} produced {error}"
            );
        }
    }

    #[test]
    fn each_scope_keeps_its_own_bounded_history() {
        let mut table = CursorTable::default();
        let oldest = mint(&mut table, "su_abc", 1);
        for row in 0..MAX_SESSION_CURSORS {
            mint(&mut table, "su_abc", u64::try_from(row).unwrap_or(0));
        }
        assert!(
            table
                .resolve("su_abc", &oldest.to_string())
                .err()
                .is_some_and(|error| crate::error::code_of(&error)
                    == Some(crate::error::Code::CursorExpired))
        );

        // A busy Session cannot evict another scope's positions.
        let other = mint(&mut table, "su_other", 7);
        for row in 0..MAX_SESSION_CURSORS {
            mint(&mut table, "su_abc", u64::try_from(row).unwrap_or(0));
        }
        assert!(table.resolve("su_other", &other.to_string()).is_ok());
    }

    #[test]
    fn retention_reports_each_scope_that_lost_a_position() {
        fn store(table: &mut CursorTable<usize>, scope: usize) -> Vec<usize> {
            let number = table.reserve(scope);
            table.store(scope, number, Cursor::new())
        }

        let mut table = CursorTable::default();
        for _ in 0..MAX_SESSION_CURSORS {
            assert_eq!(store(&mut table, 0), Vec::<usize>::new());
        }
        assert_eq!(store(&mut table, 0), vec![0], "a scope's own bound");

        // Fill every scope's bound up to the total bound, then go past it: the
        // oldest position held anywhere goes, in a scope that minted nothing.
        let mut table = CursorTable::default();
        let scopes = MAX_TOTAL_CURSORS / MAX_SESSION_CURSORS;
        for scope in 0..scopes {
            for _ in 0..MAX_SESSION_CURSORS {
                assert_eq!(store(&mut table, scope), Vec::<usize>::new());
            }
        }
        assert_eq!(store(&mut table, scopes), vec![0], "the total bound");
    }

    #[test]
    fn a_position_from_another_table_resolves_against_this_one() {
        // Nothing distinguishes a number minted by a previous daemon. It names
        // this table's position of the same number, which is current data.
        let mut old = CursorTable::default();
        let number = mint(&mut old, "su_abc", 111);

        let mut fresh = CursorTable::default();
        assert!(
            fresh
                .resolve("su_abc", &number.to_string())
                .err()
                .is_some_and(|error| crate::error::code_of(&error)
                    == Some(crate::error::Code::CursorExpired)),
            "a position this table has not minted is simply not held"
        );
        mint(&mut fresh, "su_abc", 222);
        assert_eq!(
            fresh
                .resolve("su_abc", &number.to_string())
                .unwrap_or_else(|error| panic!("failed to resolve: {error}")),
            sample("su_abc", 222),
            "the number names this table's window, not the other table's"
        );
    }

    #[test]
    fn a_replaced_session_forgets_its_positions() {
        let mut table = CursorTable::default();
        let number = mint(&mut table, "su_abc", 1);
        table.forget("su_abc");

        assert!(
            table
                .resolve("su_abc", &number.to_string())
                .err()
                .is_some_and(|error| crate::error::code_of(&error)
                    == Some(crate::error::Code::CursorExpired))
        );
        assert_eq!(table.reserve("su_abc"), 1, "numbering restarts");
    }
}
