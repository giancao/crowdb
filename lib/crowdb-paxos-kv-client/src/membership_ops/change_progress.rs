// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! What a membership change reports while it runs.

pub use crowdb_protocol::kv_membership::ChangeStep;
use crowdb_protocol::kv_membership::{GroupOperation, GroupOperationState};

/// Receives the step a running membership change is in and one sentence on
/// what it waits for, with the values it last read. A wait calls it on
/// every poll, also when nothing changed: the receiver decides how often
/// it shows the same sentence.
pub type ChangeProgress<'a> = &'a (dyn Fn(ChangeStep, &str) + Send + Sync);

/// A receiver for a caller that shows no progress.
pub fn no_progress(_: ChangeStep, _: &str) {}

/// One step of a running change, with the receiver of its progress.
#[derive(Clone, Copy)]
pub(super) struct Reporter<'a> {
    pub step: ChangeStep,
    pub sink: ChangeProgress<'a>,
}

impl<'a> Reporter<'a> {
    pub fn new(step: ChangeStep, sink: ChangeProgress<'a>) -> Self {
        Self { step, sink }
    }

    /// Report what the step waits for.
    pub fn say(&self, waiting: &str) {
        (self.sink)(self.step, waiting);
    }
}

/// Turns the progress of a change into the lines a terminal shows: one
/// line when the step or its sentence changes, and the same sentence again
/// after every `repeat` without a change, with how long it has stood.
#[derive(Debug)]
pub struct ProgressLines {
    repeat: std::time::Duration,
    /// The label and sentence shown last, when they first appeared and
    /// when they were last printed.
    shown: Option<(String, String, std::time::Instant, std::time::Instant)>,
}

impl ProgressLines {
    #[must_use]
    pub const fn new(repeat: std::time::Duration) -> Self {
        Self { repeat, shown: None }
    }

    /// The line to print for a report received at `now`, if it is due.
    pub fn line(&mut self, step: ChangeStep, waiting: &str, now: std::time::Instant) -> Option<String> {
        self.labelled(step.as_str(), waiting, now)
    }

    /// As [`Self::line`], for what is no step of a change: `name` stands
    /// where the step does.
    pub fn labelled(&mut self, name: &str, sentence: &str, now: std::time::Instant) -> Option<String> {
        let label = format!("[{name}]");
        match &mut self.shown {
            Some((shown, said, since, printed)) if shown == name && said == sentence => {
                if now.duration_since(*printed) < self.repeat {
                    return None;
                }
                *printed = now;
                let stood = now.duration_since(*since).as_secs();
                Some(format!("{label:<13} {sentence} ({stood} s)"))
            }
            _ => {
                self.shown = Some((name.to_owned(), sentence.to_owned(), now, now));
                Some(format!("{label:<13} {sentence}"))
            }
        }
    }

    /// The line to print for the record of a membership operation read at
    /// `now`, if it is due: the step it is in and what it waits for, as
    /// its executor wrote them, or that no executor has taken it yet. An
    /// operation at rest has no line: its outcome is reported instead.
    pub fn of_operation(&mut self, operation: &GroupOperation, now: std::time::Instant) -> Option<String> {
        match (operation.state, operation.step) {
            (GroupOperationState::Submitted, _) => self.labelled(
                "submitted",
                &format!(
                    "operation {}: waiting for the leader of Group 0 to take it",
                    operation.id
                ),
                now,
            ),
            (GroupOperationState::Running, Some(step)) => self.line(step, &operation.waiting, now),
            (GroupOperationState::Running, None) => self.labelled(
                "running",
                &format!("operation {}: taken by the leader of Group 0", operation.id),
                now,
            ),
            _ => None,
        }
    }
}
