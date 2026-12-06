// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The lines a terminal shows for the progress of a membership change.

use crowdb_console_shared::ops::kv_logical::{ChangeStep, ProgressLines};
use std::time::{Duration, Instant};

#[test]
fn a_line_is_shown_on_a_change_and_repeated_with_the_time_it_has_stood() {
    let start = Instant::now();
    let at = |ms: u64| start + Duration::from_millis(ms);
    let mut lines = ProgressLines::new(Duration::from_secs(5));
    let apply = "waiting for replica 4 to apply slot 150: applied 131";

    assert_eq!(
        lines.line(
            ChangeStep::Preparing,
            "waiting for the leader to decide the slots up to 150",
            at(0)
        ),
        Some("[preparing]   waiting for the leader to decide the slots up to 150".into())
    );
    assert_eq!(
        lines.line(ChangeStep::CatchingUp, apply, at(100)),
        Some(format!("[catching_up] {apply}"))
    );
    // The same report, polled again: nothing until five seconds have passed.
    assert_eq!(lines.line(ChangeStep::CatchingUp, apply, at(200)), None);
    assert_eq!(lines.line(ChangeStep::CatchingUp, apply, at(5000)), None);
    assert_eq!(
        lines.line(ChangeStep::CatchingUp, apply, at(5100)),
        Some(format!("[catching_up] {apply} (5 s)"))
    );
    assert_eq!(lines.line(ChangeStep::CatchingUp, apply, at(9000)), None);
    assert_eq!(
        lines.line(ChangeStep::CatchingUp, apply, at(10_200)),
        Some(format!("[catching_up] {apply} (10 s)"))
    );
    // A value that moved is shown at once, and its time starts again.
    let moved = "waiting for replica 4 to apply slot 150: applied 140";
    assert_eq!(
        lines.line(ChangeStep::CatchingUp, moved, at(10_300)),
        Some(format!("[catching_up] {moved}"))
    );
    // The same sentence in another step is another line.
    assert_eq!(
        lines.line(ChangeStep::Promoting, moved, at(10_400)),
        Some(format!("[promoting]   {moved}"))
    );
}
