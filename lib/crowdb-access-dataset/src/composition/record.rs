// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::{split::SplitSource, Selection};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum CompositionSource {
    All,
    Selection(Selection),
    Split {
        source: SplitSource,
        #[serde(deserialize_with = "required_selection")]
        selection: Option<Selection>,
    },
}

fn required_selection<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Selection>, D::Error> {
    Option::deserialize(d)
}
