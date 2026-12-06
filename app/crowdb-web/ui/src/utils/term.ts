// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

/** Elections one membership epoch can count: the low half of a term. */
const ELECTIONS_PER_EPOCH = 2 ** 32;

/**
 * An election term as `epoch.count`: its high half is the membership epoch,
 * its low half counts the elections within that epoch.
 */
export function formatTerm(term: number): string {
  return `${Math.floor(term / ELECTIONS_PER_EPOCH)}.${term % ELECTIONS_PER_EPOCH}`;
}
