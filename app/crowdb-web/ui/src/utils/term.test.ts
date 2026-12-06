// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

import { describe, expect, it } from 'vitest';
import { formatTerm } from './term';

describe('formatTerm', () => {
  it('shows the membership epoch and the election count', () => {
    expect(formatTerm(0)).toBe('0.0');
    expect(formatTerm(7)).toBe('0.7');
    expect(formatTerm(8589934593)).toBe('2.1');
    expect(formatTerm(3 * 2 ** 32 + 4294967295)).toBe('3.4294967295');
  });
});
