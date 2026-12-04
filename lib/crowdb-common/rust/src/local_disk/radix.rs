// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Immutable radix pages with compressed common prefixes. A change copies
//! only the modified path. Every parent covers a child's address and CRC.

use super::arena::{Arena, Reference};
use super::layout::corrupt;
use std::{collections::BTreeMap, io};

pub(super) fn put_ref(out: &mut Vec<u8>, r: Option<Reference>) {
    let r = r.unwrap_or(Reference { offset: 0, crc: 0 });
    out.extend_from_slice(&r.offset.to_le_bytes());
    out.extend_from_slice(&r.crc.to_le_bytes());
}

pub(super) fn get_ref(bytes: &[u8]) -> io::Result<Option<Reference>> {
    if bytes.len() != 12 {
        return Err(corrupt("invalid metadata reference length"));
    }
    let offset = u64::from_le_bytes(bytes[..8].try_into().unwrap());
    let crc = u32::from_le_bytes(bytes[8..].try_into().unwrap());
    if offset == 0 && crc != 0 {
        return Err(corrupt("invalid empty metadata reference"));
    }
    Ok((offset != 0).then_some(Reference { offset, crc }))
}

fn digit(key: &[u8], at: usize) -> u8 {
    if at % 2 == 0 {
        key[at / 2] >> 4
    } else {
        key[at / 2] & 15
    }
}

fn shared(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .enumerate()
        .find_map(|(i, (a, b))| (a != b).then(|| 2 * i + usize::from(a >> 4 == b >> 4)))
        .unwrap_or(left.len() * 2)
}

fn prefix(key: &[u8], depth: usize) -> Vec<u8> {
    let mut result = key.to_vec();
    result[depth.div_ceil(2)..].fill(0);
    if depth % 2 == 1 {
        result[depth / 2] &= 0xf0;
    }
    result
}

enum Body {
    Leaf(Vec<u8>),
    Branch {
        depth: usize,
        children: BTreeMap<u8, Reference>,
    },
}
struct Node {
    key: Vec<u8>,
    body: Body,
}

#[derive(Default)]
pub(super) struct Changes {
    // New pages can be rolled back until the first root write is attempted.
    pub added: Vec<u64>,
    pub retired: Vec<u64>,
}

#[derive(Clone, Copy)]
pub(super) struct Table {
    pub kind: u32,
    pub key_bytes: usize,
}

impl Table {
    fn load(self, arena: &Arena, r: Reference) -> io::Result<Node> {
        let bytes = arena.immutable(r, self.kind)?;
        if bytes.len() < 2 + self.key_bytes {
            return Err(corrupt("short radix page"));
        }
        let key = bytes[2..2 + self.key_bytes].to_vec();
        let data = &bytes[2 + self.key_bytes..];
        let depth = usize::from(bytes[1]);
        let body = match bytes[0] {
            0 if depth == 0 => Body::Leaf(data.to_vec()),
            1 if depth < 2 * self.key_bytes
                && (26..=208).contains(&data.len())
                && data.len() % 13 == 0
                && key == prefix(&key, depth) =>
            {
                let mut children = BTreeMap::new();
                for row in data.chunks_exact(13) {
                    let r = get_ref(&row[1..])?.ok_or_else(|| corrupt("missing radix child"))?;
                    if row[0] >= 16 || children.insert(row[0], r).is_some() {
                        return Err(corrupt("invalid duplicate radix branch"));
                    }
                }
                Body::Branch { depth, children }
            }
            _ => return Err(corrupt("invalid radix page header")),
        };
        Ok(Node { key, body })
    }

    fn store(
        self,
        arena: &mut Arena,
        node: Node,
        edit: &mut Changes,
        deleting: bool,
    ) -> io::Result<Reference> {
        let mut data = Vec::new();
        match node.body {
            Body::Leaf(value) => {
                data.extend([0, 0]);
                data.extend(node.key);
                data.extend(value);
            }
            Body::Branch { depth, children } => {
                data.extend([
                    1,
                    u8::try_from(depth).map_err(|_| corrupt("radix depth exceeds format"))?,
                ]);
                data.extend(node.key);
                for (n, r) in children {
                    data.push(n);
                    put_ref(&mut data, Some(r));
                }
            }
        }
        let offset = arena.reserve_unit(deleting)?;
        edit.added.push(offset);
        arena.write(offset, self.kind, 0, &data)
    }

    pub fn pages(self, arena: &Arena, root: Option<Reference>) -> io::Result<Vec<u64>> {
        let mut pages = std::collections::BTreeSet::new();
        let mut stack: Vec<_> = root.into_iter().collect();
        while let Some(r) = stack.pop() {
            if !pages.insert(r.offset) {
                return Err(corrupt("duplicate or cyclic radix page"));
            }
            if let Body::Branch { children, .. } = self.load(arena, r)?.body {
                stack.extend(children.into_values());
            }
        }
        Ok(pages.into_iter().collect())
    }

    /// Mount verifies physical disjointness, ancestry and key routing for
    /// every reachable page, including instances that the host did not open.
    pub fn entries(
        self,
        arena: &mut Arena,
        root: Option<Reference>,
    ) -> io::Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        let mut entries = BTreeMap::new();
        let mut stack = Vec::new();
        if let Some(root) = root {
            stack.push((root, None::<(Vec<u8>, usize, u8)>));
        }
        while let Some((r, parent)) = stack.pop() {
            arena.mark(r.offset)?;
            let node = self.load(arena, r)?;
            let lower = if let Some((key, depth, n)) = parent {
                if shared(&key, &node.key) < depth || digit(&node.key, depth) != n {
                    return Err(corrupt("radix child outside parent prefix"));
                }
                depth + 1
            } else {
                0
            };
            match node.body {
                Body::Leaf(v) => {
                    if entries.insert(node.key, v).is_some() {
                        return Err(corrupt("duplicate table key"));
                    }
                }
                Body::Branch { depth, children } => {
                    if depth < lower {
                        return Err(corrupt("radix branch did not advance"));
                    }
                    for (n, r) in children {
                        stack.push((r, Some((node.key.clone(), depth, n))));
                    }
                }
            }
        }
        Ok(entries)
    }

    pub fn change(
        self,
        arena: &mut Arena,
        root: Option<Reference>,
        key: &[u8],
        value: Option<&[u8]>,
        edit: &mut Changes,
    ) -> io::Result<Option<Reference>> {
        self.change_from(arena, root, key, value, edit, 0)
    }

    fn change_from(
        self,
        arena: &mut Arena,
        root: Option<Reference>,
        key: &[u8],
        value: Option<&[u8]>,
        edit: &mut Changes,
        lower: usize,
    ) -> io::Result<Option<Reference>> {
        if key.len() != self.key_bytes {
            return Err(corrupt("invalid table key length"));
        }
        let leaf = |arena: &mut Arena, edit: &mut Changes, v: &[u8]| {
            self.store(
                arena,
                Node {
                    key: key.to_vec(),
                    body: Body::Leaf(v.to_vec()),
                },
                edit,
                false,
            )
        };
        let Some(old) = root else {
            return value.map(|v| leaf(arena, edit, v)).transpose();
        };
        let node = self.load(arena, old)?;
        let common = shared(key, &node.key);
        let limit = match &node.body {
            Body::Leaf(_) => 2 * self.key_bytes,
            Body::Branch { depth, .. } => *depth,
        };
        if limit < lower {
            return Err(corrupt("radix branch did not advance"));
        }
        if common < limit {
            let Some(v) = value else {
                return Ok(root);
            };
            let new = leaf(arena, edit, v)?;
            let children = BTreeMap::from([(digit(key, common), new), (digit(&node.key, common), old)]);
            return self
                .store(
                    arena,
                    Node {
                        key: prefix(key, common),
                        body: Body::Branch {
                            depth: common,
                            children,
                        },
                    },
                    edit,
                    false,
                )
                .map(Some);
        }
        let result = match node.body {
            Body::Leaf(ref previous) if value == Some(previous.as_slice()) => return Ok(root),
            Body::Leaf(_) => value.map(|v| leaf(arena, edit, v)).transpose()?,
            Body::Branch { depth, mut children } => {
                let n = digit(key, depth);
                let previous = children.get(&n).copied();
                let new = self.change_from(arena, previous, key, value, edit, depth + 1)?;
                if new == previous {
                    return Ok(root);
                }
                match new {
                    Some(r) => {
                        children.insert(n, r);
                    }
                    None => {
                        children.remove(&n);
                    }
                }
                if children.len() == 1 {
                    children.values().next().copied()
                } else {
                    Some(self.store(
                        arena,
                        Node {
                            key: node.key,
                            body: Body::Branch { depth, children },
                        },
                        edit,
                        value.is_none(),
                    )?)
                }
            }
        };
        edit.retired.push(old.offset);
        Ok(result)
    }
}
