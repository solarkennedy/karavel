//! Copy-on-write blocks for the persistent indexes (ARCHITECTURE.md §4
//! "Index"). An index is a tree of fixed-layout blocks living in the object
//! arena; a snapshot is the offset of its root. The writer never mutates a
//! block a published snapshot can reach: the first touch of a block in a
//! batch copies it into a fresh slot and retires the old one through the
//! same epoch as replaced objects. Later touches in the same batch find the
//! block tagged with the current batch and mutate it in place.
//!
//! No reference counts anywhere: a path copy is a memcpy, readers pay an
//! epoch pin, and the old blocks are freed when the last reader that could
//! see them leaves. This is what the refcounted persistent maps could not
//! do (`docs/phase0/state-2026-10-22.md`, finding 6).

use super::arena::{ArenaShared, ArenaWriter};
use std::sync::atomic::Ordering::Relaxed;

/// Kind byte in the slot header of index blocks.
pub const KIND_INDEX: u8 = 0xC0;

pub struct Cow<'a> {
    pub arena: &'a mut ArenaWriter,
    /// Blocks whose header `rv` equals this were allocated in the current
    /// batch and are not reachable from any published snapshot.
    pub batch: u64,
    /// Blocks to retire after the batch is published.
    pub retired: &'a mut Vec<u64>,
}

impl Cow<'_> {
    #[inline]
    pub fn shared(&self) -> &ArenaShared {
        &self.arena.shared
    }

    /// A zeroed block of `len` payload bytes, owned by this batch.
    #[inline]
    pub fn alloc(&mut self, len: usize) -> u64 {
        self.arena.alloc_zeroed(KIND_INDEX, self.batch, len).0
    }

    #[inline]
    pub fn bytes(&self, off: u64) -> &[u8] {
        self.arena.shared.bytes(off)
    }

    #[inline]
    pub fn owned(&self, off: u64) -> bool {
        self.arena.shared.header(off).rv.load(Relaxed) == self.batch
    }

    /// Mutable view of a block this batch owns.
    #[inline]
    pub fn bytes_mut(&mut self, off: u64) -> &mut [u8] {
        debug_assert!(self.owned(off), "mutating a published block");
        unsafe { self.arena.shared.bytes_mut(off) }
    }

    /// An offset the writer may mutate: `off` itself when this batch
    /// allocated it, otherwise a copy, with `off` retired.
    #[inline]
    pub fn own(&mut self, off: u64) -> u64 {
        if self.owned(off) {
            return off;
        }
        let len = self.bytes(off).len();
        self.own_resized(off, len)
    }

    /// A copy of `off` in a block of `len` bytes (zero-extended or
    /// truncated), with `off` retired. Always copies.
    pub fn own_resized(&mut self, off: u64, len: usize) -> u64 {
        let new = self.arena.alloc_uninit(KIND_INDEX, self.batch, len).0;
        let n = self.bytes(off).len().min(len);
        unsafe {
            let src = self.arena.shared.bytes(off).as_ptr();
            let dst = self.arena.shared.bytes_mut(new).as_mut_ptr();
            std::ptr::copy_nonoverlapping(src, dst, n);
            std::ptr::write_bytes(dst.add(n), 0, len - n);
        }
        self.free(off);
        new
    }

    /// Retire a block after publish. (A block this batch allocated could
    /// go straight back to the free list; it takes the slow path for
    /// simplicity, the case is rare.)
    #[inline]
    pub fn free(&mut self, off: u64) {
        self.retired.push(off);
    }
}

/// Little-endian typed views over a block. Arena payloads are 8-byte
/// aligned (a 32-byte header in slots whose classes are multiples of 64).
#[inline]
pub fn as_u64s(b: &[u8]) -> &[u64] {
    debug_assert_eq!(b.as_ptr() as usize % 8, 0);
    unsafe { std::slice::from_raw_parts(b.as_ptr() as *const u64, b.len() / 8) }
}

#[inline]
pub fn as_u64s_mut(b: &mut [u8]) -> &mut [u64] {
    debug_assert_eq!(b.as_ptr() as usize % 8, 0);
    unsafe { std::slice::from_raw_parts_mut(b.as_mut_ptr() as *mut u64, b.len() / 8) }
}

#[inline]
pub fn as_u16s(b: &[u8]) -> &[u16] {
    unsafe { std::slice::from_raw_parts(b.as_ptr() as *const u16, b.len() / 2) }
}

#[inline]
pub fn as_u16s_mut(b: &mut [u8]) -> &mut [u16] {
    unsafe { std::slice::from_raw_parts_mut(b.as_mut_ptr() as *mut u16, b.len() / 2) }
}
