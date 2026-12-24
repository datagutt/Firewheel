use std::sync::atomic::Ordering;

use crate::{
    diff::{Diff, Patch, RealtimeClone},
    event::ParamData,
};

// Increment a realtime-safe atomic counter.
//
// This is gauranteed to never return zero.
fn increment_counter() -> NotifyID {
    portable_atomic::cfg_has_atomic_64! {
        use portable_atomic::AtomicU64;

        static NOTIFY_COUNTER: AtomicU64 = AtomicU64::new(1);

        portable_atomic::cfg_has_atomic_cas! {
            NotifyID(NOTIFY_COUNTER.fetch_add(1, Ordering::Relaxed))
        }

        portable_atomic::cfg_no_atomic_cas! {
            let val = NOTIFY_COUNTER.load(Ordering::Relaxed) + 1;
            NOTIFY_COUNTER.store(val, Ordering::Relaxed);
            NotifyID(val)
        }
    }

    portable_atomic::cfg_no_atomic_64! {
        portable_atomic::cfg_has_atomic_32! {
            use portable_atomic::AtomicU32;

            // While it is technically possible that the high and low bits in the counter
            // get desynced, in practice this is only ever used for diffing, so it is
            // exceedingly unlikely that a desync in the counter will have an effect on
            // the desired diffing behavior.
            static NOTIFY_COUNTER_0: AtomicU32 = AtomicU32::new(1);
            static NOTIFY_COUNTER_1: AtomicU32 = AtomicU32::new(0);

            let val_0 = NOTIFY_COUNTER_0.load(Ordering::Relaxed);
            let val_1 = NOTIFY_COUNTER_1.load(Ordering::Relaxed);

            let val = val_0 as u64 + ((val_1 as u64) << 32) + 1u64;

            NOTIFY_COUNTER_0.store((val & (u32::MAX as u64)) as u32, Ordering::Relaxed);
            NOTIFY_COUNTER_1.store((val >> 32) as u32, Ordering::Relaxed);

            NotifyID(val)
        }

        portable_atomic::cfg_no_atomic_32! {
            use portable_atomic::AtomicU64;

            // Just accept the locking behavior for these esoteric platforms.
            static NOTIFY_COUNTER: AtomicU64 = AtomicU64::new(1);
            NotifyID(NOTIFY_COUNTER.fetch_add(1, Ordering::Relaxed))
        }
    }
}

/// An identifier representing the "generation" of a [`Notify`] parameter.
///
/// Whenever a `Notify` parameter is mutated, it will be assigned a new [`NotifyID`].
/// For all practical purposes, the ID can be considered unique among all [`Notify`]
/// instances.
///
/// Valid (non-dangling) [`NotifyID`]s are guaranteed to never be 0, so it can be
/// used as a sentinel value.
#[repr(transparent)]
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NotifyID(pub u64);

impl NotifyID {
    pub const DANGLING: Self = Self(0);
}

/// A lightweight wrapper that guarantees an event
/// will be generated every time the inner value is accessed mutably,
/// even if the value doesn't change.
///
/// This is useful for types like a play head
/// where periodically writing the same value
/// carries useful information.
///
/// [`Notify`] implements [`core::ops::Deref`] and [`core::ops::DerefMut`]
/// for the inner `T`.
#[derive(Debug, Clone)]
pub struct Notify<T> {
    value: T,
    id: NotifyID,
}

impl<T> Notify<T> {
    /// Construct a new [`Notify`].
    ///
    /// If two instances of [`Notify`] are constructed separately,
    /// a call to [`Diff::diff`] will produce an event, even if the
    /// value is the same.
    ///
    /// ```
    /// # use firewheel_core::diff::Notify;
    /// // Diffing `a` and `b` will produce an event
    /// let a = Notify::new(1);
    /// let b = Notify::new(1);
    ///
    /// // whereas `b` and `c` will not.
    /// let c = b.clone();
    /// ```
    pub fn new(value: T) -> Self {
        Self {
            value,
            id: increment_counter(),
        }
    }

    pub(crate) fn from_raw(value: T, id: NotifyID) -> Self {
        Self { value, id }
    }

    /// An identifier representing the "generation" of this [`Notify`] parameter.
    ///
    /// Whenever this parameter is mutated, it will be assigned a new [`NotifyID`].
    /// For all practical purposes, the ID can be considered unique among all [`Notify`]
    /// instances.
    ///
    /// Valid (non-dangling) [`NotifyID`]s are guaranteed to never be 0, so it can be
    /// used as a sentinel value.
    #[inline(always)]
    pub fn id(&self) -> NotifyID {
        self.id
    }

    /// Get mutable access to the inner value without updating the ID.
    pub fn as_mut_unsync(&mut self) -> &mut T {
        &mut self.value
    }

    /// Manually update the internal ID without modifying the internals.
    pub fn notify(&mut self) {
        self.id = increment_counter();
    }
}

impl<T> AsRef<T> for Notify<T> {
    fn as_ref(&self) -> &T {
        &self.value
    }
}

impl<T> AsMut<T> for Notify<T> {
    fn as_mut(&mut self) -> &mut T {
        self.id = increment_counter();

        &mut self.value
    }
}

impl<T: Default> Default for Notify<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> core::ops::Deref for Notify<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl<T> core::ops::DerefMut for Notify<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.id = increment_counter();

        &mut self.value
    }
}

impl<T: Copy> Copy for Notify<T> {}

impl<T> PartialEq for Notify<T> {
    fn eq(&self, other: &Self) -> bool {
        // under normal usage, it is not possible that the inner value
        // can change without incrementing the counter
        self.id == other.id
    }
}

impl<T: RealtimeClone + Send + Sync + 'static> Diff for Notify<T> {
    fn diff<E: super::EventQueue>(
        &self,
        baseline: &Self,
        path: super::PathBuilder,
        event_queue: &mut E,
    ) {
        if self.id != baseline.id {
            event_queue.push_param(ParamData::any(self.clone()), path);
        }
    }
}

impl<T: RealtimeClone + Send + Sync + 'static> Patch for Notify<T> {
    type Patch = Self;

    fn patch(data: &ParamData, _: &[u32]) -> Result<Self::Patch, super::PatchError> {
        data.downcast_ref()
            .ok_or(super::PatchError::InvalidData)
            .cloned()
    }

    fn apply(&mut self, patch: Self::Patch) {
        *self = patch;
    }
}

#[cfg(test)]
mod test {
    use crate::diff::PathBuilder;

    use super::*;

    #[test]
    fn test_identical_write() {
        #[cfg(not(feature = "std"))]
        use alloc::vec::Vec;

        let baseline = Notify::new(0.5f32);
        let mut value = baseline;

        let mut events = Vec::new();
        value.diff(&baseline, PathBuilder::default(), &mut events);
        assert_eq!(events.len(), 0);

        *value = 0.5f32;

        value.diff(&baseline, PathBuilder::default(), &mut events);
        assert_eq!(events.len(), 1);
    }
}
