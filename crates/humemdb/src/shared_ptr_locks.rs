//! The locks behind `std::atomic_load` and `std::atomic_store` of a C++ `shared_ptr` (feature `analytics`, Linux, #1137).
//!
//! The C++ standard library, here libstdc++, keeps a few of them for the whole process and picks one by the address of the
//! pointer. DuckDB takes one at every open, bind, and file lookup, with no lock of HumemDB's around most of that.
//! A child forked while a thread held one inherited it locked, and waited for ever at the first `shared_ptr` of
//! its own that picked the same one. A fork therefore holds them all. Whoever holds one only copies or swaps
//! a pointer, and takes no other lock meanwhile, so they are taken after every other lock.
//!
//! The library has no function for this in its interface, so these are the ones that its headers call. Other systems have
//! other libraries, and `fork` without `exec` is rare there: nothing is held.

use std::ffi::c_void;
use std::sync::OnceLock;

/// Far more addresses than it takes to meet all the locks, of which there are 16.
const ADDRESSES: usize = 10_000;

/// libstdc++: `std::_Sp_locker` holds the lock of an address from its constructor to its destructor.
mod library {
    use std::ffi::c_void;

    /// Which of the locks it holds, twice for one address.
    #[repr(C)]
    pub(super) struct Held {
        keys: [u8; 2],
    }

    unsafe extern "C" {
        #[link_name = "_ZNSt10_Sp_lockerC1EPKv"]
        fn construct(this: *mut Held, address: *const c_void);
        #[link_name = "_ZNSt10_Sp_lockerD1Ev"]
        fn destroy(this: *mut Held);
    }

    pub(super) fn lock(address: *const c_void) -> Held {
        let mut held = Held { keys: [0; 2] };
        // SAFETY: the object is the two bytes of `Held`, which may move: the destructor reads only them. The
        // address is hashed and never read
        unsafe { construct(&mut held, address) };
        held
    }

    /// The number of the lock that is held.
    pub(super) fn number(held: &Held) -> usize {
        usize::from(held.keys[0])
    }

    impl Drop for Held {
        fn drop(&mut self) {
            // SAFETY: constructed in `lock`, and destroyed once
            unsafe { destroy(self) };
        }
    }
}

/// One address for each lock, in the order of the locks, which is the order that libstdc++ takes two in. Looked for once.
fn addresses() -> &'static [usize] {
    static FOUND: OnceLock<Vec<usize>> = OnceLock::new();
    FOUND.get_or_init(|| {
        let mut found = std::collections::BTreeMap::new();
        for address in 1..=ADDRESSES {
            let number = library::number(&library::lock(address as *const c_void));
            found.entry(number).or_insert(address);
        }
        found.into_values().collect()
    })
}

/// All the locks, until the guard is dropped: for a fork.
pub(crate) struct AllLocks {
    _held: Vec<library::Held>,
}

pub(crate) fn lock_all() -> AllLocks {
    let _held = addresses()
        .iter()
        .map(|&address| library::lock(address as *const c_void))
        .collect();
    AllLocks { _held }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    #[test]
    fn all_the_locks_are_held_until_the_guard_is_dropped() {
        // links DuckDB, and with it the C++ standard library
        drop(crate::exact_sum::Duck::open(None, false, None).unwrap());
        let addresses = addresses();
        assert_eq!(addresses.len(), 16);
        let all = lock_all();
        let (taken, takes) = mpsc::channel();
        let threads: Vec<_> = addresses
            .iter()
            .map(|&address| {
                let taken = taken.clone();
                std::thread::spawn(move || {
                    drop(library::lock(address as *const c_void));
                    taken.send(()).unwrap();
                })
            })
            .collect();
        assert!(takes.recv_timeout(Duration::from_millis(200)).is_err());
        drop(all);
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(takes.try_iter().count(), addresses.len());
    }
}
