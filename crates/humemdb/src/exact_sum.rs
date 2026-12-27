//! Aggregate functions of our own in the DuckDB copy that return SQLite's bits of `sum` and `avg`, or raise
//! (a raise makes the read fall back to SQLite, #678).
//!
//! * `humemdb_sum_real(DOUBLE) -> DOUBLE` and `humemdb_avg_real(DOUBLE) -> DOUBLE`: [`RealState`].
//! * `humemdb_sum_int(BIGINT) -> BIGINT` and `humemdb_avg_int(BIGINT) -> DOUBLE`: [`IntState`].
//! * `humemdb_round(DOUBLE, BIGINT) -> DOUBLE`, a scalar function that asks SQLite ([`sqlite_round`]).
//!
//! The states are plain memory (no heap, no destructor), added to by `update` and merged by `combine` in
//! any split and order, which DuckDB's threads need.
//!
//! # Proof for the REAL case
//!
//! SQLite 3.55.0 (`sumStep`, `kahanBabuskaNeumaierStep`, `sumFinalize`) starts at `s = c = 0.0` and, for each
//! value `x` in the order of its scan, does `t = s + x; c += (|s| > |x|) ? (s - t) + x : (x - t) + s; s = t`,
//! and returns `fl(s + c)` (or `s` when `c` is not finite, which cannot happen below). `avg` is `fl(s + c)`
//! divided by the count as a double. A REAL column of the copy holds only doubles (an integer in a REAL
//! column of SQLite is read as a REAL, and `convert` in `analytics.rs` refuses text and any integer that a
//! double does not hold), so SQLite's branch for an INTEGER value, with its separate integer sum, is never
//! taken; NULLs are skipped by both engines and counted by neither.
//!
//! 1. Each step `s_i + x_i = t + e_i` is exact: `t = fl(s_i + x_i)` and `e_i` is the rounding error, which
//!    the two branches (Fast2Sum, `|a| >= |b|`) obtain without error, also for subnormals (an addition whose
//!    result is subnormal is exact, so then `e_i = 0`). So `T = s + sum(e_i)` is the exact sum of the
//!    values, in whatever order they are added, `s` being the final `s` of SQLite.
//! 2. `|e_i| <= u |s_i|` with `u = 2^-53` and `|s_i| <= A = sum |x|` (partial sums of absolute values; the
//!    rounding of `s_i` itself adds a relative `u` that the factors below cover), so `sum |e_i| <= n u A`.
//! 3. `c` is the plain double sum of the `n` values `e_i` in order, so by the standard bound of recursive
//!    summation (no overflow, no loss in the subnormal range, where additions are exact)
//!    `|c - sum e_i| <= (n - 1) u / (1 - (n - 1) u) * sum |e_i| <= 1.001 n^2 u^2 A` for `n <= 2^40`
//!    (then `n u <= 2^-13`). That is the term `E`.
//! 4. The final addition is `fl(s + c)` of two doubles whose exact sum is `T + delta` with `|delta| <= E`.
//!    So SQLite's result is `round(x)` for some real `x` in `[T - E, T + E]`, whatever the order of the rows.
//!    Rounding to nearest (ties to even) is monotone, so the result lies between `round(T - E)` and
//!    `round(T + E)`, and when these are the same double, that double is SQLite's answer.
//! 5. We do not know `T` but keep `V`, an approximation of it, as a triple-double `hi + mid + lo` made
//!    with two-sum chains (`hi, e1 = two_sum(hi, x); mid, e2 = two_sum(mid, e1); lo += e2`), so only the
//!    last addition `lo += e2` rounds. `|mid| <= m u A (1 + ..)`, `|e2| <= u |mid|`, so `|lo| <= 1.01 m^2 u^2 A`
//!    and `|V - T| <= 1.01 m^3 u^3 A + 4 u^2 A`, where `m` is the number of additions made into the state (`n`,
//!    plus 3 for each state that was combined into it, since `combine` adds the three parts of the other state
//!    as values and each addition keeps the bounds) and the second term covers the rounding of the final
//!    collapse of the three parts to `vh + vl` (`vh` a double, `vl = fl(e3 + e2)` with `|vl| <= 1.01 u |vh|`).
//!    This is `E'`, smaller than `E` by the factor `n u` (below 2^-13 for `n <= 2^40`).
//! 6. `A` is kept as a double-double the same way (`ah + al`); `A_up = (ah + al)(1 + 2^-20)` is at least the
//!    true `A` (the double-double's own error is at most `n^2 u^2` of `A`, about 2^-26 at `n = 2^40`).
//!    `W = (c1 A_up)(1 + 2^-40) + 2^-1070` with `c1 = 1.001 n^2 2^-106 + 1.01 m^3 2^-159 + 4 * 2^-106`
//!    is at least `E + E'`: the factor `1 + 2^-40` covers the few roundings of the product and the sum, and
//!    `2^-1070` (16 smallest subnormals) covers a product that underflows (its absolute loss is at most
//!    `2^-1075`; every other rounding above is relative).
//! 7. The verdict: every real number in `[V - W, V + W]` rounds to `vh` when `vl + W < gap_up / 2` and
//!    `-vl + W < gap_down / 2` (strictly: a number on the edge of the cell is a tie, and goes to SQLite), where
//!    the gaps are those from `vh` toward larger and toward smaller magnitude, exact doubles (half the
//!    gap below a power of two), and `vl` has the sign of `vh` taken out. The comparison `2 (vl + W) < gap` is
//!    made with the exact two-sum of `vl + W`, so it has no rounding. Then `vh` is SQLite's `sum`, and
//!    `vh / n` is its `avg`. Otherwise 7b is tried, and when it does not hold either, the function raises.
//!
//!    7b. The second proof, for values with a coarse smallest step (#719). Let `q = 2^k` be the smallest set bit
//!    of any value, so every value is a multiple of `q`. A double sum or difference of multiples of `q` is a
//!    multiple of `q` (rounding drops low bits, it never makes lower ones), so every `e_i`, every partial sum of
//!    them, and `hi`, `mid`, `lo` and the parts of the collapse are multiples of `q` too, and a multiple of `q`
//!    below `2^53 q` in magnitude is a double. When `4 m u A_up < 2^53 q`, nothing that is added plainly is ever
//!    rounded: the partial sums of the `e_i` stay under `1.001 n u A` (2), `lo` under `1.01 m^2 u^2 A`, and
//!    `vl = e3 + e2` under `2.01 u A` (for `m = 1` both are zero). The factor 4 also covers the roundings of the
//!    test itself. So `s + c = T` and `vh + vl = T` exactly, and SQLite's `fl(s + c)` is `fl(vh + vl)`: the exact
//!    sum rounded once, a tie included (ties to even, in both). This holds in any order of the rows.
//! 8. Raised without a proof: `n > 2^40` (or `m > 2^40`); any part not finite (an input that is infinite or NaN
//!    makes `A` or the sum not finite; NaN cannot be in a SQLite column, it is stored as NULL); `A_up > 2^1022`,
//!    because then a partial sum could overflow in SQLite (below it, `|s_i| <= A` stays under the largest
//!    double, and so does `fl(s + c)`), where SQLite goes to `inf` or to its overflow branch.
//! 9. Sign of zero: SQLite's `s` starts at `+0.0` and `+0.0 + (-0.0) = +0.0`, `x + (-x) = +0.0`, so its result
//!    is never `-0.0`; ours is `vh + 0.0`, also never `-0.0`; when the whole interval lies in the cell of
//!    zero the answer is `+0.0` for either sign of `vh`.
//! 10. `n = 0` (an empty set, or a column of only NULLs): SQLite returns NULL for both `sum` and `avg`, so the
//!     result is NULL. Values that sum to exactly zero give `0.0` (not NULL), because `n > 0`.
//!
//! What the proof leaves to tests: the transcription of `sumStep` (the unit tests against the bundled SQLite
//! and `tests/differential.rs`) and the bound on random data
//! (`docs/research/experiments/exact-sum/prove.py`, which found no yes with other bits).
//!
//! # The INTEGER case
//!
//! SQLite adds integers exactly in 64 bits until a partial sum overflows, then switches to its approximate
//! sum (or raises for `sum`). Every partial sum, in any order, is at most `sum |x|` in absolute value, so when
//! `sum |x| <= i64::MAX` no partial sum overflows and the result is the exact `sum` (an `i64`) and
//! `avg = (double) sum / (double) n`, as `avgFinalize` computes. Both sums are kept in `i128`, which cannot
//! overflow for fewer than 2^64 values of 64 bits. Otherwise the function raises.

use std::ffi::{CStr, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::PoisonError;

use duckdb::ffi;

use crate::fork_safe::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// The words that every refusal to prove SQLite's bits starts with (`verdict`): a read that fails with them
/// is one that SQLite answers, and the router remembers that (`routing.rs`, #719). Any other DuckDB error is not.
pub(crate) const GAVE_UP: &str = "gave up: ";

/// Whether `e` is the exact aggregate giving up, and not another failure of DuckDB.
pub(crate) fn gave_up(e: &crate::Error) -> bool {
    matches!(e, crate::Error::Statement { code, message } if &**code == "DuckDB" && message.contains(GAVE_UP))
}

/// `a + b` as a double and its exact rounding error.
#[inline]
fn two_sum(a: f64, b: f64) -> (f64, f64) {
    let s = a + b;
    let bb = s - a;
    (s, (a - (s - bb)) + (b - bb))
}

/// `2^k` for a normal exponent.
#[inline]
fn pow2(k: i32) -> f64 {
    debug_assert!((-1022..=1023).contains(&k));
    f64::from_bits(((1023 + i64::from(k)) as u64) << 52)
}

/// `2^-1070`, 16 smallest subnormals.
const FLOOR: f64 = 16.0 * f64::from_bits(1);

/// The state of `humemdb_sum_real` and `humemdb_avg_real`. See the module comment for the fields.
#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub(crate) struct RealState {
    n: u64,
    m: u64,
    hi: f64,
    mid: f64,
    lo: f64,
    ah: f64,
    al: f64,
    /// The exponent of the smallest set bit of any value (`k` of 7b); `i32::MAX` while every value is zero.
    low: i32,
}

/// The exponent of the smallest set bit of `x`: `x` is an odd multiple of `2^k`. `i32::MAX` for zero. (An infinite
/// value or NaN gives some number; `verdict` refuses the state before it is read.)
#[inline]
fn lowest_bit(x: f64) -> i32 {
    let bits = x.to_bits();
    let e = (bits >> 52) as i32 & 0x7FF;
    let man = (bits & ((1 << 52) - 1)) | (u64::from(e != 0) << 52);
    if man == 0 {
        return i32::MAX;
    }
    e.max(1) - 1075 + man.trailing_zeros() as i32
}

impl RealState {
    pub(crate) const fn new() -> Self {
        RealState {
            n: 0,
            m: 0,
            hi: 0.0,
            mid: 0.0,
            lo: 0.0,
            ah: 0.0,
            al: 0.0,
            low: i32::MAX,
        }
    }

    #[inline]
    fn add_sum(&mut self, x: f64) {
        let (hi, e1) = two_sum(self.hi, x);
        let (mid, e2) = two_sum(self.mid, e1);
        self.hi = hi;
        self.mid = mid;
        self.lo += e2;
    }

    #[inline]
    fn add_abs(&mut self, x: f64) {
        let (ah, e) = two_sum(self.ah, x);
        self.ah = ah;
        self.al += e;
    }

    /// One value that is not NULL.
    #[inline]
    pub(crate) fn update(&mut self, x: f64) {
        self.n = self.n.saturating_add(1);
        self.m = self.m.saturating_add(1);
        self.low = self.low.min(lowest_bit(x));
        self.add_sum(x);
        self.add_abs(x.abs());
    }

    /// Adds the state `other` (any split of the values, in any order).
    pub(crate) fn combine(&mut self, other: &RealState) {
        self.n = self.n.saturating_add(other.n);
        self.m = self.m.saturating_add(other.m).saturating_add(3);
        self.low = self.low.min(other.low);
        for x in [other.hi, other.mid, other.lo] {
            self.add_sum(x);
        }
        for x in [other.ah, other.al] {
            self.add_abs(x);
        }
    }

    /// `A_up` and the half width `W` (module comment, 6).
    fn window(&self) -> (f64, f64) {
        let a_up = (self.ah + self.al) * (1.0 + pow2(-20));
        let (n, m) = (self.n as f64, self.m as f64);
        let c1 = 1.001 * n * n * pow2(-106) + 1.01 * m * m * m * pow2(-159) + 4.0 * pow2(-106);
        (a_up, (c1 * a_up) * (1.0 + pow2(-40)) + FLOOR)
    }

    /// Whether no addition of rounding errors was itself rounded, in SQLite or here (module comment, 7b).
    fn nothing_lost(&self, a_up: f64) -> bool {
        // `A_up <= 2^1022` was checked, so a bound of `2^1024` and more always holds
        let top = self.low.saturating_add(53);
        top > 1023 || 4.0 * self.m as f64 * pow2(-53) * a_up < pow2(top)
    }

    /// `Ok(None)`: no value (NULL). `Ok(Some((sum, n)))`: SQLite's `sum` is `sum`. `Err`: SQLite answers.
    pub(crate) fn verdict(&self) -> Result<Option<(f64, u64)>, &'static CStr> {
        if self.n == 0 {
            return Ok(None);
        }
        if self.n > 1 << 40 || self.m > 1 << 40 {
            return Err(c"gave up: too many values for the exact sum to be proven");
        }
        let parts = [self.hi, self.mid, self.lo, self.ah, self.al];
        if !parts.iter().all(|p| p.is_finite()) {
            return Err(c"gave up: a value or a sum is not finite");
        }
        // only zeros (of either sign): SQLite's sum starts at +0.0 and stays +0.0 (module comment, 9)
        if self.ah == 0.0 && self.al == 0.0 {
            return Ok(Some((0.0, self.n)));
        }
        let (a_up, w) = self.window();
        if a_up.is_nan() || a_up > pow2(1022) || !w.is_finite() {
            return Err(
                c"gave up: the sum of absolute values is too large for SQLite's sum to be proven",
            );
        }
        // collapse hi + mid + lo to vh + vl (module comment, 5)
        let (s1, e1) = two_sum(self.hi, self.mid);
        let (s2, e2) = two_sum(e1, self.lo);
        let (vh, e3) = two_sum(s1, s2);
        let vl = e3 + e2;
        if !vh.is_finite() {
            return Err(c"gave up: a value or a sum is not finite");
        }
        let (up, down) = gaps(vh);
        let v = if vh.is_sign_negative() && vh != 0.0 {
            -vl
        } else {
            vl
        };
        for (d, gap) in [(v, up), (-v, down)] {
            let (s, err) = two_sum(d, w);
            let twice = 2.0 * s;
            if !(twice < gap || (twice == gap && err < 0.0)) {
                if self.nothing_lost(a_up) {
                    return Ok(Some((vh + vl + 0.0, self.n)));
                }
                return Err(c"gave up: SQLite's sum may differ in the last digit (the sum is too close to the middle of two doubles)");
            }
        }
        Ok(Some((vh + 0.0, self.n)))
    }
}

/// The gaps of the double `vh` toward larger and toward smaller magnitude: exact doubles.
fn gaps(vh: f64) -> (f64, f64) {
    let bits = vh.abs().to_bits();
    let (e, man) = (bits >> 52, bits & ((1 << 52) - 1));
    let up = f64::from_bits(if e >= 53 {
        (e - 52) << 52
    } else {
        1 << (e.max(1) - 1)
    });
    let down = if man == 0 && e > 1 { up / 2.0 } else { up };
    (up, down)
}

/// The state of `humemdb_sum_int` and `humemdb_avg_int`.
#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub(crate) struct IntState {
    n: u64,
    sum: i128,
    abs: i128,
}

impl IntState {
    pub(crate) const fn new() -> Self {
        IntState {
            n: 0,
            sum: 0,
            abs: 0,
        }
    }

    #[inline]
    pub(crate) fn update(&mut self, x: i64) {
        self.n = self.n.saturating_add(1);
        self.sum = self.sum.saturating_add(i128::from(x));
        self.abs = self.abs.saturating_add(i128::from(x).abs());
    }

    pub(crate) fn combine(&mut self, other: &IntState) {
        self.n = self.n.saturating_add(other.n);
        self.sum = self.sum.saturating_add(other.sum);
        self.abs = self.abs.saturating_add(other.abs);
    }

    /// `Ok(None)`: NULL. `Ok(Some((sum, n)))`: SQLite's exact `sum`.
    pub(crate) fn verdict(&self) -> Result<Option<(i64, u64)>, &'static CStr> {
        if self.n == 0 {
            return Ok(None);
        }
        if self.abs > i128::from(i64::MAX) {
            return Err(
                c"gave up: a partial sum of the integers may pass 64 bits, which SQLite adds in another way",
            );
        }
        // |sum| <= abs <= i64::MAX
        Ok(Some((self.sum as i64, self.n)))
    }
}

/// What the C callbacks need from a state.
trait Acc: Copy {
    type In: Copy;
    fn zero() -> Self;
    fn add(&mut self, x: Self::In);
    fn merge(&mut self, other: &Self);
    /// Writes the answer at `slot` (one double or one 64-bit integer); `Ok(false)` is NULL.
    ///
    /// # Safety
    /// `slot` must be valid for an unaligned write of 8 bytes.
    unsafe fn finish(&self, avg: bool, slot: *mut u8) -> Result<bool, &'static CStr>;
}

impl Acc for RealState {
    type In = f64;
    fn zero() -> Self {
        RealState::new()
    }
    fn add(&mut self, x: f64) {
        self.update(x);
    }
    fn merge(&mut self, other: &Self) {
        self.combine(other);
    }
    unsafe fn finish(&self, avg: bool, slot: *mut u8) -> Result<bool, &'static CStr> {
        let Some((sum, n)) = self.verdict()? else {
            return Ok(false);
        };
        let out = if avg { sum / n as f64 } else { sum };
        // SAFETY: the caller guarantees `slot` is valid for 8 bytes
        unsafe { slot.cast::<f64>().write_unaligned(out) };
        Ok(true)
    }
}

impl Acc for IntState {
    type In = i64;
    fn zero() -> Self {
        IntState::new()
    }
    fn add(&mut self, x: i64) {
        self.update(x);
    }
    fn merge(&mut self, other: &Self) {
        self.combine(other);
    }
    unsafe fn finish(&self, avg: bool, slot: *mut u8) -> Result<bool, &'static CStr> {
        let Some((sum, n)) = self.verdict()? else {
            return Ok(false);
        };
        // SAFETY: the caller guarantees `slot` is valid for 8 bytes
        unsafe {
            if avg {
                slot.cast::<f64>().write_unaligned(sum as f64 / n as f64);
            } else {
                slot.cast::<i64>().write_unaligned(sum);
            }
        }
        Ok(true)
    }
}

/// Runs `f`; a panic becomes an error of the function, since it must not cross into C++.
fn guarded(info: ffi::duckdb_function_info, f: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(f)).is_err() {
        // SAFETY: `info` is the pointer DuckDB passed to the callback that called us; the text is static
        unsafe {
            ffi::duckdb_aggregate_function_set_error(
                info,
                c"internal error in an aggregate of HumemDB".as_ptr(),
            )
        };
    }
}

unsafe extern "C" fn state_size<A: Acc>(_info: ffi::duckdb_function_info) -> ffi::idx_t {
    std::mem::size_of::<A>() as ffi::idx_t
}

unsafe extern "C" fn state_init<A: Acc>(
    info: ffi::duckdb_function_info,
    state: ffi::duckdb_aggregate_state,
) {
    guarded(info, || {
        // SAFETY: DuckDB gives a buffer of `state_size` bytes, which may be unaligned for `A`
        unsafe { state.cast::<A>().write_unaligned(A::zero()) }
    });
}

unsafe extern "C" fn update<A: Acc>(
    info: ffi::duckdb_function_info,
    input: ffi::duckdb_data_chunk,
    states: *mut ffi::duckdb_aggregate_state,
) {
    guarded(info, || {
        // SAFETY: `input` is a chunk with one flat vector of `A::In` and `rows` rows, and `states` holds one
        // pointer to an initialised state per row (the C API contract of the aggregate callbacks); every
        // access is unaligned
        unsafe {
            let rows = ffi::duckdb_data_chunk_get_size(input) as usize;
            let vector = ffi::duckdb_data_chunk_get_vector(input, 0);
            let data = ffi::duckdb_vector_get_data(vector).cast::<A::In>();
            let validity = ffi::duckdb_vector_get_validity(vector);
            for row in 0..rows {
                if !validity.is_null()
                    && !ffi::duckdb_validity_row_is_valid(validity, row as ffi::idx_t)
                {
                    continue;
                }
                let at = (*states.add(row)).cast::<A>();
                let mut a = at.read_unaligned();
                a.add(data.add(row).read_unaligned());
                at.write_unaligned(a);
            }
        }
    });
}

unsafe extern "C" fn combine<A: Acc>(
    info: ffi::duckdb_function_info,
    source: *mut ffi::duckdb_aggregate_state,
    target: *mut ffi::duckdb_aggregate_state,
    count: ffi::idx_t,
) {
    guarded(info, || {
        // SAFETY: `source` and `target` each hold `count` pointers to initialised states
        unsafe {
            for i in 0..count as usize {
                let from = (*source.add(i)).cast::<A>().read_unaligned();
                let at = (*target.add(i)).cast::<A>();
                let mut to = at.read_unaligned();
                to.merge(&from);
                at.write_unaligned(to);
            }
        }
    });
}

unsafe extern "C" fn finalize<A: Acc, const AVG: bool>(
    info: ffi::duckdb_function_info,
    source: *mut ffi::duckdb_aggregate_state,
    result: ffi::duckdb_vector,
    count: ffi::idx_t,
    offset: ffi::idx_t,
) {
    let mut failed: Option<&'static CStr> = None;
    guarded(info, || {
        // SAFETY: `source` holds `count` pointers to initialised states, and `result` is a flat vector of
        // 8-byte values with room for `offset + count` rows
        unsafe {
            let data = ffi::duckdb_vector_get_data(result).cast::<u8>();
            for i in 0..count as usize {
                let row = offset as usize + i;
                let a = (*source.add(i)).cast::<A>().read_unaligned();
                match a.finish(AVG, data.add(row * 8)) {
                    Ok(true) => {}
                    Ok(false) => {
                        ffi::duckdb_vector_ensure_validity_writable(result);
                        let validity = ffi::duckdb_vector_get_validity(result);
                        ffi::duckdb_validity_set_row_invalid(validity, row as ffi::idx_t);
                    }
                    Err(why) => {
                        failed = Some(why);
                        return;
                    }
                }
            }
        }
    });
    if let Some(why) = failed {
        // SAFETY: `info` is the pointer of this callback, the text is static
        unsafe { ffi::duckdb_aggregate_function_set_error(info, why.as_ptr()) };
    }
}

/// Registers one function: `name(input) -> output`.
///
/// # Safety
/// `con` must be a live connection.
unsafe fn register_one<A: Acc, const AVG: bool>(
    con: ffi::duckdb_connection,
    name: &CStr,
    input: ffi::DUCKDB_TYPE,
    output: ffi::DUCKDB_TYPE,
) -> Result<(), String> {
    // SAFETY: every handle is created, used and destroyed here; DuckDB copies the function on register
    unsafe {
        let mut f = ffi::duckdb_create_aggregate_function();
        let mut t_in = ffi::duckdb_create_logical_type(input);
        let mut t_out = ffi::duckdb_create_logical_type(output);
        ffi::duckdb_aggregate_function_set_name(f, name.as_ptr());
        ffi::duckdb_aggregate_function_add_parameter(f, t_in);
        ffi::duckdb_aggregate_function_set_return_type(f, t_out);
        ffi::duckdb_aggregate_function_set_functions(
            f,
            Some(state_size::<A>),
            Some(state_init::<A>),
            Some(update::<A>),
            Some(combine::<A>),
            Some(finalize::<A, AVG>),
        );
        let state = ffi::duckdb_register_aggregate_function(con, f);
        ffi::duckdb_destroy_logical_type(&mut t_in);
        ffi::duckdb_destroy_logical_type(&mut t_out);
        ffi::duckdb_destroy_aggregate_function(&mut f);
        if state == ffi::DuckDBSuccess {
            Ok(())
        } else {
            Err(format!(
                "DuckDB refused to register {}",
                name.to_string_lossy()
            ))
        }
    }
}

/// SQLite's `round(x, n)`, computed by SQLite itself: its digits come from its own `printf` and its own reading
/// of text, which no formula in DuckDB repeats. Each thread keeps a connection in memory for it.
fn sqlite_round(x: f64, n: i64) -> rusqlite::Result<f64> {
    thread_local! {
        static DB: rusqlite::Result<rusqlite::Connection> = rusqlite::Connection::open_in_memory();
    }
    DB.with(|db| {
        let db = db.as_ref().map_err(|_| rusqlite::Error::InvalidQuery)?;
        db.prepare_cached("SELECT round(?1, ?2)")?
            .query_row((x, n), |r| r.get(0))
    })
}

/// `humemdb_round(DOUBLE, BIGINT) -> DOUBLE`, NULL for a NULL of either.
unsafe extern "C" fn round(
    info: ffi::duckdb_function_info,
    input: ffi::duckdb_data_chunk,
    output: ffi::duckdb_vector,
) {
    let done = catch_unwind(AssertUnwindSafe(|| -> rusqlite::Result<()> {
        // SAFETY: `input` is a chunk of two flat vectors, DOUBLE and BIGINT, and `output` a flat DOUBLE vector
        // with room for as many rows (the C API contract of a scalar function); every access is unaligned
        unsafe {
            let rows = ffi::duckdb_data_chunk_get_size(input) as usize;
            let (x, n) = (
                ffi::duckdb_data_chunk_get_vector(input, 0),
                ffi::duckdb_data_chunk_get_vector(input, 1),
            );
            let (xs, ns) = (
                ffi::duckdb_vector_get_data(x).cast::<f64>(),
                ffi::duckdb_vector_get_data(n).cast::<i64>(),
            );
            let valid = [
                ffi::duckdb_vector_get_validity(x),
                ffi::duckdb_vector_get_validity(n),
            ];
            let out = ffi::duckdb_vector_get_data(output).cast::<f64>();
            for row in 0..rows {
                let null = valid.iter().any(|v| {
                    !v.is_null() && !ffi::duckdb_validity_row_is_valid(*v, row as ffi::idx_t)
                });
                if null {
                    ffi::duckdb_vector_ensure_validity_writable(output);
                    let validity = ffi::duckdb_vector_get_validity(output);
                    ffi::duckdb_validity_set_row_invalid(validity, row as ffi::idx_t);
                    continue;
                }
                let value =
                    sqlite_round(xs.add(row).read_unaligned(), ns.add(row).read_unaligned())?;
                out.add(row).write_unaligned(value);
            }
        }
        Ok(())
    }));
    if !matches!(done, Ok(Ok(()))) {
        // SAFETY: `info` is the pointer DuckDB passed to this call; the text is static
        unsafe {
            ffi::duckdb_scalar_function_set_error(info, c"internal error in humemdb_round".as_ptr())
        };
    }
}

/// # Safety
/// `con` must be a live connection.
unsafe fn register_round(con: ffi::duckdb_connection) -> Result<(), String> {
    // SAFETY: every handle is created, used and destroyed here; DuckDB copies the function on register
    unsafe {
        let mut f = ffi::duckdb_create_scalar_function();
        let mut real = ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE);
        let mut int = ffi::duckdb_create_logical_type(ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT);
        ffi::duckdb_scalar_function_set_name(f, c"humemdb_round".as_ptr());
        ffi::duckdb_scalar_function_add_parameter(f, real);
        ffi::duckdb_scalar_function_add_parameter(f, int);
        ffi::duckdb_scalar_function_set_return_type(f, real);
        ffi::duckdb_scalar_function_set_function(f, Some(round));
        let state = ffi::duckdb_register_scalar_function(con, f);
        ffi::duckdb_destroy_logical_type(&mut real);
        ffi::duckdb_destroy_logical_type(&mut int);
        ffi::duckdb_destroy_scalar_function(&mut f);
        if state == ffi::DuckDBSuccess {
            Ok(())
        } else {
            Err("DuckDB refused to register humemdb_round".into())
        }
    }
}

/// Registers the functions in the database of `con` (the system catalog of the instance, so once per
/// database; a second registration replaces the first).
///
/// # Safety
/// `con` must be a live connection.
unsafe fn register_all(con: ffi::duckdb_connection) -> Result<(), String> {
    const D: ffi::DUCKDB_TYPE = ffi::DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE;
    const I: ffi::DUCKDB_TYPE = ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT;
    // SAFETY: forwarded
    unsafe {
        register_one::<RealState, false>(con, c"humemdb_sum_real", D, D)?;
        register_one::<RealState, true>(con, c"humemdb_avg_real", D, D)?;
        register_one::<IntState, false>(con, c"humemdb_sum_int", I, I)?;
        register_one::<IntState, true>(con, c"humemdb_avg_int", I, D)?;
        register_round(con)
    }
}

/// Held shared while DuckDB is opened, from its configuration to its first statements, and alone by the first
/// [`warm_up`] and by a thread that forks ([`crate::lock_for_fork`]). `true` once [`warm_up`] ran in this process.
///
/// DuckDB makes some of what it keeps for the process on first use, such as the grammar of its parser and its
/// keyword list, behind the guard C++ puts around a function-local static. A child forked while a thread is
/// inside such a guard waits for it for ever (#885). So the first open runs [`warm_up`] under this lock, and a
/// fork waits for it, and for the opens that run.
///
/// Lock order at a fork: the Python binding's map of files, the list of the copy's threads, this lock, then
/// SQLite's static mutexes. A thread that holds this lock takes none of the others, and only calls DuckDB, so
/// the thread that forks cannot wait for a thread that waits for it. No thread takes it twice: a second shared
/// lock could wait for a fork that waits for the first.
static ENTRY: RwLock<bool> = RwLock::new(false);

/// What a thread holds over a fork.
pub(crate) type ForkEntry = RwLockWriteGuard<'static, bool>;

/// The lock alone: for a fork.
pub(crate) fn fork_entry() -> ForkEntry {
    ENTRY.write().unwrap_or_else(PoisonError::into_inner)
}

/// The lock shared, with DuckDB warmed up: what every open of DuckDB holds.
pub(crate) fn open_entry() -> RwLockReadGuard<'static, bool> {
    let warm = *ENTRY.read().unwrap_or_else(PoisonError::into_inner);
    if !warm {
        let mut warm = fork_entry();
        if !*warm {
            // one that fails is tried again by the next open, and what made it fail shows in the open that follows
            *warm = warm_up().is_ok();
        }
    }
    ENTRY.read().unwrap_or_else(PoisonError::into_inner)
}

/// Do once, in a database in memory with one thread, what a build, a catch-up, and a read of the copy do, with
/// a column of each type the copy has, so that DuckDB makes what it keeps for the process now and not while
/// another thread may fork. What only some other function or type makes is still made on its first use.
///
/// For a new DuckDB: `nm -C` of a release build names each `guard variable for` a function-local static, and its
/// first byte in memory is 1 once it is made. None may be made by the first build of a copy after this ran.
fn warm_up() -> Result<(), duckdb::Error> {
    use duckdb::types::Value as D;
    let fail = || duckdb::Error::DuckDBFailure(ffi::Error::new(ffi::DuckDBError), None);
    // SAFETY: each handle is created, used and, unless it moves into `_db`, destroyed here
    let (_db, conn) = unsafe {
        let mut config = closed_config(Instance::Parser, false).ok_or_else(fail)?;
        let mut db: ffi::duckdb_database = std::ptr::null_mut();
        let opened = ffi::duckdb_open_ext(std::ptr::null(), &mut db, config, std::ptr::null_mut());
        ffi::duckdb_destroy_config(&mut config);
        if opened != ffi::DuckDBSuccess {
            return Err(fail());
        }
        let guard = RawDb(db);
        let mut con: ffi::duckdb_connection = std::ptr::null_mut();
        if ffi::duckdb_connect(db, &mut con) != ffi::DuckDBSuccess {
            return Err(fail());
        }
        let registered = register_all(con);
        ffi::duckdb_disconnect(&mut con);
        registered.map_err(|_| fail())?;
        let conn = duckdb::Connection::open_from_raw(db)?;
        (guard, conn)
    };
    conn.execute_batch(
        "CREATE SCHEMA w; CREATE TABLE w.\"t\" (\"rowid\" BIGINT, \"i\" BIGINT, \"r\" DOUBLE, \"d\" DATE, \
         \"s\" VARCHAR, \"b\" BLOB); CREATE VIEW \"t\" AS SELECT \"i\", \"r\", \"d\", \"s\", \"b\" FROM w.\"t\"; \
         CREATE OR REPLACE TEMP MACRO humemdb_nan_null(x) AS CASE WHEN isnan(x) THEN NULL ELSE x END; BEGIN",
    )?;
    {
        let mut rows = conn.appender_to_db("t", "w")?;
        rows.append_row(duckdb::appender_params_from_iter([
            D::BigInt(1),
            D::BigInt(2),
            D::Double(3.0),
            D::Date32(0),
            D::Text("a".into()),
            D::Blob(vec![0]),
        ]))?;
        rows.flush()?;
    }
    let mut read = conn.prepare(
        "SELECT s, count(*), sum(i), min(r), max(d), avg(r), humemdb_sum_int(i), humemdb_sum_real(r), \
         humemdb_nan_null(r + 1) FROM t WHERE s = ? GROUP BY ALL ORDER BY s LIMIT 10",
    )?;
    let mut found = read.query([D::Text("a".into())])?;
    while found.next()?.is_some() {}
    conn.execute_batch("DELETE FROM w.\"t\" WHERE \"rowid\" IN (1); COMMIT")?;
    // a constant column, and one full vector of rows: DuckDB makes a selection for each, which a build uses too
    conn.execute_batch(
        "CREATE TABLE w.\"v\" AS SELECT 'a' AS \"s\", range AS \"i\" FROM range(2048)",
    )
}

/// A DuckDB database opened with the functions above registered. Dereferences to the connection. The
/// database handle is closed after the connection (field order), because the `duckdb` crate's connection
/// made from a raw database does not close it.
pub struct Duck {
    conn: duckdb::Connection,
    _db: RawDb,
}

struct RawDb(ffi::duckdb_database);

// SAFETY: a DuckDB database handle may be used and closed from any thread
unsafe impl Send for RawDb {}

impl Drop for RawDb {
    fn drop(&mut self) {
        // SAFETY: the handle came from `duckdb_open_ext` and is closed once, after its connection
        unsafe { ffi::duckdb_close(&mut self.0) };
    }
}

/// What a DuckDB database that this crate opens is for, which sets its threads (#839).
#[derive(Clone, Copy)]
pub(crate) enum Instance {
    /// The copy of a database: at most four `threads` (the caller's own thread is one of them), so that a program
    /// that embeds HumemDB keeps its cores, and four `async_threads`. DuckDB's own are one per core and many more.
    Copy,
    /// A database in memory that only parses a statement: the caller's thread is enough.
    Parser,
}

/// The configuration of every DuckDB database that this crate opens, given at the open so that no other thread
/// starts first: the threads of `instance`; without the one optimizer step that gave wrong answers (#929); no
/// extension installed or loaded, and none from the community store;
/// and, unless `external_access`, no address or file reached but the database's own and its temporary ones (#839):
/// a library inside another program downloads nothing by itself. The external access cannot be turned on again
/// while the database runs. No memory limit is set, so DuckDB's own holds. The caller destroys the configuration.
///
/// # Safety
///
/// Calls DuckDB's C API; the handle returned is destroyed once, with `duckdb_destroy_config`.
pub(crate) unsafe fn closed_config(
    instance: Instance,
    external_access: bool,
) -> Option<ffi::duckdb_config> {
    let (threads, async_threads) = match instance {
        Instance::Copy => {
            let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
            (cores.min(4), 4)
        }
        Instance::Parser => (1, 0),
    };
    let threads = std::ffi::CString::new(threads.to_string()).ok()?;
    let async_threads = std::ffi::CString::new(async_threads.to_string()).ok()?;
    let mut config: ffi::duckdb_config = std::ptr::null_mut();
    // SAFETY: the handle is created here, and destroyed here when a setting fails
    unsafe {
        if ffi::duckdb_create_config(&mut config) != ffi::DuckDBSuccess {
            return None;
        }
        let mut settings = vec![
            (c"duckdb_api", c"rust"),
            (c"autoinstall_known_extensions", c"false"),
            (c"autoload_known_extensions", c"false"),
            (c"allow_community_extensions", c"false"),
            (c"threads", threads.as_c_str()),
            (c"async_threads", async_threads.as_c_str()),
            // it can take a column of another join side for the one asked for, a wrong answer without an error
            // (duckdb/duckdb#30706, still there in 2.1.0.dev2612211253): on again with the first release that has the fix
            (c"disabled_optimizers", c"common_subplan"),
        ];
        if !external_access {
            settings.push((c"enable_external_access", c"false"));
        }
        for (name, value) in settings {
            if ffi::duckdb_set_config(config, name.as_ptr(), value.as_ptr()) != ffi::DuckDBSuccess {
                ffi::duckdb_destroy_config(&mut config);
                return None;
            }
        }
    }
    Some(config)
}

/// The name DuckDB gives a file that it keeps beside `path` (its log, and its temporary folder): the path and then
/// `suffix`, except that with a `?` in the path the suffix goes before the first one, as in a URL (not for a Windows
/// path that starts with `\\?\`). This is DuckDB's `Path::AddSuffixToPath`; every name of DuckDB's own that HumemDB
/// removes, checks, or allows comes from here (#856).
pub(crate) fn duck_beside(path: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    // a database whose path is not UTF-8 is refused at the open
    match path.to_str() {
        Some(text) if !text.starts_with(r"\\?\") && text.contains('?') => {
            let (before, after) = text.split_at(text.find('?').unwrap_or(text.len()));
            format!("{before}{suffix}{after}").into()
        }
        _ => {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            name.into()
        }
    }
}

/// For a path whose logs DuckDB does not name after the whole path (a `?`), those names as a list of SQL texts.
fn query_path(path: &[u8]) -> Option<String> {
    let path = std::path::Path::new(std::str::from_utf8(path).ok()?);
    let mut plain = path.as_os_str().to_owned();
    plain.push(".wal");
    if duck_beside(path, ".wal").as_os_str() == plain {
        return None;
    }
    let logs = [".wal", ".wal.checkpoint", ".wal.recovery"].map(|suffix| {
        let log = duck_beside(path, suffix);
        format!("'{}'", log.to_string_lossy().replace('\'', "''"))
    });
    Some(logs.join(", "))
}

impl std::ops::Deref for Duck {
    type Target = duckdb::Connection;
    fn deref(&self) -> &duckdb::Connection {
        &self.conn
    }
}

impl Duck {
    /// Opens (or creates) the file, or a database in memory for `None`, and registers the functions
    /// (not in a read only database, which takes no new function and whose reads do not use them).
    /// `memory` is the most bytes that the database takes, `None` for DuckDB's own limit. It holds
    /// from the open on, the replay of the log included.
    pub fn open(
        path: Option<&std::path::Path>,
        read_only: bool,
        memory: Option<u64>,
    ) -> Result<Duck, duckdb::Error> {
        use std::ffi::CString;
        let fail = |text: String| {
            duckdb::Error::DuckDBFailure(ffi::Error::new(ffi::DuckDBError), Some(text))
        };
        // the raw bytes on Unix, as the `duckdb` crate passes them; elsewhere a path that is not UTF-8 is refused
        #[cfg(unix)]
        fn path_bytes(p: &std::path::Path) -> Option<Vec<u8>> {
            use std::os::unix::ffi::OsStrExt;
            Some(p.as_os_str().as_bytes().to_vec())
        }
        #[cfg(not(unix))]
        fn path_bytes(p: &std::path::Path) -> Option<Vec<u8>> {
            p.to_str().map(|t| t.as_bytes().to_vec())
        }
        let c_path = match path {
            Some(p) => Some(
                path_bytes(p)
                    .and_then(|b| CString::new(b).ok())
                    .ok_or_else(|| fail("the path is not valid or has a NUL character".into()))?,
            ),
            None => None,
        };
        let entry = open_entry();
        // SAFETY: each handle is created, used and, unless it moves into the result, destroyed here
        unsafe {
            // DuckDB names the log of `a?b.db` `a.wal?b.db`, which the names it allows by itself do not cover: there
            // those names are allowed first, and the external access is turned off once the database is open
            let query = c_path.as_deref().and_then(|p| query_path(p.to_bytes()));
            let config = closed_config(Instance::Copy, query.is_some())
                .ok_or_else(|| fail("DuckDB could not create a configuration".into()))?;
            let set = |k: &CStr, v: &CStr| ffi::duckdb_set_config(config, k.as_ptr(), v.as_ptr());
            let mut ok = true;
            if read_only {
                ok = ok && set(c"access_mode", c"READ_ONLY") == ffi::DuckDBSuccess;
            }
            if let Some(memory) = memory {
                let memory = CString::new(format!("{memory}B")).expect("digits and a B");
                ok = ok && set(c"memory_limit", &memory) == ffi::DuckDBSuccess;
            }
            let mut db: ffi::duckdb_database = std::ptr::null_mut();
            let mut c_err: *mut std::os::raw::c_char = std::ptr::null_mut();
            let state = if ok {
                ffi::duckdb_open_ext(
                    c_path.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                    &mut db,
                    config,
                    &mut c_err,
                )
            } else {
                ffi::DuckDBError
            };
            let mut config = config;
            ffi::duckdb_destroy_config(&mut config);
            if state != ffi::DuckDBSuccess {
                let text = if c_err.is_null() {
                    "DuckDB could not open the database".to_string()
                } else {
                    let t = CStr::from_ptr(c_err).to_string_lossy().into_owned();
                    ffi::duckdb_free(c_err.cast::<c_void>());
                    t
                };
                return Err(fail(text));
            }
            let guard = RawDb(db);
            if !read_only {
                let mut con: ffi::duckdb_connection = std::ptr::null_mut();
                if ffi::duckdb_connect(db, &mut con) != ffi::DuckDBSuccess {
                    return Err(fail(
                        "DuckDB could not connect to register the aggregates".into(),
                    ));
                }
                let registered = register_all(con);
                ffi::duckdb_disconnect(&mut con);
                registered.map_err(fail)?;
            }
            let conn = duckdb::Connection::open_from_raw(db)?;
            if let Some(logs) = query {
                conn.execute_batch(&format!(
                    "SET allowed_paths = [{logs}]; SET enable_external_access = false"
                ))?;
            }
            // `0 * inf` and `inf - inf` have no value: NULL in SQLite, NaN in DuckDB, where NaN is a value that
            // sorts last and equals itself (#737). the router wraps each REAL expression of `+ - *` in this,
            // which keeps the type of its argument
            conn.execute_batch(
                "CREATE OR REPLACE TEMP MACRO humemdb_nan_null(x) AS CASE WHEN isnan(x) THEN NULL ELSE x END",
            )?;
            // it takes the list of the copy's threads, which comes before this lock
            drop(entry);
            // a background thread of the copy interrupts it when the process ends or the database closes (#777)
            crate::copy_life::duck_opened(conn.interrupt_handle());
            Ok(Duck { conn, _db: guard })
        }
    }
}

#[cfg(test)]
mod tests {
    /// A failed warm-up is silent, and the fix for #885 is then off: a DuckDB that refuses one of its
    /// statements must fail here.
    #[test]
    fn the_warm_up_runs() {
        super::warm_up().unwrap();
    }

    /// The memory limit holds from the open on, so that the replay of a log is inside it (#998).
    #[test]
    fn an_open_takes_the_memory_limit() {
        let duck = super::Duck::open(None, false, Some(500_000_000)).unwrap();
        let limit: String = duck
            .query_row("SELECT current_setting('memory_limit')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(limit, "476.8 MiB");
    }

    /// A fork holds the lock that every open of DuckDB takes (#885): an open waits until the fork is over.
    #[test]
    fn an_open_of_duckdb_waits_for_a_fork() {
        // warmed up before the locks are taken, so that only the lock explains the wait below
        drop(super::Duck::open(None, false, None).unwrap());
        let locks = crate::lock_for_fork();
        let open = std::thread::spawn(|| drop(super::Duck::open(None, false, None).unwrap()));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!open.is_finished(), "the open did not wait");
        drop(locks);
        open.join().unwrap();
    }

    use super::*;

    /// xorshift64*, a fixed generator so that a failure repeats.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    fn data(kind: usize, rng: &mut Rng, n: usize) -> Vec<f64> {
        (0..n)
            .map(|_| match kind {
                0 => (rng.unit() * 100_000.0).round() / 100.0,
                1 => rng.unit() - 0.5,
                2 => (rng.unit() - 0.5) * 10f64.powi(rng.below(13) as i32 - 6),
                3 => [1e300, -1e300, 1e-300, 1.0, 0.1][rng.below(5)],
                4 => [
                    9007199254740992.0 * (1.0 + rng.unit()),
                    0.1,
                    0.1,
                    1e-300,
                    -9007199254740992.0,
                ][rng.below(5)],
                5 => [5e-324, -5e-324, 1e-310, 0.5, -0.5][rng.below(5)],
                // a coarse smallest step: sums fall on the middle of two doubles often (7b)
                6 => rng.below(100_000_001) as f64 / 100.0 - 500_000.0,
                _ => {
                    (rng.below(1 << 30) as f64 - (1 << 29) as f64)
                        * [1.0, 1024.0, 0.0078125][rng.below(3)]
                        + [0.0, 2f64.powi(52)][usize::from(rng.below(50) == 0)]
                }
            })
            .collect()
    }

    fn state(xs: &[f64]) -> RealState {
        let mut s = RealState::new();
        xs.iter().for_each(|&x| s.update(x));
        s
    }

    /// SQLite's own `sum` and `avg` of the values, added in this order.
    fn sqlite(xs: &[f64]) -> (Option<f64>, Option<f64>) {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE t (x REAL)").unwrap();
        let mut ins = c.prepare("INSERT INTO t VALUES (?)").unwrap();
        for x in xs {
            ins.execute([x]).unwrap();
        }
        c.query_row("SELECT sum(x), avg(x) FROM t", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap()
    }

    fn same(a: f64, b: f64) -> bool {
        a.to_bits() == b.to_bits()
    }

    #[test]
    fn a_yes_is_sqlites_answer_whatever_the_split() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let (mut yes, mut no) = (0, 0);
        for round in 0..800 {
            let n = [3, 10, 100, 1000, 5000][round % 5];
            let xs = data(round % 8, &mut rng, n);
            let (sum, avg) = sqlite(&xs);
            // one state, and the same values cut into pieces that are combined in a shuffled order
            let mut parts = Vec::new();
            let mut from = 0;
            while from < xs.len() {
                let to = (from + 1 + rng.below(xs.len())).min(xs.len());
                parts.push(state(&xs[from..to]));
                from = to;
            }
            let mut merged = RealState::new();
            while !parts.is_empty() {
                let p = parts.swap_remove(rng.below(parts.len()));
                merged.combine(&p);
            }
            for s in [state(&xs), merged] {
                match s.verdict() {
                    Ok(Some((v, k))) => {
                        yes += 1;
                        assert!(
                            same(v, sum.unwrap()),
                            "sum {v} != {sum:?} (kind {})",
                            round % 8
                        );
                        assert!(same(v / k as f64, avg.unwrap()), "avg (kind {})", round % 8);
                    }
                    Ok(None) => panic!("no values"),
                    Err(e) => {
                        // values with a coarse step are always proven at these sizes (#719)
                        assert!(round % 8 < 6, "kind {} raised: {e:?}", round % 8);
                        no += 1;
                    }
                }
            }
        }
        // the data is fixed: most sums are proven, and some still go to SQLite, so both outcomes are tried
        assert!(yes >= 1500 && no >= 50, "{yes} yes, {no} no");
    }

    #[test]
    fn the_special_values() {
        // n = 0 is NULL
        assert_eq!(RealState::new().verdict(), Ok(None));
        // not finite values and an overflowing sum of absolute values raise
        for xs in [
            &[f64::INFINITY, 1.0][..],
            &[f64::NAN][..],
            &[1.0, f64::NEG_INFINITY][..],
            &[f64::MAX, f64::MAX][..],
            &[1e308, -1e308][..],
        ] {
            assert!(state(xs).verdict().is_err(), "{xs:?}");
        }
        // one value is itself, and the sign of zero is SQLite's: +0.0
        assert_eq!(state(&[0.1]).verdict(), Ok(Some((0.1, 1))));
        for xs in [&[-0.0][..], &[0.0, -0.0][..], &[-0.0, -0.0, -0.0][..]] {
            let (v, _) = state(xs).verdict().unwrap().unwrap();
            assert!(same(v, 0.0), "{xs:?} gave {v:?}");
            assert!(same(sqlite(xs).0.unwrap(), 0.0));
        }
        // values that cancel exactly: SQLite's +0.0, or the read goes to SQLite, never -0.0
        if let Ok(Some((v, _))) = state(&[1.5, -1.5]).verdict() {
            assert!(same(v, 0.0));
        }
        // a sum exactly half way between two doubles is proven when nothing was lost: ties to even, as in SQLite
        for xs in [
            [1.0, f64::EPSILON / 2.0],
            [1.0 + f64::EPSILON, f64::EPSILON / 2.0],
            [-1.0, -f64::EPSILON / 2.0],
        ] {
            let (v, _) = state(&xs).verdict().unwrap().unwrap();
            assert!(same(v, sqlite(&xs).0.unwrap()), "{xs:?} gave {v:?}");
        }
        // and goes to SQLite when a value holds a bit too small for that proof
        assert!(state(&[1.0, f64::EPSILON / 2.0, 1e-300]).verdict().is_err());
        // the smallest set bit, from the smallest subnormal to the largest double
        for (x, k) in [
            (1.0, 0),
            (-0.75, -2),
            (5e-324, -1074),
            (f64::MIN_POSITIVE, -1022),
            (f64::MAX, 971),
            (0.0, i32::MAX),
            (-0.0, i32::MAX),
        ] {
            assert_eq!(lowest_bit(x), k, "{x:?}");
        }
        // subnormals: a yes is SQLite's answer
        if let Ok(Some((v, _))) = state(&[5e-324, 5e-324]).verdict() {
            assert!(same(v, sqlite(&[5e-324, 5e-324]).0.unwrap()));
        }
        // the cell of a power of two is narrower below it
        assert_eq!(gaps(1.0), (f64::EPSILON, f64::EPSILON / 2.0));
        assert_eq!(gaps(-2.0), (2.0 * f64::EPSILON, f64::EPSILON));
        assert_eq!(gaps(0.0), (5e-324, 5e-324));
        assert_eq!(gaps(f64::MAX).0, 2f64.powi(971));
    }

    #[test]
    fn the_integer_state() {
        let mut s = IntState::new();
        assert_eq!(s.verdict(), Ok(None));
        for x in [i64::MAX, -5, 5, i64::MIN + 1] {
            s.update(x);
        }
        // the sum of absolute values passes i64::MAX: SQLite may leave its exact path
        assert!(s.verdict().is_err());
        let mut a = IntState::new();
        let mut b = IntState::new();
        [1_000, -250, 3].iter().for_each(|&x| a.update(x));
        [7, i64::from(i32::MAX)].iter().for_each(|&x| b.update(x));
        a.combine(&b);
        assert_eq!(
            a.verdict(),
            Ok(Some((1_000 - 250 + 3 + 7 + i64::from(i32::MAX), 5)))
        );
    }

    fn duck() -> Duck {
        Duck::open(None, false, None).unwrap()
    }

    /// `threads`, `async_threads`, and whether DuckDB may install, load, or fetch an extension, or reach a file of
    /// its own choosing, as DuckDB itself reports them.
    fn settings(c: &duckdb::Connection) -> (i64, i64, [bool; 4]) {
        let sql = "SELECT CAST(current_setting('threads') AS BIGINT), \
                   CAST(current_setting('async_threads') AS BIGINT), \
                   current_setting('autoinstall_known_extensions'), \
                   current_setting('autoload_known_extensions'), \
                   current_setting('allow_community_extensions'), \
                   current_setting('enable_external_access')";
        c.query_row(sql, [], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                [r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?],
            ))
        })
        .unwrap()
    }

    #[test]
    fn the_parser_database_runs_on_the_callers_thread() {
        // SAFETY: each handle is created, used, and destroyed here, or moves into `conn`, which is dropped first
        unsafe {
            let mut config = closed_config(Instance::Parser, false).unwrap();
            let mut db: ffi::duckdb_database = std::ptr::null_mut();
            let opened =
                ffi::duckdb_open_ext(std::ptr::null(), &mut db, config, std::ptr::null_mut());
            ffi::duckdb_destroy_config(&mut config);
            assert_eq!(opened, ffi::DuckDBSuccess);
            let db = RawDb(db);
            let conn = duckdb::Connection::open_from_raw(db.0).unwrap();
            assert_eq!(settings(&conn), (1, 0, [false; 4]));
        }
    }

    #[test]
    fn the_copy_runs_with_at_most_four_threads_and_fetches_nothing() {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        assert_eq!(settings(&duck()), (cores.min(4) as i64, 4, [false; 4]));
    }

    /// The functions, as DuckDB runs them over several threads and chunks, against SQLite's own `sum` and `avg`.
    #[test]
    fn duckdb_runs_the_functions_and_a_yes_is_sqlites() {
        let d = duck();
        d.execute_batch("SET threads = 4; CREATE TABLE t (g BIGINT, x DOUBLE, i BIGINT)")
            .unwrap();
        let mut rng = Rng(42);
        for kind in [0, 1, 2, 3, 4] {
            let xs = data(kind, &mut rng, 50_000);
            d.execute_batch("DELETE FROM t").unwrap();
            {
                let mut app = d.appender("t").unwrap();
                for (k, x) in xs.iter().enumerate() {
                    app.append_row(duckdb::params![(k % 3) as i64, *x, (k as i64) - 25_000])
                        .unwrap();
                }
            }
            let (sum, avg) = sqlite(&xs);
            let got: Result<(f64, f64), _> = d.query_row(
                "SELECT humemdb_sum_real(x), humemdb_avg_real(x) FROM t",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            );
            match got {
                Ok((s, a)) => {
                    assert!(same(s, sum.unwrap()), "kind {kind}: {s} != {sum:?}");
                    assert!(same(a, avg.unwrap()), "kind {kind}");
                }
                Err(e) => assert!(
                    e.to_string().contains("SQLite")
                        || e.to_string().contains("finite")
                        || e.to_string().contains("too large"),
                    "{e}"
                ),
            }
        }
        // integers: exact sum and the average as SQLite computes it
        let (s, a, n): (i64, f64, i64) = d
            .query_row(
                "SELECT humemdb_sum_int(i), humemdb_avg_int(i), count(i) FROM t",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((s as f64 / n as f64).to_bits(), a.to_bits());
    }

    #[test]
    fn duckdb_null_empty_groups_and_errors() {
        let d = duck();
        d.execute_batch(
            "CREATE TABLE t (g BIGINT, x DOUBLE, i BIGINT); \
             INSERT INTO t VALUES (1, 0.5, 4), (1, NULL, NULL), (2, NULL, NULL), (3, 1.5, 9223372036854775807), (3, 2.5, 1)",
        )
        .unwrap();
        let rows = |sql: &str| -> Vec<(i64, Option<f64>, Option<f64>)> {
            let mut st = d.prepare(sql).unwrap();
            st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        let mut got = rows("SELECT g, humemdb_sum_real(x), humemdb_avg_real(x) FROM t GROUP BY g");
        got.sort_by_key(|r| r.0);
        // a group of only NULLs is NULL, as in SQLite
        assert_eq!(
            got,
            vec![
                (1, Some(0.5), Some(0.5)),
                (2, None, None),
                (3, Some(4.0), Some(2.0))
            ]
        );
        // an empty set is NULL
        assert_eq!(
            rows("SELECT 0, humemdb_sum_real(x), humemdb_avg_real(x) FROM t WHERE g > 9"),
            vec![(0, None, None)]
        );
        // the integer group whose absolute sum passes 2^63 raises
        let e = d
            .prepare("SELECT humemdb_avg_int(i) FROM t WHERE g = 3")
            .unwrap()
            .query_row([], |r| r.get::<_, f64>(0))
            .unwrap_err();
        assert!(e.to_string().contains("partial sum"), "{e}");
        assert_eq!(
            d.query_row("SELECT humemdb_sum_int(i) FROM t WHERE g = 1", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            4
        );
        // an infinite value raises
        d.execute_batch("INSERT INTO t VALUES (4, 'inf', 1)")
            .unwrap();
        let e = d
            .query_row("SELECT humemdb_sum_real(x) FROM t WHERE g = 4", [], |r| {
                r.get::<_, f64>(0)
            })
            .unwrap_err();
        assert!(e.to_string().contains("finite"), "{e}");
    }
}
