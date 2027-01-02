# Stored vector formats

This page says which bytes HumemDB stores for a vector, so that another program can write and read the same blobs. It covers every type that a [vector column](cypher.md#vector-storage-and-index-codes) holds, from 0.14.0. The [golden vectors](https://github.com/humemai/humemdb/blob/main/crates/humemdb-vector-form/golden/vectors.json) are examples of each, with their bytes. A port that follows every step here writes the same bytes as HumemDB, for all of these types.

The index that a vector search walks keeps codes of its own in another form. This page does not cover them.

## The types

`n` is the count of numbers of a vector. All numbers of more than one byte are little-endian.

| Type | SQL column | `n` | Bytes before the tail | Tag | Whole blob, in bytes |
|---|---|---|---|---|---|
| `float32` | `vector(n)` | any | `4n` | no tail | `4n` |
| `float16` | `halfvec(n)` | any | `2n` | the byte 5 | `2n + 1` |
| `int8` | `i8vec(n)` | any | `n` | 6 | `n + 1` or `n + 2`, the odd one |
| `uint8` | `u8vec(n)` | any | `n` | 8 | `n + 1` or `n + 2`, the odd one |
| `bit` | `bitvec(n)` | a multiple of 8 | `n / 8` | 10 | `n / 8 + 1` or `n / 8 + 2`, the odd one |
| `sq8` | `sq8vec(n)` | any | `n + 8` | 12 | `n + 9` or `n + 10`, the odd one |
| `sq4` | `sq4vec(n)` | even | `n / 2 + 8` | 14 | `n / 2 + 9` or `n / 2 + 10`, the odd one |
| `sq2` | `sq2vec(n)` | a multiple of 4 | `n / 4 + 8` | 16 | `n / 4 + 9` or `n / 4 + 10`, the odd one |

A vector has at least one number: writing an empty list is refused, for every type. The limit of 4096 numbers is HumemDB's, for columns, indexes, and some SQL functions, and not one of the form: neither writing nor reading the bytes checks it.

**The tail** makes the length odd. Let `P` be the count of bytes before the tail. If `P` is even, the tail is one byte, the tag. If `P` is odd, the tail is two bytes: `00`, then the tag plus 1. So the last byte of a blob is 6 or 7 for `int8`, 8 or 9 for `uint8`, 10 or 11 for `bit`, 12 or 13 for `sq8`, 14 or 15 for `sq4`, and 16 or 17 for `sq2`. A `float16` blob always ends in the one byte `05`.

## Which type a blob is, and which blobs are refused

Let `L` be the length of the blob. Apply these rules in order.

1. `L` is more than 0 and a multiple of 4: `float32`. Every content is a `float32` blob.
2. Any other even `L`, 0 included: not a vector.
3. `L` is 1: not a vector.
4. The last byte is 5: `float16`, of `(L - 1) / 2` numbers.
5. The last byte is even: it has to be one of the tags 6, 8, 10, 12, 14, or 16. The bytes before it are the payload.
6. The last byte is odd: the byte before it has to be `00`, and the last byte minus 1 has to be one of those tags. The bytes before the `00` are the payload.
7. Anything else: not a vector.

The count of numbers is the length of the payload for `int8` and `uint8`, 8 times that for `bit`, and, for `sq8`, `sq4`, and `sq2`, 1, 2, or 4 times the length of the payload without its last 8 bytes.

A payload of `sq8`, `sq4`, or `sq2` is codes, then `low` and `high` as two `float32`. It is a vector only if all of these hold. The code of a number and the number of a code are [defined below](#codes-and-numbers).

- There is at least one byte of codes.
- `low` and `high` are finite.
- Neither is negative zero (the four bytes `00 00 00 80`).
- If `low == high`: every byte of codes is 0.
- Otherwise: `low < high`, at least one code is 0, and at least one code is `top`.
- If the range is [close](#close-ranges): every code `c` that is among the codes of the blob is the code of the number of `c`. A code from 0 to `top` that the blob does not hold is not looked at.

A column declared with `n` numbers takes a blob only if it is a vector of the column's type, has exactly the length of the table above, and holds `n` numbers. Check the count too: one and two bytes of numbers give blobs of the same length. The numbers of a `float32` or `float16` column also have to be finite. A search and the vector functions refuse a NaN or an infinity.

## float32, float16, int8, uint8, and bit

| Type | Reading | Writing |
|---|---|---|
| `float32` | each 4 bytes are one IEEE binary32 | the bytes of each number rounded to `float32`; the form itself refuses no number, and a column refuses what is not finite |
| `float16` | each 2 bytes are one IEEE binary16 | round each number to `float32`, then to binary16, each time to the nearest and on a tie to the even one; refuse the vector if a result is infinite or NaN (from 65,520 on); then the byte `05` |
| `int8` | each byte is a two's complement integer | each number has to be a whole number from -128 to 127 |
| `uint8` | each byte is an unsigned integer | each number has to be a whole number from 0 to 255 |
| `bit` | 8 numbers in each byte, 0 or 1, the first in the highest bit | each number has to be 0 or 1 |

For `int8`, `uint8`, and `bit`, nothing is rounded: check the number as it was given, before you narrow it, so that 1.000000001 is refused. Negative zero is 0.

Examples: `int8` of `[-128, 127]` is `80 7f 06`, `int8` of `[-1]` is `ff 00 07`, and `bit` of `[1,0,0,0,0,0,1,1]` is `83 00 0b`.

## binary_quantize

From 0.14.0, [`binary_quantize`](cypher.md#bits-of-a-float-vector) makes a `bit` blob of a float vector. Round each number to `float32`, to the nearest and on a tie to the even one, and refuse the vector if a result is infinite or NaN. Then the bit of a number is 1 where the `float32` value is above 0, and 0 otherwise. So 1e-46, which rounds to 0, gives the bit 0, and 1e39, which rounds to infinity, is refused. Write the bits as the `bit` type: their count has to be a multiple of 8, and at least 8. A vector blob as the input is read as its numbers first. The SQL function also refuses a vector of more than 4096 numbers.

## sq8, sq4, and sq2

Each vector has a range of its own, from `low` to `high`, and a code of `w` bits for each number: `w` is 8, 4, or 2, and `top = 2^w - 1` is 255, 15, or 3.

```pseudocode
codes                          low (float32)  high (float32)  tail
n, n / 2, or n / 4 bytes       4 bytes        4 bytes         1 or 2 bytes
```

The first number is in the highest bits of the first byte: for `sq4` the high half of the byte, for `sq2` the bits 7 and 6. Each byte is full, so there are no padding bits.

For example, `sq2` of `[0, 1, 2, 3]` is `1b 00000000 00004040 00 11`: one byte of codes `00 01 10 11`, `low` 0, `high` 3, and the tail.

### The arithmetic

The steps below say where a value is `float32` (a Java `float`) and where it is `float64` (a Java `double`). Everything else is `float64`. To get the same bytes:

- Use IEEE 754 arithmetic that rounds to the nearest and ties to even, with each operation rounded on its own. Do not fuse a multiply and an add into one operation (no `Math.fma`), and do not change the order of a sum or of the operations in a formula. Formulas are evaluated as written: `*` and `/` before `+` and `-`, and from left to right.
- `f32(x)` is `x` rounded to `float32`.
- `round(x)` is the nearest integer, a half away from zero. Where it is used, Java's `Math.round` followed by the clamp gives the same.
- `trunc(x)` drops the fraction.

### Codes and numbers

The **number of a code** `c`, a `float32`:

```pseudocode
if c == top:  high
else:         f32(low + c * ((high - low) / top))
```

`low`, `high`, and `top` are `float64` inside the formula. This is how a blob is read. The two ends read back exactly.

The **code of a number** `x` for the range from `low` to `high`:

```pseudocode
width = high - low
if width > 0:  round((x - low) / width * top), clamped to 0..top
else:          0
```

### Close ranges

A range is close when its step is not well over the gap between `float32` numbers, so that several codes can stand for one number:

```pseudocode
far = max(|low|, |high|)                  (float32)
gap = nextUp(far) - far                   (float32; infinite if far is the largest float32)
close = (high - low) / top < 2 * gap      (float64)
```

### Writing: the numbers and the whole range

Convert each number to `float32`. Refuse the vector if a result is infinite or NaN, if there are no numbers, or if `n` does not fill whole bytes. From here on, the numbers `x[0..n-1]` are these `float32` values.

`min` and `max` are the smallest and the largest of them, and a negative zero there becomes zero.

**The whole-range blob** of a list of numbers has as `low` and `high` the smallest and the largest number of that list, a negative zero made zero, and the code of each number for that range. Steps 4 and 5 below make such blobs of other lists too, by the same rule.

### sq8

An `sq8` blob is the whole-range blob. There is nothing else to it.

### sq4 and sq2

These choose a range that may have less squared error than the whole one. The squared error of two lists is the sum, in order, of `(a[i] - b[i])^2` in `float64`.

1. If every `x[i]` equals, as a number (`-0.0` equals `0.0`), the number of its code for the range `min..max`, write the whole-range blob. (This covers constant vectors, and numbers that were read back from a blob.)
2. [Search](#the-search) for a range. If the search finds none, write the whole-range blob. Else it gives `low`, `high`, and a flag `clear`.
3. Take the code of each `x[i]` for `low..high`, and for each code its number `y[i]`.
4. If the range `low..high` is not close, and the codes include both 0 and `top`: compare. If `clear` is true, or the squared error of `x` and `y` is less than that of `x` and the numbers of the whole-range blob, write the blob made of these codes, `low`, and `high`. Else write the whole-range blob.
5. Otherwise, make the whole-range blob of `y` (the range of the `y`, and the codes of the `y`), and the whole-range blob of `x`. Read both. Write the one of `y` if its squared error against `x` is less, else the one of `x`.

### The search

The search is least squares in turns: round each number to a code, then fit the range to the codes, and again. It runs on the numbers moved to `0..1`, all in `float64`:

```pseudocode
W = max - min
u[i] = (x[i] - min) / W
share = 0.02 for sq2, 0.01 for sq4
k = round((n - 1) * share)
```

If `k > 0` there is a **narrow start** `(q(k), q(n - 1 - k))`, where `q(j)` is the number that has `j` numbers before it in order, counted from 0. How `q(j)` is found depends on `n`. Else there is none. So `sq2` has a narrow start from 28 numbers on (24 has none), and `sq4` from 52 on (50 has none).

The search needs three things: `S`, the sum of the numbers; `q`; and a function `sums(a, b)` that gives, for the codes of the range `a..b`, the squared error `E`, the sum `C` of the codes, the sum `Q` of their squares, the sum `P` of the products of each code with its number, and a margin `over`. How they are computed depends on `n`.

#### Up to 64 numbers

- `v[i] = f32(u[i])`.
- `S` is the sum of the `v[i]` in order, in `float32`.
- `q(j)` is the `j`-th smallest of the `v[i]`, counted from 0.

`sums(a, b)` is in `float32`, with `a`, `b`, and `top` converted first:

```pseudocode
size = (b - a) / top
per  = size > 0 ? 1 / size : 0
four arrays of 8 sums, all 0: E, C, Q, P
for i = 0 .. n-1:
    t = (v[i] - a) * per
    t = min(t > 0 ? t : 0, top)              (a NaN becomes 0)
    c = (t + 8388608) - 8388608              (the nearest whole number, ties to even)
    o = (v[i] - a) - c * size
    lane = i mod 8
    E[lane] += o * o
    C[lane] += c
    Q[lane] += c * c
    P[lane] += c * v[i]
```

Then each of `E`, `C`, `Q`, and `P` is the sum of its 8 lanes, from lane 0 to lane 7, in `float32`. Keep the 8 lanes: one running sum rounds differently. After that, the four sums and `S` are used as `float64`, and `over = 0.001 * E + 1e-10 * n`.

#### More than 64 numbers

The numbers go into a histogram of `B` bins, where `B` is the smallest power of two that is at least `n`, but no less than 256 and no more than 1024.

- For each `i` in order: the bin is `min(trunc(u[i] * B), B - 1)`. Add 1 to its count and `u[i]` to its sum, and add `u[i] * u[i]` to one total `U`.
- `N[j]` and `T[j]`, for `j` from 0 to `B`, are the count and the sum of all numbers in the bins before bin `j`, added up bin by bin from the first.
- `S = T[B]`.
- `q(j)`: let `i` be the smallest index with `N[i] > j`. Then `q(j) = ((i - 1) + ((j - N[i-1]) + 0.5) / (N[i] - N[i-1])) / B`.

`sums(a, b)` is in `float64`. Where `trunc` gives less than 0, take 0.

```pseudocode
size = (b - a) / top
E = U;  C = Q = P = 0;  count = 0;  total = 0;  doubtful = 0
for c = 0 .. top:
    if c == top:
        end = B
    else:
        halfway = a + (c + 0.5) * size
        bin = min(trunc(halfway * B), B - 1)
        doubtful += N[bin + 1] - N[bin]
        end = min(trunc(halfway * B + 0.5), B)
    here = N[end] - count
    s = T[end] - total
    count = N[end];  total = T[end]
    value = a + c * size
    E += value * (value * here - 2 * s)
    C += c * here
    Q += c * c * here
    P += c * s
over = doubtful * size / B
```

#### The rounds

```pseudocode
least = +infinity;  best = (0, 1);  whole = not set

if sq2 and there is a narrow start:
    sums(0, 1);  least = E;  whole = E - over
    starts = [narrow start]
else:
    starts = [(0, 1), and then the narrow start if there is one]

for each (a, b) in starts:
    previous = +infinity
    repeat at most 6 times:
        sums(a, b)
        if whole is not set:  whole = E - over
        if E < least:  least = E;  best = (a, b)
        spread = Q - C * C / n
        if E >= previous * 0.999 or spread <= 0:  stop this start
        previous = E
        size = (P - C * S / n) / spread;  if not size > 0:  size = 0
        a = (S - size * C) / n
        b = a + size * top
```

`least` and `best` carry over from one start to the next, and `previous` does not. The comparison `E < least` is strict, so of two equal ranges the first one stays.

#### The result

If `best` is exactly `(0, 1)`, the search has found nothing. Else:

```pseudocode
back(z)  = f32(clamp(min + z * W, -FLT_MAX, FLT_MAX)), and -0 becomes 0
low      = back(best.a)
high     = back(best.b)
far      = f32(max(|min|, |min + W|))
gap      = nextUp(far) - far                       (float32)
rounding = 4 * gap / W * sqrt(n)
noise    = 1e-12 * n
clear    = sqrt(max(least + noise, 0)) + rounding < sqrt(max(whole - noise, 0))
```

## Reading and storing again

A vector blob whose numbers are all finite, read as numbers and written again as the same type, is the same bytes. A `float16` blob with an infinity or a NaN is read, but cannot be written again, and the bits of a NaN in a `float32` blob may not survive. The rules for [refused blobs](#which-type-a-blob-is-and-which-blobs-are-refused) make this so for `sq8`, `sq4`, and `sq2` too, also for a blob that another program made with a range of its own choice. A port that picks ranges differently can therefore store blobs that HumemDB reads exactly, but its blobs of `sq4` and `sq2` then differ from HumemDB's for the same numbers.

A conversion between types reads the numbers as `float32` and writes them as the new type, and may round again. In HumemDB's SQL, `vector16`, `vector_sq8`, `vector_sq4`, and `vector_sq2` convert a vector blob this way, and the `vector_sq` functions return a blob that already has their type as it is. All of these refuse a blob of more than 4096 numbers. `vector_int8`, `vector_uint8`, and `vector_bit` do not: they take the bytes of any blob as the numbers themselves, one number in each byte and, for bits, eight. They refuse a blob that would make more than 4096 numbers (more than 4096 bytes, or 512 for `vector_bit`). So `vector_int8` of the `float32` blob of `[1]` (`00 00 80 3f`) holds `[0, 0, -128, 63]`. To convert a vector to one of these types, write `vector_int8(vector_to_json(v))`.

## Golden vectors

[`vectors.json`](https://github.com/humemai/humemdb/blob/main/crates/humemdb-vector-form/golden/vectors.json) has four lists.

| List | Each entry | What a port checks |
|---|---|---|
| `cases` | `type`, `numbers`, `blob` in hex, `read` | writing `numbers` gives `blob`; reading `blob` gives `read`; writing `read` gives `blob` |
| `refused` | `type`, `numbers` | writing them is refused |
| `no_vectors` | `blob` in hex | the blob is not a vector |
| `binary_quantize` | `numbers`, `blob` in hex or `null` | `binary_quantize` of `numbers` gives `blob`; where it is `null`, the numbers are refused |

Read each entry of `numbers` as a `float64`. The entries of `read` are the exact `float32` values, written as `float64`. Compare them bit for bit, so that `-0.0` and `0.0` differ.

A test of the crate fails if the file differs from what HumemDB gives.
