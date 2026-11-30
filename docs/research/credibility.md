# How far the sources of the 2026-11-30 research can be trusted

## Flag rules

These rules were written on 2026-11-30 and committed before any figure about any source was collected. The same rules apply to the matching check in `humemai/tiervec`. All ages are counted from 2026-11-30.

### Projects

| Flag | Raised when | Kind |
| --- | --- | --- |
| `archived` | the host marks the repository archived or read-only | hard |
| `dormant` | the last commit on the default branch is more than 365 days old | hard |
| `no-licence` | neither the host nor the registry names a licence, and no licence file is found | hard |
| `quiet` | the last commit is 181 to 365 days old | soft |
| `young` | the repository or its first registry release is less than 365 days old | soft |
| `old-release` | the last release is more than 365 days old, or there is no release at all | soft |
| `one-person` | fewer than 3 people have 5 or more commits, or the top person has 80% or more of the commits by people | soft |
| `little-use` | every readable registry count is under 1,000 downloads a month (crates.io: under 3,000 in 90 days) and no registry shows 10 or more dependent packages | soft |
| `backlog` | 50 or more issues are open, and more are open than closed | soft |
| `closed-source` | there is no public source to read | soft |
| `licence-terms` | the licence is not a permissive open source one (copyleft, source-available, custom) | note, matters only when a plan would depend on the project |

The grade is `weak` with any hard flag or three or more soft flags, `caution` with one or two soft flags, and `no flag` otherwise.

Stars are recorded and never raise or clear a flag. A value that cannot be read is `not measured`, which is neither a flag nor a pass. Download counts include CI and mirrors, so a high count clears nothing else. Bots and AI assistant accounts are not counted as people. Contributor counts are the host's contributor list, which counts only commits linked to an account.

### Papers

| Flag | Raised when |
| --- | --- |
| `retracted` | OpenAlex or the venue marks the paper retracted |
| `preprint` | no peer-reviewed venue is found in DBLP, OpenAlex, Semantic Scholar, the arXiv record, or the venue's own page |
| `light-review` | the venue is a workshop, demonstration, poster, or short paper track |
| `no-code` | no public code link is found in the paper's record or page, or by one search for the title |
| `few-citations` | published before 2025, with fewer than 5 citations for each full year since publication |
| `too-new` | published in 2025 or 2026, so a citation count says little |
| `not-reproduced` | the search finds no independent reproduction or re-measurement |

An independent reproduction is a work with no author in common that re-implements or re-measures the method and reports its own figures. A citation that repeats the original figure does not count.

| Grade | Rule |
| --- | --- |
| `unusable` | retracted |
| `weak` | preprint and not reproduced |
| `caution` | preprint that was reproduced, or reviewed and not reproduced with any of `light-review`, `no-code`, `few-citations`, `too-new` |
| `solid` | reviewed, and either reproduced or carrying none of those four flags |

`not-reproduced` is recorded on every paper. It does not lower the grade of a reviewed, cited paper with code, but every figure taken from such a paper is still the authors' own figure.

### Other web sources

| Source | Flag | What it can support |
| --- | --- | --- |
| official documentation or specification | none | what the thing does, not how well it does it |
| a figure in a vendor's or project's own README, blog, or documentation | `own-claim` | that the figure was claimed |
| a third-party blog, personal page, or forum answer | `single-voice` | that one person met or said a thing, not how common it is |
| issues or threads quoted as user demand | `single-voice` unless several unrelated people say it | that the need exists, not its size |

### When a flag touches a conclusion

A conclusion rests on a source when taking the source away would change or remove the conclusion. Four kinds of use are told apart.

| Use | What the plan takes from the source | Listed when the source is |
| --- | --- | --- |
| `depend` | code that would be linked, shipped, or run | anything but `no flag` or `solid` |
| `figure` | a number | `weak` or `unusable`, or the number is an `own-claim` |
| `design` | an idea that the project will test itself | `weak` or `unusable` |
| `absence` | "nothing does this" | always, because it rests on the search and not on one source |

A research note is corrected only where a flag changes what a reader should conclude, or where the collected data contradicts the note. Every such change is marked "(changed 2026-11-30, credibility check)".
