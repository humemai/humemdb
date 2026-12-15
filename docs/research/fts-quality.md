# FTS5 keyword ranking quality: which default tokenizer

Research note, 2026-12-15, for [#615](https://github.com/humemai/humemdb/issues/615). **Recommendation only**: this note changes no product default. It is untimed: no latency figure is reported or implied.

## Question

`CREATE FULLTEXT INDEX` makes an FTS5 table with the `unicode61` tokenizer (no stemming, no stop words). Does `porter unicode61` rank better, and does `remove_diacritics 2` matter?

## Answer

The stemmed arms rank at least as well as `unicode61` on every dataset, on both measures. `remove_diacritics 2` gives the same figures as plain `porter unicode61` on all five sets. I recommend `porter unicode61` as the default tokenizer of `CREATE FULLTEXT INDEX`, with `trigram` kept for the `cjk` analyzer, and mapping the English analyzer names of `OPTIONS` to it. `remove_diacritics 2` is not worth a separate default on this evidence (these sets are English with few accented letters, so it cannot be judged here); `unicode61` already removes diacritics at its default level.

## Result

| dataset | passages | queries | unicode61 (today) | porter | porter, remove_diacritics 2 | Pyserini BM25 flat (context) |
|---|---|---|---|---|---|---|
| scifact | 5183 | 300 | 0.668 / 0.886 | 0.682 / 0.925 | 0.682 / 0.925 | 0.679 / 0.925 |
| nfcorpus | 3633 | 323 | 0.307 / 0.233 | 0.322 / 0.247 | 0.322 / 0.247 | 0.322 / 0.246 |
| arguana | 8674 | 1406 | 0.351 / 0.958 | 0.360 / 0.960 | 0.360 / 0.960 | 0.397 / 0.932 |
| scidocs | 25657 | 1000 | 0.151 / 0.349 | 0.155 / 0.359 | 0.155 / 0.359 | 0.149 / 0.348 |
| fiqa | 57638 | 648 | 0.234 / 0.517 | 0.248 / 0.555 | 0.248 / 0.555 | 0.236 / 0.539 |
| mean | | | 0.342 / 0.589 | 0.354 / 0.609 | 0.354 / 0.609 | 0.357 / 0.598 |

Setup: SQLite 3.54.1 bundled in HumemDB 0.3.0, reached through its Python binding with raw SQL. BEIR 2.2.0 zips, md5 equal to the BEIR README, test queries of `qrels/test.tsv`, no stop words. Title and text form one column (Pyserini's flat layout). The query is the BEIR text cut into word tokens, each double-quoted and joined by `OR`. Scoring is `trec_eval`-equivalent (the functions of `humemai/mmdbbench` `experiments/tools/check_bm25_anchors.py`); `pytrec_eval` gave the same two figures on the SciFact `porter` run file. The Pyserini column is its published BM25 flat figure (nDCG@10 / recall@100), context only, read by script from the pinned Pyserini page. Script, pins and generated files: [`experiments/fts-quality/`](experiments/fts-quality/).

## Limits

- **k1 and b.** FTS5 does not expose them: `bm25()` and the `rank` option take only column weights, so k1 is 1.2 and b is 0.75 and the k1 0.9 / b 0.4 arm of the issue could not be run.
- **ArguAna.** Its queries are documents of the corpus, and BEIR's evaluator drops the document that has the query's own id from the ranking; `trec_eval` as run here does not. Removing it (from the saved run files, by `fts_quality.py selfcheck`) changes the nDCG@10:

| arm | nDCG@10 / recall@100 as scored | with the query's own id removed |
|---|---|---|
| unicode61 | 0.351 / 0.958 | 0.472 / 0.958 |
| porter | 0.360 / 0.960 | 0.487 / 0.960 |
| porter-rd2 | 0.360 / 0.960 | 0.487 / 0.960 |

  The order of the arms is the same either way.
- **Not covered.** Stop words, a different OR/AND query form, hybrid keyword plus vector quality, and non-English text.
