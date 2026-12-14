| op | size | HumemDB median | p95 | sqlite3 median | p95 | ratio |
|---|---|---|---|---|---|---|
| reopen_file | 100,000 | 686.3 µs | 1.07 ms | 431.2 µs | 574.3 µs | 1.59 |
| reopen_file | 1,000,000 | 724.7 µs | 768.2 µs | 445.2 µs | 560.5 µs | 1.63 |
| insert_executemany | 1,000 | 1.24 ms | 1.28 ms | 886.0 µs | 911.6 µs | 1.40 |
| insert_executemany | 100,000 | 106.65 ms | 107.39 ms | 61.54 ms | 83.37 ms | 1.73 |
| insert_executemany | 1,000,000 | 990.02 ms | 1.24 s | 690.92 ms | 956.41 ms | 1.43 |
| alter_table | 100,000 | 481.7 µs | 789.0 µs | 373.9 µs | 1.60 ms | 1.29 |
| cypher_create_node_autocommit | 1,000 | 38.8 µs | 43.7 µs | 7.6 µs | 9.0 µs | 5.12 |
| cypher_merge_existing_autocommit | 1,000 | 115.5 µs | 125.6 µs | 9.2 µs | 13.5 µs | 12.53 |
| cypher_return_nodes | 100,000 | 110.56 ms | 123.70 ms | 58.05 ms | 58.91 ms | 1.90 |
| cypher_traverse_2hop_count | 1,000 | 27.8 µs | 29.5 µs | 10.6 µs | 11.8 µs | 2.61 |
| cypher_traverse_2hop_count | 100,000 | 31.8 µs | 34.5 µs | 18.0 µs | 22.4 µs | 1.76 |
| cypher_create_node_in_txn | 1,000 | 25.3 µs | 27.9 µs | 1.2 µs | 1.5 µs | 20.82 |
| cypher_match_set_autocommit | 100,000 | 85.6 µs | 94.5 µs | 9.1 µs | 14.6 µs | 9.45 |
| cypher_delete_node_autocommit | 100,000 | 365.8 µs | 429.1 µs | 7.2 µs | 8.2 µs | 50.49 |
| cypher_novel_text_each_call | 100,000 | 111.5 µs | 119.8 µs | 8.3 µs | 9.5 µs | 13.51 |
| cypher_unwind_create_10k | 10,000 | 133.60 ms | 134.84 ms | 6.53 ms | 6.84 ms | 20.47 |
| cypher_merge_text_key | 1,000 | 122.4 µs | 133.0 µs | 8.6 µs | 11.6 µs | 14.31 |
| cypher_set_text_key | 1,000 | 79.3 µs | 83.9 µs | 4.1 µs | 4.5 µs | 19.29 |
| cypher_merge_text_key | 100,000 | 128.8 µs | 146.8 µs | 10.8 µs | 14.2 µs | 11.88 |
| cypher_set_text_key | 100,000 | 87.5 µs | 114.6 µs | 7.1 µs | 8.2 µs | 12.36 |
| cypher_set_schema_tables | 10 | 112.9 µs | 126.6 µs | 8.1 µs | 10.8 µs | 13.99 |
| cypher_create_schema_tables | 10 | 46.5 µs | 52.8 µs | 7.8 µs | 10.6 µs | 5.98 |
| cypher_set_schema_tables | 100 | 307.0 µs | 330.7 µs | 8.2 µs | 10.9 µs | 37.27 |
| cypher_create_schema_tables | 100 | 93.6 µs | 104.0 µs | 7.8 µs | 11.1 µs | 11.97 |
| cypher_set_schema_tables | 1,000 | 2.93 ms | 3.01 ms | 7.5 µs | 8.4 µs | 391.03 |
| cypher_create_schema_tables | 1,000 | 9.46 ms | 9.85 ms | 7.1 µs | 8.0 µs | 1323.05 |
| vector_build_index | 1,000 | 35.69 ms | 38.51 ms | 10.99 ms | 19.53 ms | 3.25 |
| vector_build_index | 20,000 | 460.38 ms | 468.67 ms | 319.76 ms | 337.56 ms | 1.44 |
| vector_search_top10 | 100,000 | 142.00 ms | 166.37 ms | 84.28 ms | 85.29 ms | 1.68 |
| vector_search_top10_numpy_query | 100,000 | 134.20 ms | 166.43 ms | 88.97 ms | 92.54 ms | 1.51 |

| case | HumemDB reads/s | HumemDB writes/s | sqlite3 reads/s | sqlite3 writes/s |
|---|---|---|---|---|
| concurrent_4readers | 120723 | 0 | 35175 | 0 |
| concurrent_4readers_1writer | 104447 | 13082 | 31286 | 1340 |
| concurrent_8readers | 112220 | 0 | 21623 | 0 |
| concurrent_8readers_1writer | 101443 | 8182 | 21637 | 351 |
