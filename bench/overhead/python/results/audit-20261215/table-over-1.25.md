| op | size | HumemDB median | p95 | sqlite3 median | p95 | ratio |
|---|---|---|---|---|---|---|
| reopen_file | 100,000 | 686.3 µs | 1.07 ms | 431.2 µs | 574.3 µs | 1.59 |
| reopen_file | 1,000,000 | 724.7 µs | 768.2 µs | 445.2 µs | 560.5 µs | 1.63 |
| insert_executemany | 1,000 | 1.24 ms | 1.28 ms | 886.0 µs | 911.6 µs | 1.40 |
| insert_executemany | 100,000 | 106.65 ms | 107.39 ms | 61.54 ms | 83.37 ms | 1.73 |
| insert_executemany | 1,000,000 | 990.02 ms | 1.24 s | 690.92 ms | 956.41 ms | 1.43 |
| alter_table | 100,000 | 481.7 µs | 789.0 µs | 373.9 µs | 1.60 ms | 1.29 |
| cypher_create_node_autocommit | 1,000 | 40.6 µs | 46.6 µs | 8.6 µs | 11.8 µs | 4.73 |
| cypher_merge_existing_autocommit | 1,000 | 126.0 µs | 151.4 µs | 10.1 µs | 15.3 µs | 12.53 |
| cypher_traverse_2hop_count | 1,000 | 28.4 µs | 41.4 µs | 11.1 µs | 17.5 µs | 2.55 |
| cypher_traverse_2hop_count | 100,000 | 32.0 µs | 34.8 µs | 18.9 µs | 22.9 µs | 1.69 |
| cypher_create_node_in_txn | 1,000 | 25.2 µs | 28.9 µs | 1.2 µs | 1.5 µs | 20.93 |
| cypher_match_set_autocommit | 100,000 | 90.5 µs | 166.0 µs | 12.3 µs | 23.6 µs | 7.39 |
| cypher_delete_node_autocommit | 100,000 | 368.1 µs | 438.9 µs | 7.8 µs | 11.8 µs | 47.38 |
| cypher_novel_text_each_call | 100,000 | 113.2 µs | 144.7 µs | 8.2 µs | 12.8 µs | 13.80 |
| cypher_unwind_create_10k | 10,000 | 137.19 ms | 139.08 ms | 7.54 ms | 7.72 ms | 18.20 |
| cypher_merge_text_key | 1,000 | 199.5 µs | 225.6 µs | 8.8 µs | 12.0 µs | 22.57 |
| cypher_set_text_key | 1,000 | 80.7 µs | 87.1 µs | 4.2 µs | 4.7 µs | 19.35 |
| cypher_merge_text_key | 100,000 | 214.8 µs | 231.1 µs | 16.3 µs | 21.4 µs | 13.21 |
| cypher_set_text_key | 100,000 | 91.8 µs | 161.6 µs | 7.0 µs | 8.3 µs | 13.03 |
| cypher_set_schema_tables | 10 | 111.7 µs | 122.7 µs | 8.2 µs | 11.7 µs | 13.69 |
| cypher_create_schema_tables | 10 | 47.0 µs | 52.3 µs | 8.1 µs | 11.1 µs | 5.80 |
| cypher_set_schema_tables | 100 | 330.3 µs | 515.4 µs | 8.1 µs | 11.3 µs | 40.79 |
| cypher_create_schema_tables | 100 | 95.5 µs | 156.1 µs | 12.3 µs | 15.8 µs | 7.74 |
| cypher_set_schema_tables | 1,000 | 2.98 ms | 3.10 ms | 7.4 µs | 8.4 µs | 403.60 |
| cypher_create_schema_tables | 1,000 | 9.56 ms | 10.07 ms | 7.0 µs | 8.8 µs | 1360.01 |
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
