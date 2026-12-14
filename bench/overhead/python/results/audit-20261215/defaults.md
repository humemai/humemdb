| setting | HumemDB (file) | SQLite default (stdlib sqlite3 3.50.4) |
|---|---|---|
| journal_mode | wal | delete |
| synchronous | 1 | 2 |
| cache_size | -32768 | -2000 |
| mmap_size | 0 | 0 |
| busy_timeout | 5000 | 5000 |
| wal_autocheckpoint | 1000 | 1000 |
| journal_size_limit | 67108864 |  |
| page_size | 4096 | 4096 |
| temp_store | 0 | 0 |
| foreign_keys | 1 | 0 |
| recursive_triggers | 1 |  |
| SQLite library | 3.54.1 | 3.50.4 |
