//! A file with vector indexes of HumemDB 0.7 or older, which were tables of SQLite's `vec1` extension,
//! is refused with the fix, and stays as it is. `old-vectors/060.db` was made by
//! `old-vectors/make.py` with the released 0.6.0.

use std::path::Path;

use humemdb::Database;

#[test]
fn a_file_with_old_vector_indexes_is_refused_with_the_fix_and_not_changed() {
    let made = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/old-vectors/060.db");
    let dir = std::env::temp_dir().join(format!("humemdb-old-vectors-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("v.db");
    std::fs::copy(&made, &file).unwrap();
    for _ in 0..2 {
        let e = Database::open(&file).err().unwrap().to_string();
        for index in ["doc vectors", "note_v", "fact_v", "aged_v", "a-b", "a_2db"] {
            assert!(e.contains(&format!("DROP INDEX `{index}`")), "{index}: {e}");
        }
        assert!(e.contains("Open it with HumemDB 0.7.0"), "{e}");
        assert!(!e.contains("doc_text"), "{e}");
    }
    assert!(std::fs::read(&file).unwrap() == std::fs::read(&made).unwrap());
    std::fs::remove_dir_all(&dir).unwrap();
}
