    fn _fixture_direct(&self, py: Python<'_>, file: String, width: i32) -> PyResult<ImportResult> {
        let options = humemdb::ImportArgs {
            table: Some("items".to_owned()),
            documents: None,
            node: None,
            relationship: None,
            key: Some("id".to_owned()),
            source: None,
            target: None,
            source_key: None,
            target_key: None,
            format: None,
            on_conflict: Some("fail".to_owned()),
        }
        .options()
        .map_err(ProgrammingError::new_err)?;
        self.check_fork()?;
        self.run(py, |t| {
            let mut rows = direct::Direct::open(&file, width)?;
            match t {
                Target::Tx(tx) => {
                    let _importing = Importing::of(self);
                    tx.import_rows(&mut rows, &options)
                }
                Target::Db(db) => db.import_rows(&mut rows, &options),
            }
        })
        .map(ImportResult)
    }
