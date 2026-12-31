//! A file arrives in full before it takes its place in the line of writes. Both passes of the
//! importer read the same private file, and no path comes from the caller.

use std::fs::File;
use std::sync::Arc;
use std::time::Instant;

use axum::body::{Body, HttpBody};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use http_body_util::{BodyExt, LengthLimitError, Limited};
use humemdb::{ImportArgs, ImportOptions};
use serde_json::json;
use tokio::io::AsyncWriteExt;

use crate::api::{Failure, Server, access, json_response};
use crate::auth::Access;
use crate::{ArrowRows, ipc::Ipc};

pub(crate) async fn import(
    State(server): State<Arc<Server>>,
    request: Request,
) -> Result<Response, Failure> {
    if access(&request)? == Access::Read {
        return Err(Failure::read_token().unread());
    }
    let options = options(request.uri().query().unwrap_or_default());
    // Bound the space taken by files in transit and those waiting for the writer together.
    let upload = server.uploads.clone().try_acquire_owned().map_err(|_| {
        Failure::new("busy", "too many imports in progress; nothing was written")
            .fix("send it again")
            .unread()
    })?;
    let start = Instant::now();
    let (arrow, options, file) = tokio::time::timeout(
        server.limits.time,
        receive(request.into_body(), server.request_limit, options),
    )
    .await
    .map_err(|_| Failure::new("timeout", "the upload took too long; nothing was written"))
    .and_then(|received| received)
    .map_err(Failure::unread)?;
    let limits = server.limits.after(start);
    let result = server
        .write(move |s| {
            let _upload = upload;
            let _limits = limits.enter();
            if arrow {
                s.db.transaction(|tx| {
                    tx.poll_progress()?;
                    let reader = Ipc::new(file, tx)
                        .map_err(|e| humemdb::Error::Data(e.to_string().into()))?;
                    let mut rows = ArrowRows::new(reader)
                        .map_err(|e| humemdb::Error::Misuse(e.into()))?
                        .with_row_limit(32 << 20);
                    tx.import_rows(&mut rows, &options)
                })
            } else {
                s.db.import_upload(&file, &options)
            }
            .map_err(|e| s.failure(&e))
        })
        .await?;
    Ok(json_response(
        StatusCode::OK,
        &json!({
            "name": result.name,
            "rows": result.rows,
            "created": result.created,
            "skipped": result.skipped,
            "columns": result.columns,
            "statement": result.statement,
        }),
    ))
}

fn options(query: &str) -> Result<(bool, ImportOptions), Failure> {
    // Form decoding replaces invalid UTF-8. Never import under a different label.
    percent_encoding::percent_decode_str(query)
        .decode_utf8()
        .map_err(|_| Failure::invalid("import options must be UTF-8"))?;
    let mut args: ImportArgs = serde_urlencoded::from_str(query)
        .map_err(|e| Failure::invalid(format!("the import options: {e}")))?;
    let arrow = args.format.as_deref() == Some("arrow");
    if arrow {
        args.format = None;
    }
    let options = args.options().map_err(|e| Failure::new("misuse", e))?;
    if !arrow && options.format.is_none() {
        return Err(Failure::invalid(
            "an import needs format=csv, jsonl, json, or arrow",
        ));
    }
    Ok((arrow, options))
}

async fn receive(
    body: Body,
    limit: usize,
    options: Result<(bool, ImportOptions), Failure>,
) -> Result<(bool, ImportOptions, File), Failure> {
    let too_large = || Failure::new("too_large", format!("a request is at most {limit} bytes"));
    if body.size_hint().lower() > limit as u64 {
        return Err(too_large());
    }
    let mut body = Limited::new(body, limit);
    let failed = |e: axum::BoxError| {
        if e.is::<LengthLimitError>() {
            too_large()
        } else {
            Failure::invalid("the upload did not arrive whole")
        }
    };
    let (arrow, options) = match options {
        Ok(options) => options,
        Err(error) => {
            // Closing with unread bytes can reset the connection before the client sees the
            // option error. Discard the body under the same limits, without staging a file.
            while body.frame().await.transpose().map_err(failed)?.is_some() {}
            return Err(error);
        }
    };
    let io = || {
        Failure::new("io", "cannot keep the upload on the server")
            .fix("check free space and write access in the server's temporary directory")
    };
    let file = tokio::task::spawn_blocking(tempfile::tempfile)
        .await
        .map_err(|_| io())?
        .map_err(|_| io())?;
    let mut file = tokio::fs::File::from_std(file);
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(failed)?;
        if let Ok(bytes) = frame.into_data() {
            file.write_all(&bytes).await.map_err(|_| io())?;
        }
    }
    file.flush().await.map_err(|_| io())?;
    Ok((arrow, options, file.into_std().await))
}
