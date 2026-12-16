// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use crate::api::components::CLIENT_IP_HEADER;
use crate::api::http::{check_and_get_force_sync, sync_entry, Components, HttpError};
use crate::auth::policy::WriteAccessPolicy;
use axum::body::{Body, BodyDataStream};
use axum::extract::{Path, State};
use axum::response::IntoResponse;
use axum_extra::headers::{Expect, Header, HeaderMap};
use bytes::Bytes;
use futures_util::StreamExt;

use crate::api::http::entry::common::{err_to_batched_header, parse_content_length_from_header};
use crate::api::http::utils::{read_batch_chunk, write_batch_chunk};
use crate::api::http::StateKeeper;
use crate::api::limits::limit_scope_from_client_ip;
use crate::replication::{Transaction, TransactionNotification};
use crate::storage::entry::RecordDrainer;
use log::debug;
use reduct_base::batch::{parse_batched_header, sort_headers_by_time, RecordHeader};
use reduct_base::error::ReductError;
use reduct_base::io::{RecordMeta, WriteRecord};
use reduct_base::{internal_server_error, unprocessable_entity};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

struct WriteContext {
    time: u64,
    header: RecordHeader,
    writer: Box<dyn WriteRecord + Sync + Send>,
}

type ErrorMap = BTreeMap<u64, ReductError>;

// POST /:bucket/:entry/batch
pub(super) async fn write_batched_records(
    State(keeper): State<Arc<StateKeeper>>,
    headers: HeaderMap,
    Path(path): Path<HashMap<String, String>>,
    body: Body,
) -> Result<impl IntoResponse, HttpError> {
    let bucket = path.get("bucket_name").unwrap();
    let components = keeper
        .get_with_permissions(&headers.clone(), WriteAccessPolicy { bucket })
        .await?;

    let force_sync = check_and_get_force_sync(&headers);
    let entry_name = path.get("entry_name").unwrap().clone();
    let record_headers: Vec<_> = sort_headers_by_time(&headers)?;
    let mut stream = body.into_data_stream();

    let process_stream = async {
        let mut timed_headers: Vec<(u64, RecordHeader)> = Vec::new();
        for (time, v) in record_headers {
            let header = match v.to_str() {
                Ok(raw_header) => parse_batched_header(raw_header)?,
                Err(err) => {
                    return Err(unprocessable_entity!("Malformed header received: {}", err));
                }
            };

            timed_headers.push((time, header));
        }

        let content_length = check_and_get_content_length(&headers, &timed_headers)?;
        let scope = limit_scope_from_client_ip(
            headers
                .get(CLIENT_IP_HEADER)
                .and_then(|value| value.to_str().ok()),
        );
        components
            .limits
            .check_ingress_for(scope, content_length)
            .await?;
        let (rx_writer, spawn_handler) =
            spawn_getting_writers(&components, &bucket, &entry_name, timed_headers).await?;
        receive_body_and_write_records(
            bucket,
            entry_name.clone(),
            components.clone(),
            content_length as i64,
            &mut stream,
            rx_writer,
        )
        .await?;

        Ok(spawn_handler
            .await
            .map_err(|e| internal_server_error!("Failed to complete write operation: {}", e))?)
    };

    match process_stream.await {
        Ok(error_map) => {
            let mut headers = HeaderMap::new();
            error_map.iter().for_each(|(time, err)| {
                err_to_batched_header(&mut headers, *time, err);
            });

            if force_sync {
                sync_entry(components.clone(), &bucket, &entry_name).await?;
            }

            Ok(headers.into())
        }

        Err(err) => {
            if !headers.contains_key(Expect::name()) {
                debug!("draining the stream");
                while let Some(_) = stream.next().await {}
            }
            Err::<HeaderMap, HttpError>(err.into())
        }
    }
}

async fn notify_replication_write(
    components: &Arc<Components>,
    bucket: &str,
    entry_name: &str,
    ctx: &WriteContext,
) -> Result<(), ReductError> {
    components
        .replication_repo
        .read()
        .await?
        .notify(TransactionNotification {
            bucket: bucket.to_string(),
            entry: entry_name.to_string(),
            meta: RecordMeta::builder()
                .timestamp(ctx.time)
                .labels(ctx.header.labels.clone())
                .build(),
            event: Transaction::WriteRecord(ctx.time),
        })
        .await?;
    Ok(())
}

async fn receive_body_and_write_records(
    bucket: &String,
    entry_name: String,
    components: Arc<Components>,
    mut total_content_len: i64,
    stream: &mut BodyDataStream,
    mut rx_writer: Receiver<WriteContext>,
) -> Result<(), ReductError> {
    let mut chunk = Bytes::new();
    let io_timeout = components.cfg.io_conf.operation_timeout;

    while let Some(mut ctx) = rx_writer.recv().await {
        let mut written = 0;

        let mut next_chunk = if chunk.is_empty() {
            read_batch_chunk(stream, &mut total_content_len, io_timeout).await
        } else {
            Ok(chunk)
        };

        loop {
            match write_batch_chunk(
                ctx.writer.as_mut(),
                next_chunk,
                &mut written,
                ctx.header.content_length.clone(),
                io_timeout,
            )
            .await
            {
                Ok(None) => {
                    // chunk is written but record is not finished yet
                    next_chunk = read_batch_chunk(stream, &mut total_content_len, io_timeout).await;
                    continue;
                }
                Ok(Some(rest)) => {
                    // finish writing the current record and start a new one
                    ctx.writer.send_timeout(Ok(None), io_timeout).await?;

                    notify_replication_write(&components, bucket, &entry_name, &ctx).await?;
                    chunk = rest;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
    }

    Ok(())
}

async fn spawn_getting_writers(
    components: &Arc<Components>,
    bucket_name: &str,
    entry_name: &str,
    timed_headers: Vec<(u64, RecordHeader)>,
) -> Result<(Receiver<WriteContext>, JoinHandle<ErrorMap>), ReductError> {
    let (tx_writer, rx_writer) = tokio::sync::mpsc::channel(64);

    let storage = Arc::clone(&components.storage);
    let bucket_name = bucket_name.to_string();
    let entry_name = entry_name.to_string();
    let spawn_handler = tokio::spawn(async move {
        let mut error_map = BTreeMap::new();

        for (time, header) in timed_headers.into_iter() {
            let writer = start_writing(
                &entry_name,
                &bucket_name,
                storage.clone(),
                time,
                &header,
                &mut error_map,
            )
            .await;

            tx_writer
                .send(WriteContext {
                    time,
                    header,
                    writer,
                })
                .await
                .map_err(|err| {
                    debug!(
                        "Failed to send the writer for {}/{}/{}: {}",
                        bucket_name, entry_name, time, err
                    )
                })
                .unwrap_or(());
        }
        error_map
    });

    Ok((rx_writer, spawn_handler))
}

fn check_and_get_content_length(
    headers: &HeaderMap,
    timed_headers: &Vec<(u64, RecordHeader)>,
) -> Result<u64, ReductError> {
    let total_content_length: u64 = timed_headers
        .iter()
        .map(|(_, header)| header.content_length)
        .sum();

    // A body sent with Content-Encoding arrives without a content-length
    // header (the decompression layer consumes it); the sum of the record
    // lengths defines the expected payload size then.
    if headers.contains_key("content-length") || headers.contains_key("x-reduct-content-length") {
        let header_content_length = parse_content_length_from_header(headers)?;
        if total_content_length != header_content_length {
            return Err(unprocessable_entity!(
                "content-length header does not match the sum of the content-lengths in the headers",
            )
            .into());
        }
    }

    Ok(total_content_length)
}

async fn start_writing(
    entry_name: &str,
    bucket_name: &str,
    storage: Arc<crate::storage::engine::StorageEngine>,
    time: u64,
    record_header: &RecordHeader,
    error_map: &mut BTreeMap<u64, ReductError>,
) -> Box<dyn WriteRecord + Sync + Send> {
    let get_writer = async {
        storage
            .begin_write(
                bucket_name,
                entry_name,
                time,
                record_header.content_length,
                record_header.content_type.clone(),
                record_header.labels.clone(),
            )
            .await
    };

    match get_writer.await {
        Ok(writer) => writer,
        Err(err) => {
            error_map.insert(time, err);
            // drain the stream
            Box::new(RecordDrainer::new())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::http::entry::write_batched::write_batched_records;
    use crate::api::http::tests::{headers, ingress_limited_keeper, keeper, path_to_entry_1};
    use axum_extra::headers::HeaderValue;
    use futures_util::stream;
    use reduct_base::bad_request;
    use reduct_base::error::ErrorCode;
    use reduct_base::io::ReadRecord;
    use reduct_base::msg::replication_api::ReplicationMode;
    use rstest::{fixture, rstest};
    use std::time::Duration;
    use tokio::time::sleep;

    #[rstest]
    #[tokio::test]
    async fn test_write_record_bad_timestamp(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
        #[future] body_stream: Body,
    ) {
        headers.insert("content-length", "10".parse().unwrap());
        headers.insert("x-reduct-time-yyy", "10".parse().unwrap());

        let err = write_batched_records(
            State(keeper.await),
            headers,
            path_to_entry_1,
            body_stream.await,
        )
        .await
        .err()
        .unwrap();

        assert_eq!(
            err,
            HttpError::new(
                ErrorCode::UnprocessableEntity,
                "Invalid header 'x-reduct-time-yyy': must be an unix timestamp in microseconds",
            )
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_invalid_header(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
        #[future] body_stream: Body,
    ) {
        headers.insert("content-length", "10".parse().unwrap());
        headers.insert("x-reduct-time-1", "".parse().unwrap());

        let err = write_batched_records(
            State(keeper.await),
            headers,
            path_to_entry_1,
            body_stream.await,
        )
        .await
        .err()
        .unwrap();

        assert_eq!(
            err,
            HttpError::new(ErrorCode::UnprocessableEntity, "Invalid batched header")
        );
    }

    #[rstest]
    #[case::absent(None, false)]
    #[case::disabled(Some("false"), false)]
    #[case::enabled(Some("true"), true)]
    #[case::invalid(Some("invalid"), false)]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_write_batched_records(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
        #[future] body_stream: Body,
        #[case] sync_header: Option<&str>,
        #[case] force_sync: bool,
    ) {
        let keeper = keeper.await;
        let components = keeper.get_anonymous().await.unwrap();
        components
            .replication_repo
            .write()
            .await
            .unwrap()
            .set_mode("api-test", ReplicationMode::Paused)
            .await
            .unwrap();
        headers.insert("content-length", "48".parse().unwrap());
        if let Some(value) = sync_header {
            headers.insert("x-reduct-sync-write", value.parse().unwrap());
        }
        headers.insert("x-reduct-time-1", "10,text/plain,a=b".parse().unwrap());
        headers.insert(
            "x-reduct-time-2",
            "20,text/plain,c=\"d,f\"".parse().unwrap(),
        );
        headers.insert("x-reduct-time-10", "18,text/plain".parse().unwrap());

        let stream = body_stream.await;

        write_batched_records(State(Arc::clone(&keeper)), headers, path_to_entry_1, stream)
            .await
            .unwrap();

        let bucket = components
            .storage
            .get_bucket("bucket-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();

        let entry = bucket
            .get_entry("entry-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();
        for (timestamp, content) in [
            (1, b"1234567890".as_slice()),
            (2, b"abcdef1234567890abcd".as_slice()),
            (10, b"ef1234567890abcdef".as_slice()),
        ] {
            if force_sync {
                crate::api::http::tests::assert_record_persisted(
                    entry.path(),
                    0,
                    timestamp,
                    content,
                );
            } else {
                crate::api::http::tests::assert_record_not_persisted(entry.path(), 0, timestamp);
            }
        }

        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(1)
                .await
                .unwrap();
            assert_eq!(&reader.meta().labels()["a"], "b");
            assert_eq!(reader.meta().content_type(), "text/plain");
            assert_eq!(reader.meta().content_length(), 10);
            assert_eq!(reader.read_chunk().unwrap(), Ok(Bytes::from("1234567890")));
        }
        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(2)
                .await
                .unwrap();
            assert_eq!(&reader.meta().labels()["c"], "d,f");
            assert_eq!(reader.meta().content_type(), "text/plain");
            assert_eq!(reader.meta().content_length(), 20);
            assert_eq!(
                reader.read_chunk().unwrap(),
                Ok(Bytes::from("abcdef1234567890abcd"))
            );
        }
        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(10)
                .await
                .unwrap();
            assert!(reader.meta().labels().is_empty());
            assert_eq!(reader.meta().content_type(), "text/plain");
            assert_eq!(reader.meta().content_length(), 18);
            assert_eq!(
                reader.read_chunk().unwrap(),
                Ok(Bytes::from("ef1234567890abcdef"))
            );
        }

        let mut pending_records = 0;
        for _ in 0..20 {
            pending_records = components
                .replication_repo
                .read()
                .await
                .unwrap()
                .get_info("api-test")
                .await
                .unwrap()
                .info
                .pending_records;
            if pending_records == 3 {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(pending_records, 3);
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_records_with_empty_bodies(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        let keeper = keeper.await;
        let components = keeper.get_anonymous().await.unwrap();
        headers.insert("content-length", "0".parse().unwrap());
        headers.insert("x-reduct-time-1", "0,,a=b".parse().unwrap());
        headers.insert("x-reduct-time-2", "0,,a=d".parse().unwrap());

        let stream = Body::empty();

        write_batched_records(State(Arc::clone(&keeper)), headers, path_to_entry_1, stream)
            .await
            .unwrap();

        let bucket = components
            .storage
            .get_bucket("bucket-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();

        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(1)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 0);
            assert_eq!(reader.read_chunk(), None);
        }
        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(2)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 0);
            assert_eq!(reader.read_chunk(), None);
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_records_complex(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        let keeper = keeper.await;
        let components = keeper.get_anonymous().await.unwrap();
        headers.insert("content-length", "1000000".parse().unwrap());
        headers.insert("x-reduct-time-1", "500000,text/plain,a=b".parse().unwrap());
        headers.insert("x-reduct-time-2", "0,text/plain,a=c".parse().unwrap());
        headers.insert("x-reduct-time-3", "500000,text/plain,a=c".parse().unwrap());
        headers.insert("x-reduct-time-4", "0,text/plain,a=c".parse().unwrap());

        // the body will be split into 3 parts: 600000, 300000, 100000
        let stream = Body::from_stream(stream::iter(vec![
            Ok::<Bytes, ReductError>(Bytes::from(vec![0; 600000])),
            Ok(Bytes::from(vec![0; 300000])),
            Ok(Bytes::from(vec![0; 100000])),
        ]));

        write_batched_records(State(Arc::clone(&keeper)), headers, path_to_entry_1, stream)
            .await
            .unwrap();

        let bucket = components
            .storage
            .get_bucket("bucket-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();

        {
            let reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(1)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 500000);
        }
        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(2)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 0);
            assert_eq!(reader.read_chunk(), None);
        }
        {
            let reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(3)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 500000);
        }
        {
            let mut reader = bucket
                .get_entry("entry-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_read(4)
                .await
                .unwrap();
            assert_eq!(reader.meta().content_length(), 0);
            assert_eq!(reader.read_chunk(), None);
        }
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_write_batched_records_error(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
        #[future] body_stream: Body,
    ) {
        let keeper = keeper.await;
        let components = keeper.get_anonymous().await.unwrap();
        {
            let mut writer = components
                .storage
                .get_bucket("bucket-1")
                .await
                .unwrap()
                .upgrade_and_unwrap()
                .begin_write("entry-1", 2, 20, "text/plain".to_string(), HashMap::new())
                .await
                .unwrap();
            writer
                .send(Ok(Some(Bytes::from(vec![0; 20]))))
                .await
                .unwrap();
            writer.send(Ok(None)).await.unwrap();
        }

        headers.insert("content-length", "48".parse().unwrap());
        headers.insert("x-reduct-time-1", "10,".parse().unwrap());
        headers.insert("x-reduct-time-2", "20,".parse().unwrap());
        headers.insert("x-reduct-time-3", "18,".parse().unwrap());

        let stream = body_stream.await;

        let resp =
            write_batched_records(State(Arc::clone(&keeper)), headers, path_to_entry_1, stream)
                .await
                .unwrap()
                .into_response();

        let headers = resp.headers();
        assert_eq!(headers.len(), 1);
        assert_eq!(
            headers.get("x-reduct-error-2").unwrap(),
            &HeaderValue::from_static("409,A record with timestamp 2 already exists")
        );

        let bucket = components
            .storage
            .get_bucket("bucket-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();
        {
            let mut reader = bucket.begin_read("entry-1", 1).await.unwrap();
            assert_eq!(reader.meta().content_length(), 10);
            assert_eq!(reader.read_chunk().unwrap(), Ok(Bytes::from("1234567890")));
        }
        {
            let mut reader = bucket.begin_read("entry-1", 3).await.unwrap();
            assert_eq!(reader.meta().content_length(), 18);
            assert_eq!(
                reader.read_chunk().unwrap(),
                Ok(Bytes::from("ef1234567890abcdef"))
            );
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_records_content_length_mismatch(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        headers.insert("content-length", "60".parse().unwrap());
        headers.insert("x-reduct-time-1", "40,text/plain,a=b".parse().unwrap());
        headers.insert("x-reduct-time-2", "20,text/plain,c=d".parse().unwrap());
        let stream = Body::from("123456");
        let err = write_batched_records(
            State(Arc::clone(&keeper.await)),
            headers,
            path_to_entry_1,
            stream,
        )
        .await
        .err()
        .unwrap();

        let err: ReductError = err.into();
        assert_eq!(
            err,
            bad_request!("Content is shorter than expected: no more data to read")
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_records_errored_chunk(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        headers.insert("content-length", "30".parse().unwrap());
        headers.insert("x-reduct-time-1", "10,text/plain,a=b".parse().unwrap());
        headers.insert("x-reduct-time-2", "20,text/plain,c=d".parse().unwrap());
        let stream = Body::from_stream(stream::iter(vec![
            Ok::<Bytes, ReductError>(Bytes::from("12345")),
            Err(bad_request!("Simulated chunk error")),
        ]));
        let err = write_batched_records(
            State(Arc::clone(&keeper.await)),
            headers,
            path_to_entry_1,
            stream,
        )
        .await
        .err()
        .unwrap();

        let err: ReductError = err.into();
        assert_eq!(
            err,
            bad_request!("Error while receiving data chunk: [BadRequest] Simulated chunk error")
        );
    }

    #[rstest]
    #[tokio::test(flavor = "multi_thread")]
    async fn aborted_batch_allows_retry_of_interrupted_record(
        #[future] keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        let keeper = keeper.await;
        let components = keeper.get_anonymous().await.unwrap();
        headers.insert("content-length", "8".parse().unwrap());
        headers.insert("x-reduct-time-1", "4,text/plain".parse().unwrap());
        headers.insert("x-reduct-time-2", "4,text/plain".parse().unwrap());

        let body = Body::from_stream(stream::iter(vec![
            Ok::<Bytes, ReductError>(Bytes::from("abcde")),
            Err(bad_request!("connection reset")),
        ]));
        let err = write_batched_records(
            State(Arc::clone(&keeper)),
            headers.clone(),
            Path(path_to_entry_1.0.clone()),
            body,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(
            err.into_inner(),
            bad_request!("Error while receiving data chunk: [BadRequest] connection reset")
        );

        let bucket = components
            .storage
            .get_bucket("bucket-1")
            .await
            .unwrap()
            .upgrade_and_unwrap();
        let mut complete = bucket.begin_read("entry-1", 1).await.unwrap();
        assert_eq!(complete.read_chunk().unwrap(), Ok(Bytes::from("abcd")));
        let err = bucket.begin_read("entry-1", 2).await.err().unwrap();
        assert_eq!(err.status(), ErrorCode::InternalServerError);

        let response = write_batched_records(
            State(keeper),
            headers,
            path_to_entry_1,
            Body::from("wxyzefgh"),
        )
        .await
        .unwrap()
        .into_response();
        assert!(response.headers()["x-reduct-error-1"]
            .to_str()
            .unwrap()
            .starts_with("409,"));
        assert!(!response.headers().contains_key("x-reduct-error-2"));
        let mut complete = bucket.begin_read("entry-1", 1).await.unwrap();
        assert_eq!(complete.read_chunk().unwrap(), Ok(Bytes::from("abcd")));
        let mut retried = bucket.begin_read("entry-1", 2).await.unwrap();
        assert_eq!(retried.read_chunk().unwrap(), Ok(Bytes::from("efgh")));
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_batched_records_ingress_rate_limit(
        #[future] ingress_limited_keeper: Arc<StateKeeper>,
        mut headers: HeaderMap,
        path_to_entry_1: Path<HashMap<String, String>>,
    ) {
        headers.insert("content-length", "2".parse().unwrap());
        headers.insert("x-reduct-time-1", "2,text/plain".parse().unwrap());

        let err = write_batched_records(
            State(ingress_limited_keeper.await),
            headers,
            path_to_entry_1,
            Body::from("ab"),
        )
        .await
        .err()
        .unwrap();

        assert_eq!(err.status(), ErrorCode::TooManyRequests);
        assert!(err.message().contains("ingress bytes"));
    }

    #[fixture]
    async fn body_stream() -> Body {
        Body::from("1234567890abcdef1234567890abcdef1234567890abcdef")
    }
}
