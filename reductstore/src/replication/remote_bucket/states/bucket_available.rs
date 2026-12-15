// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use crate::replication::remote_bucket::client_wrapper::{BoxedBucketApi, BoxedClientApi};
use crate::replication::remote_bucket::states::bucket_unavailable::BucketUnavailableState;
use crate::replication::remote_bucket::states::RemoteBucketState;
use crate::replication::remote_bucket::ErrorRecordMap;
use crate::replication::Transaction;
use async_trait::async_trait;
use log::{debug, warn};
use reduct_base::error::{ErrorCode, ReductError};
use reduct_base::io::BoxedReadRecord;
use std::collections::BTreeSet;

/// A state when the remote bucket is available.
pub(in crate::replication::remote_bucket) struct BucketAvailableState {
    client: BoxedClientApi,
    bucket: BoxedBucketApi,
    last_result: Result<ErrorRecordMap, ReductError>,
}

impl BucketAvailableState {
    pub fn new(client: BoxedClientApi, bucket: BoxedBucketApi) -> Self {
        Self {
            client,
            bucket,
            last_result: Ok(ErrorRecordMap::new()),
        }
    }

    fn check_error_and_change_state(
        mut self: Box<Self>,
        err: ReductError,
    ) -> Box<dyn RemoteBucketState + Sync + Send> {
        // if it is a network error, we can retry got to unavailable state and wait

        match err.status {
            ErrorCode::InvalidRequest => {
                self.last_result = Err(err);
                self
            }
            _ => {
                debug!(
                    "Failed to write record to remote bucket {}{}: {}",
                    self.bucket.server_url(),
                    self.bucket.name(),
                    err
                );

                Box::new(BucketUnavailableState::new(
                    self.client,
                    self.bucket.name().to_string(),
                    err,
                ))
            }
        }
    }
}

#[async_trait]
impl RemoteBucketState for BucketAvailableState {
    async fn write_batch(
        mut self: Box<Self>,
        entry_name: &str,
        records: Vec<(BoxedReadRecord, Transaction)>,
    ) -> Box<dyn RemoteBucketState + Sync + Send> {
        let mut records_to_update = Vec::<BoxedReadRecord>::new();
        let mut records_to_write = Vec::<BoxedReadRecord>::new();
        for (record, transaction) in records {
            match transaction {
                Transaction::WriteRecord(_) => {
                    records_to_write.push(record);
                }
                Transaction::UpdateRecord(_) => {
                    records_to_update.push(record);
                }
            }
        }

        let original_writes: BTreeSet<_> = records_to_write
            .iter()
            .map(|record| record.meta().timestamp())
            .collect();
        let error_map = if !records_to_update.is_empty() {
            match self
                .bucket
                .update_batch(entry_name, &records_to_update)
                .await
            {
                Ok(error_map) => {
                    // all good keep the state
                    error_map
                }
                Err(err) => {
                    debug!(
                        "Failed to update records to remote bucket {}/{}: {}",
                        self.bucket.server_url(),
                        self.bucket.name(),
                        err
                    );

                    match err.status {
                        ErrorCode::NotFound => {
                            warn!(
                                "Entry {} not found on remote bucket {}/{}: {}",
                                entry_name,
                                self.bucket.server_url(),
                                self.bucket.name(),
                                err
                            );
                        }
                        _ => return self.check_error_and_change_state(err),
                    }

                    let mut error_map = ErrorRecordMap::new();
                    for record in &records_to_update {
                        error_map.insert(
                            Transaction::UpdateRecord(record.meta().timestamp()),
                            err.clone(),
                        );
                    }
                    error_map
                }
            }
        } else {
            ErrorRecordMap::new()
        };

        // Write the records that failed to update with new records.
        let mut retried_updates = BTreeSet::new();
        while let Some(record) = records_to_update.pop() {
            let timestamp = record.meta().timestamp();
            if error_map.contains_key(&Transaction::UpdateRecord(timestamp)) {
                retried_updates.insert(timestamp);
                records_to_write.push(record);
            }
        }

        if !records_to_write.is_empty() {
            match self.bucket.write_batch(entry_name, records_to_write).await {
                Ok(mut error_map) => {
                    for timestamp in retried_updates {
                        let write = Transaction::WriteRecord(timestamp);
                        if let Some(err) = error_map.get(&write).cloned() {
                            error_map.insert(Transaction::UpdateRecord(timestamp), err);
                            if !original_writes.contains(&timestamp) {
                                error_map.remove(&write);
                            }
                        }
                    }
                    self.last_result = Ok(error_map);
                    self
                }
                Err(err) => {
                    debug!(
                        "Failed to write record to remote bucket {}/{}: {}",
                        self.bucket.server_url(),
                        self.bucket.name(),
                        err
                    );

                    self.check_error_and_change_state(err)
                }
            }
        } else {
            self.last_result = Ok(error_map);
            self
        }
    }

    fn is_available(&self) -> bool {
        true
    }

    async fn probe(self: Box<Self>) -> Box<dyn RemoteBucketState + Sync + Send> {
        // Already available, stay in this state
        self
    }

    fn last_result(&self) -> &Result<ErrorRecordMap, ReductError> {
        &self.last_result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::remote_bucket::client_wrapper::tests::MockRecordReader;
    use crate::replication::remote_bucket::tests::{
        bucket, client, MockReductBucketApi, MockReductClientApi,
    };
    use crate::storage::proto::{us_to_ts, Record};
    use crossbeam_channel::unbounded;
    use mockall::predicate;
    use reduct_base::error::{ErrorCode, ReductError};
    use rstest::{fixture, rstest};
    use test_log;

    #[rstest]
    #[tokio::test]
    async fn test_write_record_ok(
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_write: (BoxedReadRecord, Transaction),
    ) {
        bucket
            .expect_write_batch()
            .with(
                predicate::eq("test_entry"),
                predicate::always(), // TODO: check the records
            )
            .returning(|_, _| Ok(ErrorRecordMap::new()));
        bucket.expect_update_batch().times(0);

        let state = Box::new(BucketAvailableState {
            client: Box::new(client),
            bucket: Box::new(bucket),
            last_result: Err(ReductError::new(ErrorCode::Timeout, "")), // to check that it is reset
        });

        let state = state.write_batch("test_entry", vec![record_to_write]).await;
        assert!(state.last_result().is_ok());
        assert!(state.is_available());
    }

    #[rstest]
    #[tokio::test]
    async fn test_update_record_ok(
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_update: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_write_batch().times(0);
        bucket
            .expect_update_batch()
            .with(
                predicate::eq("test_entry"),
                predicate::always(), // TODO: check the records
            )
            .returning(|_, _| Ok(ErrorRecordMap::new()));

        let state = Box::new(BucketAvailableState {
            client: Box::new(client),
            bucket: Box::new(bucket),
            last_result: Err(ReductError::new(ErrorCode::Timeout, "")), // to check that it is reset
        });

        let state = state
            .write_batch("test_entry", vec![record_to_update])
            .await;
        assert!(state.last_result().is_ok());
        assert!(state.is_available());
    }

    #[test_log::test(rstest)]
    #[case(ErrorCode::Timeout)]
    #[case(ErrorCode::ConnectionError)]
    #[case(ErrorCode::BadGateway)]
    #[case(ErrorCode::ServiceUnavailable)]
    #[case(ErrorCode::GatewayTimeout)]
    #[case(ErrorCode::TooManyRequests)]
    #[tokio::test]
    async fn test_write_record_conn_err(
        #[case] err: ErrorCode,
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_write: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_write_batch().returning(move |_, _| {
            let err = err.clone();
            Err(ReductError::new(err, ""))
        });
        bucket.expect_update_batch().times(0);

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.write_batch("test", vec![record_to_write]).await;
        assert_eq!(state.last_result(), &Err(ReductError::new(err, "")));
        assert!(!state.is_available());
    }

    #[test_log::test(rstest)]
    #[case(ErrorCode::Timeout)]
    #[case(ErrorCode::ConnectionError)]
    #[case(ErrorCode::BadGateway)]
    #[case(ErrorCode::ServiceUnavailable)]
    #[case(ErrorCode::GatewayTimeout)]
    #[case(ErrorCode::TooManyRequests)]
    #[tokio::test]
    async fn test_update_record_conn_err(
        #[case] err: ErrorCode,
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_update: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_write_batch().times(0);
        bucket.expect_update_batch().returning(move |_, _| {
            let err = err.clone();
            Err(ReductError::new(err, ""))
        });

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.write_batch("test", vec![record_to_update]).await;
        assert_eq!(state.last_result(), &Err(ReductError::new(err, "")));
        assert!(!state.is_available());
    }

    #[test_log::test(rstest)]
    #[case(ErrorCode::InternalServerError)]
    #[case(ErrorCode::InvalidRequest)]
    #[tokio::test]
    async fn test_write_record_unrecoverable_err(
        #[case] err: ErrorCode,
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_write: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_write_batch().returning(move |_, _| {
            let err = err.clone();
            Err(ReductError::new(err, ""))
        });

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.write_batch("test", vec![record_to_write]).await;
        assert_eq!(state.last_result(), &Err(ReductError::new(err, "")));
        assert!(state.is_available());
    }

    #[rstest]
    #[tokio::test]
    async fn test_write_record_record_errors(
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_write: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_write_batch().returning(|_, _| {
            Ok(ErrorRecordMap::from_iter(vec![(
                Transaction::WriteRecord(1),
                ReductError::new(ErrorCode::Conflict, "AlreadyExists"),
            )]))
        });

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.write_batch("test", vec![record_to_write]).await;
        let error_map = state.last_result().as_ref().unwrap();

        assert_eq!(error_map.len(), 1);
        assert_eq!(
            error_map.get(&Transaction::WriteRecord(1)).unwrap().status,
            ErrorCode::Conflict
        );
        assert_eq!(
            error_map.get(&Transaction::WriteRecord(1)).unwrap().message,
            "AlreadyExists"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_update_record_record_errors(
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_update: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_update_batch().returning(|_, records| {
            assert_eq!(records.len(), 1);
            Ok(ErrorRecordMap::from_iter(vec![(
                Transaction::UpdateRecord(0),
                ReductError::new(ErrorCode::NotFound, "Not found"),
            )]))
        });
        bucket.expect_write_batch().returning(|_, records| {
            assert_eq!(records.len(), 2, "we write the new record and failed one");
            Ok(ErrorRecordMap::new())
        });

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state
            .write_batch("test", vec![record_to_update, record_to_write()])
            .await;
        assert!(
            state.last_result().is_ok(),
            "we should not have any errors because wrote errored records"
        );
        assert!(state.is_available());
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn failed_update_retry_reports_original_transactions(
        #[case] include_write: bool,
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_update: (BoxedReadRecord, Transaction),
    ) {
        bucket.expect_update_batch().returning(|_, _| {
            Ok(ErrorRecordMap::from_iter([(
                Transaction::UpdateRecord(0),
                ReductError::new(ErrorCode::NotFound, "Not found"),
            )]))
        });
        bucket.expect_write_batch().returning(|_, _| {
            Ok(ErrorRecordMap::from_iter([(
                Transaction::WriteRecord(0),
                ReductError::new(ErrorCode::Conflict, "Conflict"),
            )]))
        });
        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));
        let mut records = vec![record_to_update];
        if include_write {
            records.push(record_to_write());
        }

        let state = state.write_batch("test", records).await;
        let errors = state.last_result().as_ref().unwrap();
        assert_eq!(errors.len(), if include_write { 2 } else { 1 });
        assert_eq!(
            errors[&Transaction::UpdateRecord(0)].status,
            ErrorCode::Conflict
        );
        assert_eq!(
            errors.contains_key(&Transaction::WriteRecord(0)),
            include_write
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_update_record_entry_not_found(
        client: MockReductClientApi,
        mut bucket: MockReductBucketApi,
        record_to_update: (BoxedReadRecord, Transaction),
    ) {
        bucket
            .expect_update_batch()
            .returning(|_, _| Err(ReductError::new(ErrorCode::NotFound, "Entry not found")));

        bucket.expect_write_batch().returning(|_, records| {
            assert_eq!(records.len(), 1, "we create an entry and write the records");
            Ok(ErrorRecordMap::new())
        });

        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.write_batch("test", vec![record_to_update]).await;
        assert!(state.last_result().is_ok());
        assert!(state.is_available());
    }

    #[rstest]
    #[tokio::test]
    async fn test_probe_stays_available(client: MockReductClientApi, bucket: MockReductBucketApi) {
        let state = Box::new(BucketAvailableState::new(
            Box::new(client),
            Box::new(bucket),
        ));

        let state = state.probe().await;
        assert!(state.is_available());
    }

    #[fixture]
    fn record_to_write() -> (BoxedReadRecord, Transaction) {
        let (_, rx) = unbounded();
        (
            MockRecordReader::form_record_with_rx(
                rx,
                Record {
                    timestamp: Some(us_to_ts(&0)),
                    labels: Vec::new(),
                    begin: 0,
                    end: 0,
                    content_type: "text/plain".to_string(),
                    state: 0,
                },
            ),
            Transaction::WriteRecord(0),
        )
    }

    #[fixture]
    fn record_to_update() -> (BoxedReadRecord, Transaction) {
        let (_, rx) = unbounded();
        (
            MockRecordReader::form_record_with_rx(
                rx,
                Record {
                    timestamp: Some(us_to_ts(&0)),
                    labels: Vec::new(),
                    begin: 0,
                    end: 0,
                    content_type: "text/plain".to_string(),
                    state: 0,
                },
            ),
            Transaction::UpdateRecord(0),
        )
    }
}
