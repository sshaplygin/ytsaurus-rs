//! The interface as a different crate sees it.
//!
//! `#[non_exhaustive]` and the thread bounds have an effect only in a crate
//! that uses this crate. Thus these tests are an integration test. In this
//! crate, a struct literal compiles with or without the attribute. Without
//! the attribute, a `match` that names each variant of an enum has a `_` arm
//! that is unreachable. `deny(unreachable_patterns)` makes that arm a compile
//! error.

#![deny(unreachable_patterns)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ytsaurus_api::error::codes;
use ytsaurus_api::{
    Atomicity, DeleteOptions, Error, InsertOptions, LookupOptions, MaybeRow, Result, Row,
    SelectOptions, StartTransactionOptions, TableClient, TableTransaction, Transport, Value,
};

fn send_sync<T: Send + Sync + ?Sized>() {}
fn send<T: Send + ?Sized>() {}

#[test]
fn the_traits_cross_threads() {
    send_sync::<dyn TableClient>();
    send::<dyn TableTransaction + '_>();
    send_sync::<Error>();
}

/// The calls that the mock got, in sequence.
#[derive(Default)]
struct Log(Mutex<Vec<String>>);

impl Log {
    fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }
}

struct Mock {
    log: Arc<Log>,
}

struct MockTransaction {
    log: Arc<Log>,
}

impl TableClient for Mock {
    fn transport(&self) -> Transport {
        Transport::Rpc
    }

    fn lookup_rows(
        &self,
        path: &str,
        keys: &[Row],
        options: &LookupOptions,
    ) -> Result<Vec<MaybeRow>> {
        self.log
            .push(format!("lookup {path} {:?}", options.columns));
        Ok(keys.iter().map(|_| None).collect())
    }

    fn select_rows(&self, query: &str, _: &SelectOptions) -> Result<Vec<Row>> {
        self.log.push(format!("select {query}"));
        Ok(Vec::new())
    }

    fn insert_rows(&self, path: &str, rows: &[Row], options: &InsertOptions) -> Result<()> {
        self.log.push(format!(
            "insert {path} {} {:?} {:?}",
            rows.len(),
            options.update,
            options.atomicity
        ));
        Ok(())
    }

    fn delete_rows(&self, path: &str, keys: &[Row], options: &DeleteOptions) -> Result<()> {
        self.log.push(format!(
            "delete {path} {} {:?}",
            keys.len(),
            options.atomicity
        ));
        Ok(())
    }

    fn start_transaction(
        &self,
        options: &StartTransactionOptions,
    ) -> Result<Box<dyn TableTransaction + '_>> {
        self.log.push(format!("start {:?}", options.atomicity));
        Ok(Box::new(MockTransaction {
            log: Arc::clone(&self.log),
        }))
    }
}

impl TableTransaction for MockTransaction {
    fn id(&self) -> String {
        "1-2-3-4".to_owned()
    }

    fn lookup_rows(&self, _: &str, keys: &[Row], _: &LookupOptions) -> Result<Vec<MaybeRow>> {
        Ok(keys.iter().map(|_| None).collect())
    }

    fn select_rows(&self, _: &str, _: &SelectOptions) -> Result<Vec<Row>> {
        Ok(Vec::new())
    }

    fn insert_rows(&self, path: &str, _: &[Row], options: &InsertOptions) -> Result<()> {
        if options.atomicity.is_some() {
            return Err(Error::local(
                "insert_rows",
                "atomicity is the transaction's",
            ));
        }
        self.log.push(format!("tx insert {path}"));
        Ok(())
    }

    fn delete_rows(&self, _: &str, _: &[Row], _: &DeleteOptions) -> Result<()> {
        Ok(())
    }

    fn ping(&self) -> Result<()> {
        Ok(())
    }

    fn commit(self: Box<Self>) -> Result<()> {
        self.log.push("commit");
        Ok(())
    }

    fn abort(self: Box<Self>) -> Result<()> {
        self.log.push("abort");
        Ok(())
    }
}

#[test]
fn one_client_serves_several_threads_and_a_transaction_finishes_on_another() {
    let log = Arc::new(Log::default());
    let boxed: Box<dyn TableClient> = Box::new(Mock {
        log: Arc::clone(&log),
    });
    let client: Arc<dyn TableClient> = boxed.into();

    let workers: Vec<_> = (0..4)
        .map(|worker| {
            let client = Arc::clone(&client);
            std::thread::spawn(move || {
                let key = Row::new().with("key", worker as i64);
                client
                    .lookup_rows("//tmp/t", &[key], &LookupOptions::default())
                    .unwrap()
            })
        })
        .collect();
    for worker in workers {
        assert_eq!(worker.join().unwrap(), [None]);
    }

    let transaction = client
        .start_transaction(&StartTransactionOptions::default().with_atomicity(Atomicity::None))
        .unwrap();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            transaction
                .insert_rows("//tmp/t", &[Row::new()], &InsertOptions::default())
                .unwrap();
            transaction.commit().unwrap();
        });
    });

    let log = log.0.lock().unwrap();
    assert_eq!(log.iter().filter(|e| e.starts_with("lookup")).count(), 4);
    assert_eq!(
        log[4..],
        ["start None", "tx insert //tmp/t", "commit"].map(String::from)
    );
}

#[test]
fn every_option_is_built_from_default_and_its_setters() {
    let lookup = LookupOptions::default()
        .with_columns(["key"])
        .with_timestamp(7);
    assert_eq!(
        (lookup.columns.as_slice(), lookup.timestamp),
        (&["key".to_owned()][..], Some(7))
    );

    let select = SelectOptions::default()
        .with_timestamp(8)
        .with_output_row_limit(10)
        .with_fail_on_incomplete_result(false);
    assert_eq!(
        (
            select.timestamp,
            select.output_row_limit,
            select.fail_on_incomplete_result
        ),
        (Some(8), Some(10), Some(false))
    );

    let insert = InsertOptions::default()
        .with_update(true)
        .with_atomicity(Atomicity::None);
    assert_eq!(
        (insert.update, insert.atomicity),
        (Some(true), Some(Atomicity::None))
    );

    let delete = DeleteOptions::default().with_atomicity(Atomicity::None);
    assert_eq!(delete.atomicity, Some(Atomicity::None));

    let start = StartTransactionOptions::default()
        .with_atomicity(Atomicity::None)
        .with_timeout(Duration::from_secs(30));
    assert_eq!(
        (start.atomicity, start.timeout),
        (Atomicity::None, Some(Duration::from_secs(30)))
    );

    // The defaults send only what the caller set.
    assert_eq!(SelectOptions::default().fail_on_incomplete_result, None);
    assert_eq!(InsertOptions::default().update, None);
    assert_eq!(InsertOptions::default().atomicity, None);
    assert_eq!(
        StartTransactionOptions::default().atomicity,
        Atomicity::Full
    );
    assert_eq!(StartTransactionOptions::default().timeout, None);
}

#[test]
fn a_field_of_a_mutable_value_can_still_be_assigned() {
    let mut select = SelectOptions::default();
    select.output_row_limit = Some(3);
    let mut insert = InsertOptions::default();
    insert.update = Some(false);
    let mut start = StartTransactionOptions::default();
    start.atomicity = Atomicity::None;
    assert_eq!(select.output_row_limit, Some(3));
    assert_eq!(insert.update, Some(false));
    assert_eq!(start.atomicity as i32, 1);
}

#[test]
fn columns_are_accepted_owned_borrowed_and_as_arrays() {
    let owned = vec!["a".to_owned()];
    let expected = LookupOptions::default().with_columns(["a"]);
    assert_eq!(LookupOptions::default().with_columns(&["a"]), expected);
    assert_eq!(LookupOptions::default().with_columns(&owned), expected);
    assert_eq!(LookupOptions::default().with_columns(owned), expected);
}

#[test]
fn every_error_is_built_through_its_constructor() {
    #[derive(Debug, thiserror::Error)]
    #[error("underneath")]
    struct Underneath;

    let errors = [
        Error::cluster("lookup_rows", "refused", [1, 500]),
        Error::cluster_from("lookup_rows", Some(1702), Underneath),
        Error::transport("lookup_rows", "reset"),
        Error::transport_from("lookup_rows", Underneath),
        Error::timeout("lookup_rows"),
        Error::conversion("row_to_wire", "no such column"),
        Error::conversion_from("row_to_wire", Underneath),
        Error::unsupported(Transport::Http, "tablet transactions"),
        Error::local("insert_rows", "atomicity is the transaction's"),
        Error::local_from("insert_rows", Underneath),
    ];
    let retryable: Vec<bool> = errors.iter().map(Error::is_retryable).collect();
    assert_eq!(
        retryable,
        [
            false, false, true, true, true, false, false, false, false, false
        ]
    );

    assert!(matches!(errors[0], Error::Cluster { code: Some(1), .. }));
    assert!(errors[0].has_code(codes::RESOLVE_ERROR));
    assert!(matches!(
        &errors[5],
        Error::Conversion { operation, message, .. }
            if operation == "row_to_wire" && message == "no such column"
    ));
    match &errors[7] {
        Error::Unsupported {
            transport, what, ..
        } => assert_eq!(
            (*transport, *what),
            (Transport::Http, "tablet transactions")
        ),
        other => panic!("{other:?}"),
    }
}

/// A `match` on `Value` here must have the `_` arm. Without the arm this file
/// does not compile, which is the contract of `#[non_exhaustive]` on the enum.
#[test]
fn a_match_on_a_value_needs_a_wildcard_arm() {
    fn kind(value: &Value) -> &'static str {
        match value {
            Value::Null => "null",
            Value::Int64(_) | Value::Uint64(_) | Value::Double(_) => "number",
            Value::Boolean(_) => "boolean",
            Value::String(_) => "string",
            Value::Any(_) => "any",
            _ => "unknown",
        }
    }
    assert_eq!(
        [Value::Null, Value::Int64(1), Value::Any(b"[]".to_vec())].map(|value| kind(&value)),
        ["null", "number", "any"]
    );
}

/// A `match` on `Transport` here must have the `_` arm, because a subsequent
/// version can use a different transport.
#[test]
fn a_match_on_a_transport_needs_a_wildcard_arm() {
    fn name(transport: Transport) -> &'static str {
        match transport {
            Transport::Http => "http",
            Transport::Rpc => "rpc",
            _ => "unknown",
        }
    }
    assert_eq!([Transport::Http, Transport::Rpc].map(name), ["http", "rpc"]);
}

/// The values are those of upstream,
/// `yt/yt/client/tablet_client/public.h:64-65` at ytsaurus/ytsaurus@b335ac7.
#[test]
fn the_query_limit_codes_are_upstreams() {
    assert_eq!(codes::QUERY_INPUT_ROW_COUNT_LIMIT_EXCEEDED, 1709);
    assert_eq!(codes::QUERY_OUTPUT_ROW_COUNT_LIMIT_EXCEEDED, 1710);
}
