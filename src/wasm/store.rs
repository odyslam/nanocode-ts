use std::{
    cell::{Cell, RefCell},
    time::Duration,
};

use nanocode_durability_core::{
    BlobKey, BlobStore, Migrated, Settle, Sql, SqlAccess, SqlDialect, SqlParam, SqlQuery, SqlRow,
    SqlSink, SqlStatement, StoreError, StoreFuture,
};
#[cfg(feature = "board")]
use nanocode_turnlog::SqlLog;
use serde::Serialize;
use serde_json::Value;

use super::bridge::{
    BinaryBody, BinaryRequest, OpTag, binary_bytes, call_optional_bytes_with, call_with_body_ref,
    sql_sync_call, start_binary_slice,
};

const NULL_CELL: u32 = u32::MAX;

pub struct WorkerStore(&'static str);

impl WorkerStore {
    pub const fn log() -> Self {
        Self("log")
    }
}

thread_local! {
    static MIGRATED: RefCell<Option<Migrated>> = const { RefCell::new(None) };
    static PG: Cell<bool> = const { Cell::new(false) };
    static VALUE_LIMIT: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(crate) type Saved = (
    Option<Migrated>,
    bool,
    Option<usize>,
    std::collections::BTreeMap<usize, u32>,
);

pub(crate) fn save() -> Saved {
    let saved = (
        MIGRATED.with(|v| v.borrow_mut().take()),
        PG.get(),
        VALUE_LIMIT.get(),
        SENT.with(|v| std::mem::take(&mut *v.borrow_mut())),
    );
    PG.set(false);
    VALUE_LIMIT.set(None);
    saved
}

pub(crate) fn restore(saved: Saved) {
    MIGRATED.with(|v| *v.borrow_mut() = saved.0);
    PG.set(saved.1);
    VALUE_LIMIT.set(saved.2);
    SENT.with(|v| *v.borrow_mut() = saved.3);
}

pub fn configure_pg(pg: bool) {
    PG.set(pg);
}

pub fn configure_value_limit(limit: Option<usize>) {
    VALUE_LIMIT.set(limit);
}

pub fn value_limit() -> Option<usize> {
    VALUE_LIMIT.get()
}

#[cfg(feature = "board")]
pub async fn log_migrated() -> Result<Migrated, StoreError> {
    if let Some(migrated) = MIGRATED.with_borrow(Clone::clone) {
        return Ok(migrated);
    }
    let migrated = SqlLog::migrate(&WorkerStore::log()).await?;
    MIGRATED.with_borrow_mut(|cached| *cached = Some(migrated.clone()));
    Ok(migrated)
}

thread_local! {
    static SENT: std::cell::RefCell<std::collections::BTreeMap<usize, u32>> = std::cell::RefCell::default();
    static SQL_REQ: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
    static SQL_BODY: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(4096));
    static SQL_REPLY: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(4096));
}

const SQL_TAG_BYTES: usize = size_of::<u16>();

fn domain_byte(op: &'static str) -> u8 {
    if op == "log" { 0 } else { 1 }
}

fn access_byte(access: SqlAccess) -> u8 {
    match access {
        SqlAccess::Read => 0,
        SqlAccess::Write => 1,
        SqlAccess::Schema | SqlAccess::Autocommit => 2,
    }
}

fn encode_sql_header(
    req: &mut Vec<u8>,
    op: &'static str,
    access: SqlAccess,
    operation: &'static str,
    count: usize,
) {
    req.clear();
    req.extend_from_slice(&(OpTag::Sql as u16).to_le_bytes());
    req.push(domain_byte(op));
    req.push(access_byte(access));
    let op_bytes = operation.as_bytes();
    req.extend_from_slice(&(op_bytes.len() as u16).to_le_bytes());
    req.extend_from_slice(op_bytes);
    req.extend_from_slice(&(count as u16).to_le_bytes());
}

fn encode_interned(
    req: &mut Vec<u8>,
    sql: &'static str,
    sent: &std::collections::BTreeMap<usize, u32>,
    pending: &mut Vec<(usize, u32)>,
) {
    let key = sql.as_ptr() as usize;
    if let Some(&id) = sent.get(&key) {
        req.push(0);
        req.extend_from_slice(&id.to_le_bytes());
    } else if let Some(&(_, id)) = pending.iter().find(|(k, _)| *k == key) {
        req.push(0);
        req.extend_from_slice(&id.to_le_bytes());
    } else {
        let id = u32::try_from(sent.len() + pending.len()).unwrap_or(u32::MAX);
        pending.push((key, id));
        req.push(1);
        req.extend_from_slice(&id.to_le_bytes());
        let bytes = sql.as_bytes();
        req.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        req.extend_from_slice(bytes);
    }
}

fn commit_pending(pending: &[(usize, u32)]) {
    if !pending.is_empty() {
        SENT.with_borrow_mut(|sent| {
            for &(k, id) in pending {
                sent.insert(k, id);
            }
        });
    }
}

enum Issued<T> {
    Pending(BinaryRequest),
    Ready(T),
}

fn issue<'s, T>(
    domain: &'static str,
    access: SqlAccess,
    operation: &'static str,
    count: usize,
    encode: impl FnOnce(
        &mut Vec<u8>,
        &mut Vec<u8>,
        &std::collections::BTreeMap<usize, u32>,
        &mut Vec<(usize, u32)>,
    ) -> Option<&'s [u8]>,
    answered: impl FnOnce(&[u8]) -> Result<T, String>,
) -> Result<Issued<T>, StoreError> {
    SQL_REQ.with_borrow_mut(|req| {
        SQL_BODY.with_borrow_mut(|body| {
            SQL_REPLY.with_borrow_mut(|reply| {
                let mut pending = Vec::new();
                body.clear();
                encode_sql_header(req, domain, access, operation, count);
                let single = SENT.with_borrow(|sent| encode(req, body, sent, &mut pending));
                let payload: &[u8] = single.unwrap_or(body.as_slice());
                let issued = match sql_sync_call(&req[SQL_TAG_BYTES..], payload, reply) {
                    Ok(true) => {
                        commit_pending(&pending);
                        let decoded = answered(reply).map(Issued::Ready);
                        if reply.capacity() > 256 * 1024 {
                            *reply = Vec::with_capacity(4096);
                        }
                        decoded.map_err(StoreError::Backend)
                    }
                    Err(msg) => {
                        commit_pending(&pending);
                        Err(StoreError::Backend(msg))
                    }
                    Ok(false) => {
                        let request = start_binary_slice(
                            req,
                            if payload.is_empty() {
                                BinaryBody::None
                            } else {
                                BinaryBody::Inline(payload)
                            },
                        );
                        commit_pending(&pending);
                        Ok(Issued::Pending(request))
                    }
                };
                if req.capacity() > 64 * 1024 {
                    *req = Vec::with_capacity(512);
                }
                if body.capacity() > 256 * 1024 {
                    *body = Vec::with_capacity(4096);
                }
                issued
            })
        })
    })
}

async fn answer(request: BinaryRequest) -> Result<Vec<u8>, StoreError> {
    binary_bytes(request.wait().await).map_err(|error| StoreError::Backend(error.to_string()))
}

struct Rows<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl Rows<'_> {
    fn take(&mut self, length: usize) -> Result<&[u8], String> {
        let end = self
            .offset
            .checked_add(length)
            .filter(|end| *end <= self.bytes.len())
            .ok_or("SQL reply ended early")?;
        let taken = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(taken)
    }

    fn word(&mut self) -> Result<u32, String> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn count(&mut self) -> Result<(usize, usize), String> {
        let count = self.word()? as usize;
        Ok((count, count.min((self.bytes.len() - self.offset) / 4)))
    }

    fn cell(&mut self) -> Result<Option<String>, String> {
        let length = self.word()?;
        if length == NULL_CELL {
            return Ok(None);
        }
        let text =
            std::str::from_utf8(self.take(length as usize)?).map_err(|error| error.to_string())?;
        Ok(Some(text.to_owned()))
    }

    fn decode(mut self) -> Result<Vec<Vec<SqlRow>>, String> {
        let (statements, capacity) = self.count()?;
        let mut decoded = Vec::with_capacity(capacity);
        for _ in 0..statements {
            let (rows, capacity) = self.count()?;
            let mut statement = Vec::with_capacity(capacity);
            for _ in 0..rows {
                let (cells, capacity) = self.count()?;
                let mut row = Vec::with_capacity(capacity);
                for _ in 0..cells {
                    row.push(self.cell()?);
                }
                statement.push(row);
            }
            decoded.push(statement);
        }
        if self.offset != self.bytes.len() {
            return Err("SQL reply has trailing bytes".into());
        }
        Ok(decoded)
    }
}

fn decode_rows(bytes: &[u8]) -> Result<Vec<Vec<SqlRow>>, String> {
    Rows { bytes, offset: 0 }.decode()
}

impl Sql for WorkerStore {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.run(SqlAccess::Write, operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn row_bytes_max(&self) -> Option<u64> {
        value_limit().map(|limit| limit as u64)
    }

    fn run<'a>(
        &'a self,
        access: SqlAccess,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        let issued = issue(
            self.0,
            access,
            operation,
            statements.len(),
            |req, _, sent, pending| {
                for statement in statements {
                    encode_interned(req, statement.sql, sent, pending);
                    req.extend_from_slice(&(statement.params.len() as u16).to_le_bytes());
                    for param in &statement.params {
                        req.push(0);
                        let bytes = param.as_bytes();
                        req.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                        req.extend_from_slice(bytes);
                    }
                }
                None
            },
            decode_rows,
        );
        match issued {
            Ok(Issued::Pending(request)) => Box::pin(async move {
                decode_rows(&answer(request).await?).map_err(StoreError::Backend)
            }),
            Ok(Issued::Ready(rows)) => Box::pin(std::future::ready(Ok(rows))),
            Err(error) => Box::pin(std::future::ready(Err(error))),
        }
    }
}

pub struct GateWorker(WorkerStore);

impl GateWorker {
    pub const fn log() -> Self {
        Self(WorkerStore::log())
    }
}

fn streamed(bytes: &[u8], sink: &mut dyn SqlSink) -> Result<(), String> {
    let mut reader = Rows { bytes, offset: 0 };
    let (statements, _) = reader.count()?;
    let mut columns: Vec<Option<&[u8]>> = Vec::new();
    for statement in 0..statements {
        let (rows, _) = reader.count()?;
        for _ in 0..rows {
            let (cells, _) = reader.count()?;
            columns.clear();
            for _ in 0..cells {
                let length = reader.word()?;
                columns.push(if length == NULL_CELL {
                    None
                } else {
                    let at = reader.offset;
                    reader.take(length as usize)?;
                    bytes.get(at..reader.offset)
                });
            }
            sink.row(statement, &columns)
                .map_err(|error| error.to_string())?;
        }
    }
    if reader.offset != bytes.len() {
        return Err("SQL reply has trailing bytes".into());
    }
    Ok(())
}

impl Sql for GateWorker {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.0.transaction(operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        self.0.call_bound()
    }

    fn dialect(&self) -> SqlDialect {
        if PG.get() {
            SqlDialect::Postgres
        } else {
            SqlDialect::Sqlite
        }
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.0.row_bytes_max()
    }

    fn run<'a>(
        &'a self,
        access: SqlAccess,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.0.run(access, operation, statements)
    }

    fn binary_rows(&self) -> bool {
        true
    }

    fn stream<'a>(
        &'a self,
        access: SqlAccess,
        _settle: Settle,
        operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let mut single: Option<&'a [u8]> = None;
        let mut blob_count = 0usize;
        for statement in statements {
            for param in &statement.params {
                match param {
                    SqlParam::Bytes(bytes) => {
                        blob_count += 1;
                        single = Some(bytes);
                    }
                    SqlParam::BytesArray(_) if !PG.get() => {
                        return Box::pin(std::future::ready(Err(StoreError::Backend(
                            "the worker SQL host binds no byte arrays".to_owned(),
                        ))));
                    }
                    _ => {}
                }
            }
        }
        let issued = issue(
            self.0.0,
            access,
            operation,
            statements.len(),
            |req, body, sent, pending| {
                for statement in statements {
                    encode_interned(req, statement.sql, sent, pending);
                    req.extend_from_slice(&(statement.params.len() as u16).to_le_bytes());
                    for param in &statement.params {
                        match param {
                            SqlParam::Text(text) => {
                                req.push(0);
                                let bytes = text.as_bytes();
                                req.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                                req.extend_from_slice(bytes);
                            }
                            SqlParam::Int(value) => {
                                req.push(1);
                                req.extend_from_slice(&value.to_le_bytes());
                            }
                            SqlParam::Bytes(bytes) => {
                                req.push(2);
                                let at = if blob_count <= 1 {
                                    0u32
                                } else {
                                    let pos = body.len() as u32;
                                    body.extend_from_slice(bytes);
                                    pos
                                };
                                req.extend_from_slice(&at.to_le_bytes());
                                req.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                            }
                            SqlParam::BytesArray(values) => {
                                const DIGITS: &[u8; 16] = b"0123456789abcdef";

                                req.push(0);
                                let length_at = req.len();
                                req.extend_from_slice(&0u32.to_le_bytes());
                                let start = req.len();
                                req.push(b'{');

                                for (index, bytes) in values.iter().enumerate() {
                                    if index > 0 {
                                        req.push(b',');
                                    }

                                    req.extend_from_slice(b"\"\\\\x");
                                    for byte in *bytes {
                                        req.push(DIGITS[usize::from(byte >> 4)]);
                                        req.push(DIGITS[usize::from(byte & 0x0f)]);
                                    }
                                    req.push(b'"');
                                }

                                req.push(b'}');
                                let length = (req.len() - start) as u32;
                                req[length_at..start].copy_from_slice(&length.to_le_bytes());
                            }
                        }
                    }
                }
                if blob_count <= 1 {
                    Some(single.unwrap_or(&[]))
                } else {
                    None
                }
            },
            |reply| streamed(reply, &mut *sink),
        );
        match issued {
            Ok(Issued::Pending(request)) => Box::pin(async move {
                streamed(&answer(request).await?, sink).map_err(StoreError::Backend)
            }),
            Ok(Issued::Ready(())) => Box::pin(std::future::ready(Ok(()))),
            Err(error) => Box::pin(std::future::ready(Err(error))),
        }
    }
}

pub struct WorkerBlobs;

fn backend(error: Value) -> StoreError {
    StoreError::Backend(error.to_string())
}

#[derive(Serialize)]
struct BlobOp<'a> {
    op: &'static str,
    key: &'a str,
}

impl BlobStore for WorkerBlobs {
    fn put<'a>(
        &'a self,
        key: &'a BlobKey,
        bytes: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            call_with_body_ref(
                &BlobOp {
                    op: "blob_put",
                    key: key.as_str(),
                },
                bytes,
            )
            .await
            .map(drop)
            .map_err(backend)
        })
    }

    fn get<'a>(&'a self, key: &'a BlobKey) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            call_optional_bytes_with(&BlobOp {
                op: "blob_get",
                key: key.as_str(),
            })
            .await
            .map_err(backend)
        })
    }
}
