# object_store_occ

A Rust library for storing and retrieving serializable structs in object storage with **Optimistic Concurrency Control (OCC)** using conditional writes (ETags/If-Match headers). This enables linearizable writes for multiple writers without locks or coordination services.

## Features

- **Type-safe object storage**: Store any `Serialize + Deserialize` Rust struct as JSON in object stores
- **Optimistic concurrency control**: Uses ETags and conditional writes to detect concurrent modifications
- **Conflict detection**: Clear API for handling insert vs update vs conflict scenarios
- **Local caching**: Optional in-memory cache with refresh capabilities
- **Zero external state**: No database or coordination service required—uses object store as source of truth
- **Transactional WAL and MVCC**: The internal `wal::WalStateStore` API commits atomic K/V batches, reads stable snapshots, checkpoints state, and resolves uncertain commits from retained history. See [the transactional state contract](WAL.md) for limits and backend requirements.

## Quick Start

```rust
use object_store_occ::{Change, ConflictRetry, ObjectState};
use object_store::aws::AmazonS3Builder;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Transaction {
    foo: String,
    bar: i32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create object store (S3, GCS, Azure, local filesystem, etc.)
    let store = AmazonS3Builder::from_env()
        .with_bucket_name("my-state-bucket")
        .build()?;

    // Create typed object state manager with a key prefix
    let state: ObjectState<Transaction> = ObjectState::new(Arc::new(store))
        .with_prefix("v1/transactions/");

    // Read, change and write back. When another writer changes the object
    // first, the change is applied again to what that writer stored.
    let total = state
        .modify("customer_42", &ConflictRetry::default(), |current| {
            let mut tx = current.unwrap_or(Transaction { foo: "hello".into(), bar: 0 });
            tx.bar += 1;
            let total = tx.bar;
            Ok::<_, std::convert::Infallible>(Change::Write(tx, total))
        })
        .await?;
    println!("bar is now {total}");

    // Read directly from object store (always fresh)
    let current: Option<Transaction> = state.get("customer_42").await?;

    // Read from local cache (fast, may be stale)
    let cached: Option<&Transaction> = state.get_cached("customer_42");

    // Refresh cache from object store
    state.refresh().await?;

    Ok(())
}
```

## API Reference

### `ObjectState<T>`

The main entry point for typed object storage with OCC.

#### Construction

```rust
// Basic construction
let state: ObjectState<T> = ObjectState::new(store);

// With key prefix (recommended for namespacing)
let state = ObjectState::new(store).with_prefix("v1/mytype/");
```

#### Writing

```rust
/// Insert a new object. Fails if key already exists.
async fn insert(&self, key: &str, value: &T) -> Result<InsertResult>;

/// Update an object only if it is still at `version`, from `get_with_version`.
async fn update_with_version(&self, key: &str, value: &T, version: UpdateVersion) -> Result<UpdateResult<T>>;

/// Read, change and conditionally write back, retrying under `policy` when
/// another writer changed the object first.
async fn modify<R, E, F>(&self, key: &str, policy: &ConflictRetry, change: F) -> Result<R, ModifyError<E>>
where
    F: FnMut(Option<T>) -> Result<Change<T, R>, E>;
```

#### Reading

```rust
/// Get object from directly from object store (fresh read)
async fn get(&self, key: &str) -> Result<Option<T>>;

/// Get object and the version to pass to `update_with_version`
async fn get_with_version(&self, key: &str) -> Result<Option<(T, UpdateVersion)>>;

/// Get object from local cache (fast, may be stale). 
fn get_cached(&self, key: &str) -> Option<&T>;

/// List all keys with the configured prefix
async fn list_keys(&self) -> Result<Vec<String>>;

/// Refresh local cache from object store. Retrieves all keys, not just those currently cached. 
async fn refresh(&self) -> Result<()>;
```

### `InsertResult`

Result of an `insert()` operation:

```rust
pub enum InsertResult {
    /// Object was created
    Ok,
    
    /// Object already exists
    AlreadyExists,
}
```

### `UpdateResult<T>`

Result of an `update_with_version()` operation:

```rust
pub enum UpdateResult<T> {
    /// Update succeeded (ETag matched)
    Ok,
    
    /// Object doesn't exist
    NotFound,
    
    /// Concurrent modification - contains current value
    Conflict { current: T },
}
```

## Concurrency Control

This crate uses **optimistic concurrency control** via conditional writes:

1. **On read**: Store the ETag (entity tag) from the response
2. **On write**: Send `If-Match: <etag>` with remote stores, or take a local advisory lock and re-check the ETag for `file://` stores
3. **On conflict**: Object store returns `412 Precondition Failed`, or the local wrapper returns an equivalent precondition error

This provides **linearizable writes** without external coordination services.

Local conditional writes reserve unique timestamps briefly, sync staged bytes
outside publication locks, and recheck the object's version under its own lock
before renaming. Lock contention is rescheduled and bounded to five seconds;
caller cancellation is still an unknown outcome, not an abort. A frozen final
lock holder can prevent same-object progress. Older directory-lock writers
remain excluded through shared compatibility locks.

Local locks are stable sibling files named `<object>#0`, plus the directory's
`.spice-occ-lock` timestamp floor and `.spice-occ-lock#0` reservation lock. They
are hidden from object listings and must never be unlinked while writers exist.
Roots and live directory ancestry must not be moved, removed, or replaced.
Stop all store users and reopen stores after external directory changes so
cached ancestry cannot outlive the namespace it certifies.
The filename preserves the filesystem's own case and normalization rules.
Literal `#` names and existing directories at a lock-sibling name use the
directory barrier instead, including a directory at the reservation-lock
sibling, preserving valid existing objects. Their staged
uploads remain in the native numeric staging namespace. Reserved internal names
are rejected through case-equivalent spellings as well.

`put_immutable` is an explicit, idempotent create for exclusively immutable
namespaces. It returns no mutation version, accepts identical existing bytes,
and rejects different bytes. Locally it syncs staging before an atomic hard
link, and syncs matching existing objects and directory ancestry on retry.
Never mix this path with mutable updates, overwrites, renames or copies on the
same keys. Generic `PutMode::Create` still uses conditional publication.
Wrappers must forward both put and get option extensions. Immutable error
resolution requests a durability-confirming readback on local stores, including
when a wrapper failed before delivering the create. Matching bytes alone do
not establish durability. Headlog, lease, and state reads used as commit
evidence use the same local durability check, syncing the returned inode before
accepting it. Remote requests retain their existing semantics. Successfully synced ancestry is cached within the
store; every new object entry and every mutable timestamp floor still requires
its own sync.

### Supported Object Stores

| Store                | OCC Support | Notes                                                                     |
| -------------------- | ----------- | ------------------------------------------------------------------------- |
| Amazon S3            | ✅ Full      | Native conditional writes                                                 |
| Google Cloud Storage | ✅ Full      | Generation-based versioning                                               |
| Azure Blob Storage   | ✅ Full      | ETag-based                                                                |
| Local Filesystem     | ✅ Local     | Simulates conditional writes with an advisory lock file and ETag re-check |

## Design Principles

1. **Correctness over performance**: OCC ensures data integrity even under concurrent access
2. **No hidden state**: All state lives in the object store; cache is explicitly managed
3. **Explicit conflict handling**: Conflicts surface to the caller for domain-specific resolution
4. **No external coordination**: Remote stores use native conditional writes; local files use a lock file in the state directory
