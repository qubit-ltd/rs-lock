// =============================================================================
//    Copyright (c) 2025 - 2026 Haixing Hu.
//
//    SPDX-License-Identifier: Apache-2.0
//
//    Licensed under the Apache License, Version 2.0.
// =============================================================================
//! # Qubit Lock
//!
//! Lock utilities for the Qubit Rust libraries.
//!
//! The crate provides:
//!
//! - Data-independent synchronous RAII lock capabilities.
//! - Closure-based protected-data access capabilities.
//! - Optional asynchronous Tokio lock capabilities behind the `async-lock`
//!   feature.
//! - Standard-library monitors behind the optional `monitor` feature.
//! - parking_lot locks behind `parking-lot`, with parking_lot monitors
//!   available when `monitor` is also enabled.
//! - Tokio monitors behind the optional `async-monitor` feature.
//!
//! Public API items are re-exported from the crate root; the internal `lock`
//! and `monitor` modules are implementation details. Start with [`Lock`] for
//! synchronous lock acquisition. Use [`ExclusiveLock`] when generic code
//! needs mutual exclusion:
//!
//! ```rust
//! use qubit_lock::Lock;
//!
//! let lock = std::sync::Mutex::new(0);
//! let mut value = Lock::lock(&lock);
//! *value += 1;
//! assert_eq!(*value, 1);
//! ```
//!
//! Read-write locks expose explicit read and write modes through
//! [`ReadWriteLock`]:
//!
//! ```rust
//! use qubit_lock::{Lock, ReadWriteLock};
//!
//! let lock = std::sync::RwLock::new(0);
//! let read = lock.read_lock();
//! assert_eq!(*Lock::lock(&read), 0);
//! let write = lock.write_lock();
//! let mut value = Lock::lock(&write);
//! *value = 1;
//! drop(value);
//! assert_eq!(*Lock::lock(&read), 1);
//! ```
//!
//! Monitors provide closure-based access to protected data. `Monitor` and
//! `AsyncMonitor` combine state access, notification, and untimed predicate
//! waits. `TimedMonitor` and `AsyncTimedMonitor` additionally support
//! timeout-based waits:
//!
//! ```rust
//! # #[cfg(feature = "monitor")]
//! # {
//! use qubit_lock::StdMonitor;
//!
//! let monitor = StdMonitor::new(0);
//! monitor.with_write(|value| *value = 1);
//! assert_eq!(monitor.with_read(|value| *value), 1);
//! # }
//! ```
//!
//! A bounded queue can use monitor predicates for both producer and consumer
//! waits. Notifications happen after each state transition:
//!
//! ```rust
//! # #[cfg(all(feature = "monitor", feature = "parking-lot"))]
//! # {
//! use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};
//! use qubit_lock::{Monitor, ParkingLotMonitor};
//!
//! struct Queue<T> {
//!     items: VecDeque<T>,
//!     capacity: NonZeroUsize,
//!     closed: bool,
//! }
//!
//! let capacity = NonZeroUsize::new(1).expect("capacity is non-zero");
//! let queue = Arc::new(ParkingLotMonitor::new(Queue {
//!     items: VecDeque::new(),
//!     capacity,
//!     closed: false,
//! }));
//! let pushed = queue.wait_until(
//!     |state| state.closed || state.items.len() < state.capacity.get(),
//!     |state| {
//!         if state.closed {
//!             Err(7)
//!         } else {
//!             state.items.push_back(7);
//!             Ok(())
//!         }
//!     },
//! );
//! assert_eq!(pushed, Ok(()));
//! queue.notify_all();
//! let popped = queue.wait_until(
//!     |state| state.closed || !state.items.is_empty(),
//!     |state| state.items.pop_front(),
//! );
//! assert_eq!(popped, Some(7));
//! # }
//! ```
//!
//! `TimedMonitor` works with a controllable clock, so a timeout can be tested
//! without sleeping for its full duration:
//!
//! ```rust
//! # #[cfg(all(feature = "monitor", feature = "parking-lot"))]
//! # {
//! use std::{collections::VecDeque, sync::Arc, time::Duration};
//! use qubit_clock::{ManualMonotonicClock, MonotonicClock};
//! use qubit_lock::{ParkingLotMonitor, TimedMonitor, WaitTimeoutResult};
//!
//! let clock = ManualMonotonicClock::new_shared();
//! let queue = Arc::new(ParkingLotMonitor::with_timer(
//!     VecDeque::<i32>::new(),
//!     clock.new_timer(),
//! ));
//! let waiter_queue = Arc::clone(&queue);
//! let waiter = std::thread::spawn(move || {
//!     waiter_queue.wait_until_for(
//!         Duration::from_secs(16),
//!         |items| !items.is_empty(),
//!         |items| items.pop_front(),
//!     )
//! });
//! clock
//!     .advance_to_next_deadline_after_waiters(1, Duration::from_secs(1))
//!     .expect("waiter registers before clock advances");
//! assert!(matches!(
//!     waiter.join().expect("waiter finishes"),
//!     Ok(WaitTimeoutResult::TimedOut),
//! ));
//! # }
//! ```
//!
//! Tokio monitors support asynchronous predicate waits:
//!
//! ```rust
//! # #[cfg(feature = "async-monitor")]
//! # {
//! use std::{collections::VecDeque, num::NonZeroUsize, sync::Arc};
//! use qubit_lock::{AsyncConditionWaiter, AsyncMonitor, TokioMonitor};
//!
//! # #[tokio::main]
//! # async fn main() {
//! let capacity = NonZeroUsize::new(1).expect("capacity is non-zero");
//! let queue = Arc::new(TokioMonitor::current(VecDeque::<i32>::new()));
//! let worker_queue = Arc::clone(&queue);
//! let worker = tokio::spawn(async move {
//!     worker_queue
//!         .wait_until_async(|items| !items.is_empty(), |items| items.pop_front())
//!         .await
//! });
//! queue
//!     .with_write_notify_all_async(|items| items.push_back(capacity.get() as i32))
//!     .await;
//! assert_eq!(worker.await.expect("worker finishes"), Some(1));
//! # }
//! # }
//! ```
//!
//! The asynchronous data-lock and read/write-lock capabilities can wrap a
//! Tokio lock directly:
//!
//! ```rust
//! # #[cfg(feature = "async-lock")]
//! # {
//! use qubit_lock::AsyncDataLock;
//!
//! # #[tokio::main]
//! # async fn main() {
//! let values = tokio::sync::RwLock::new(vec![1, 2, 3]);
//! values.with_write(|items| items.push(4)).await;
//! let sum = values.with_read(|items| items.iter().sum::<i32>()).await;
//! assert_eq!(sum, 10);
//! # }
//! # }
//! ```
//!
//! ```rust
//! # #[cfg(feature = "async-lock")]
//! # {
//! use qubit_lock::{AsyncLock, AsyncReadWriteLock};
//!
//! # #[tokio::main]
//! # async fn main() {
//! let values = tokio::sync::RwLock::new(vec![1, 2]);
//! let write_mode = values.write_lock();
//! AsyncLock::lock(&write_mode).await.push(3);
//! let read_mode = values.read_lock();
//! assert_eq!(AsyncLock::lock(&read_mode).await.len(), 3);
//! # }
//! # }
//! ```
//!
//! A monitor deadline can be computed from its own clock and passed back to
//! that monitor:
//!
//! ```rust
//! # #[cfg(feature = "monitor")]
//! # {
//! use std::time::Duration;
//! use qubit_lock::{StdMonitor, WaitTimeoutResult};
//!
//! let monitor = StdMonitor::new(true);
//! let deadline = monitor
//!     .timer()
//!     .clock()
//!     .now()
//!     .checked_add(Duration::from_secs(1))
//!     .expect("short deadline is representable");
//! let result = monitor
//!     .wait_until_ready_with_deadline(deadline, |ready| *ready)
//!     .expect("deadline belongs to this monitor timer");
//! assert_eq!(result, WaitTimeoutResult::Ready(()));
//! # }
//! ```
//!
//! The asynchronous monitor offers the same deadline behavior:
//!
//! ```rust
//! # #[cfg(feature = "async-monitor")]
//! # {
//! use std::time::Duration;
//! use qubit_lock::{TokioMonitor, WaitTimeoutResult};
//!
//! # #[tokio::main]
//! # async fn main() {
//! let monitor = TokioMonitor::current(true);
//! let deadline = monitor
//!     .timer()
//!     .clock()
//!     .now()
//!     .checked_add(Duration::from_secs(1))
//!     .expect("short deadline is representable");
//! let result = monitor
//!     .wait_until_ready_with_deadline_async(deadline, |ready| *ready)
//!     .await
//!     .expect("deadline belongs to this monitor timer");
//! assert_eq!(result, WaitTimeoutResult::Ready(()));
//! # }
//! # }
//! ```
//!
//! Monitor predicates may also observe state stored outside the monitor, as
//! long as updates publish the state before notifying waiters:
//!
//! ```rust
//! # #[cfg(feature = "monitor")]
//! # {
//! use std::sync::{
//!     Arc,
//!     atomic::{AtomicBool, Ordering},
//! };
//! use qubit_lock::{Monitor, StdMonitor};
//!
//! let ready = Arc::new(AtomicBool::new(false));
//! let monitor = Arc::new(StdMonitor::new(()));
//! let waiter_ready = Arc::clone(&ready);
//! let waiter_monitor = Arc::clone(&monitor);
//! let waiter = std::thread::spawn(move || {
//!     waiter_monitor.wait_until_ready(|_| waiter_ready.load(Ordering::Acquire));
//! });
//! monitor.with_write_notify_all(|_| ready.store(true, Ordering::Release));
//! waiter.join().expect("waiter finishes");
//! assert!(ready.load(Ordering::Acquire));
//! # }
//! ```
//!
//! The same pattern works with an asynchronous monitor:
//!
//! ```rust
//! # #[cfg(feature = "async-monitor")]
//! # {
//! use std::sync::{
//!     Arc,
//!     atomic::{AtomicBool, Ordering},
//! };
//! use qubit_lock::{AsyncConditionWaiter, TokioMonitor};
//!
//! # #[tokio::main]
//! # async fn main() {
//! let ready = Arc::new(AtomicBool::new(false));
//! let monitor = Arc::new(TokioMonitor::current(()));
//! let waiter_ready = Arc::clone(&ready);
//! let waiter_monitor = Arc::clone(&monitor);
//! let waiter = tokio::spawn(async move {
//!     waiter_monitor
//!         .wait_until_ready_async(|_| waiter_ready.load(Ordering::Acquire))
//!         .await;
//! });
//! monitor
//!     .with_write_notify_all_async(|_| ready.store(true, Ordering::Release))
//!     .await;
//! waiter.await.expect("waiter finishes");
//! assert!(ready.load(Ordering::Acquire));
//! # }
//! # }
//! ```

mod lock;
#[cfg(feature = "monitor")]
mod monitor;
#[cfg(feature = "async-lock")]
pub use lock::AsyncDataLock;
#[cfg(feature = "async-lock")]
pub use lock::AsyncLock;
#[cfg(feature = "async-lock")]
pub use lock::AsyncReadLock;
#[cfg(feature = "async-lock")]
pub use lock::AsyncReadWriteLock;
#[cfg(feature = "async-lock")]
pub use lock::AsyncWriteLock;
pub use lock::DataLock;
pub use lock::ExclusiveLock;
pub use lock::Lock;
pub use lock::ReadLock;
pub use lock::ReadWriteLock;
pub use lock::TryLockError;
pub use lock::WriteLock;
#[cfg(all(feature = "loom-model", loom))]
#[doc(hidden)]
pub mod test_util;
#[cfg(feature = "async-monitor")]
pub use monitor::AsyncConditionWaiter;
#[cfg(feature = "async-monitor")]
pub use monitor::AsyncMonitor;
#[cfg(feature = "async-monitor")]
pub use monitor::AsyncTimedMonitor;
#[cfg(feature = "async-monitor")]
pub use monitor::AsyncTimeoutConditionWaiter;
#[cfg(feature = "monitor")]
pub use monitor::ConditionWaiter;
#[cfg(feature = "monitor")]
pub use monitor::Monitor;
#[cfg(feature = "monitor")]
pub use monitor::Notifier;
#[cfg(all(feature = "monitor", feature = "parking-lot"))]
pub use monitor::ParkingLotMonitor;
#[cfg(all(feature = "monitor", feature = "parking-lot"))]
pub use monitor::ParkingLotMonitorGuard;
#[cfg(feature = "async-monitor")]
pub use monitor::SharedAsyncMonitor;
#[cfg(feature = "monitor")]
pub use monitor::SharedMonitor;
#[cfg(feature = "monitor")]
pub use monitor::StdMonitor;
#[cfg(feature = "monitor")]
pub use monitor::StdMonitorGuard;
#[cfg(feature = "monitor")]
pub use monitor::TimedMonitor;
#[cfg(feature = "monitor")]
pub use monitor::TimeoutConditionWaiter;
#[cfg(feature = "async-monitor")]
pub use monitor::TokioMonitor;
#[cfg(feature = "monitor")]
pub use monitor::WaitTimeoutResult;
#[cfg(feature = "monitor")]
pub use monitor::WaitTimeoutStatus;
