use std::future::{poll_fn, Future};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
};
use std::task::Poll;

use tokio::runtime::Builder;
use tokio::sync::{oneshot, Semaphore};

use crate::run_codec;

#[test]
fn cancelled_waiter_never_launches_codec() {
    let started = Arc::new(AtomicBool::new(false));
    let codec_started = Arc::clone(&started);
    Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let slots = Arc::new(Semaphore::new(1));
            let held = Arc::clone(&slots).acquire_owned().await.unwrap();
            let mut job = Box::pin(run_codec(&slots, move || {
                codec_started.store(true, Ordering::Relaxed);
            }));

            poll_fn(|context| {
                assert!(job.as_mut().poll(context).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(job);
            drop(held);

            assert_eq!(slots.available_permits(), 1);
        });
    assert!(!started.load(Ordering::Relaxed));
}

#[test]
fn cancelled_caller_leaves_permit_with_running_codec() {
    Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let slots = Arc::new(Semaphore::new(1));
            let worker_slots = Arc::clone(&slots);
            let (started_tx, started_rx) = oneshot::channel();
            let (release_tx, release_rx) = mpsc::channel::<()>();

            let job = tokio::spawn(async move {
                run_codec(&worker_slots, move || {
                    started_tx.send(()).unwrap();
                    // Dropping the sender releases the worker, including on panic.
                    let _ = release_rx.recv();
                })
                .await
            });

            started_rx.await.unwrap();
            job.abort();
            assert!(job.await.unwrap_err().is_cancelled());
            assert_eq!(slots.available_permits(), 0);

            drop(release_tx);
            let released = Arc::clone(&slots).acquire_owned().await.unwrap();
            drop(released);
            assert_eq!(slots.available_permits(), 1);
        });
}
