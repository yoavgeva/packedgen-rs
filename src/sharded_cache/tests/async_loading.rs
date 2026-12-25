//! Loads awaited rather than blocked on.

use super::*;
use std::pin::pin;

/// Pending once, then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        context.waker().wake_by_ref();
        Poll::Pending
    }
}

#[test]
fn async_loads_are_send_and_hit_without_loading() -> TestResult {
    fn assert_send<T: Send>(_: &T) {}
    let cache = ShardedCache::<u64, String>::new(100);
    let load = cache.get_or_insert_async(&1, async { "one".to_owned() });
    assert_send(&load);
    let try_load =
        cache.get_or_try_insert_async(&2, async { Ok::<_, std::io::Error>("two".to_owned()) });
    assert_send(&try_load);
    assert_eq!(block_on(load), "one");
    assert_eq!(block_on(try_load)?, "two");
    let hit = cache.get_or_insert_async(&1, async { "loaded again".to_owned() });
    assert_eq!(block_on(hit), "one", "a hit never loads");
    Ok(())
}

#[test]
fn a_dropped_async_load_wakes_and_hands_the_key_to_a_waiter() {
    // One thread: the leader is polled into its load and dropped there,
    // as a cancelled task would be.
    let cache = ShardedCache::<u64, u64>::new(100);
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    let mut context = Context::from_waker(&waker);
    let mut leader = Box::pin(cache.get_or_insert_async(&3, std::future::pending()));
    assert!(leader.as_mut().poll(&mut context).is_pending());
    let mut waiter = pin!(cache.get_or_insert_async(&3, async { 30 }));
    assert!(waiter.as_mut().poll(&mut context).is_pending(), "it waits");
    let mut dropped = Box::pin(cache.get_or_insert_async(&3, async { 31 }));
    assert!(dropped.as_mut().poll(&mut context).is_pending());
    drop(dropped);
    assert!(!flag.take());
    drop(leader);
    assert!(flag.take(), "abandoning the load wakes its waiter");
    assert_eq!(waiter.as_mut().poll(&mut context), Poll::Ready(30));
    assert_eq!(cache.get(&3), Some(30));
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
}

#[test]
fn async_waiters_dropped_mid_load_free_their_waker_slots() {
    // Waiters that give up and retry while one load runs, as under an
    // executor's timeout, the oldest dropping first.
    let cache = ShardedCache::<u64, u64>::new(100);
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    let mut context = Context::from_waker(&waker);
    let mut leader = Box::pin(cache.get_or_insert_async(&5, std::future::pending()));
    assert!(leader.as_mut().poll(&mut context).is_pending());
    let mut waiting = VecDeque::new();
    for _ in 0..1_000 {
        let mut waiter = Box::pin(cache.get_or_insert_async(&5, async { 50 }));
        assert!(waiter.as_mut().poll(&mut context).is_pending());
        waiting.push_back(waiter);
        if waiting.len() > 2 {
            waiting.pop_front();
        }
    }
    let lane = &cache.flights[cache.shard_index(cache.hash(&5))];
    let wakers = lane.0.lock()[0].progress.lock().wakers.len();
    assert!(
        wakers <= 3,
        "{wakers} waker slots for three waiters at most"
    );
    drop(leader);
    for mut waiter in waiting {
        assert!(matches!(
            waiter.as_mut().poll(&mut context),
            Poll::Ready(50)
        ));
    }
}

#[test]
fn a_failed_async_load_returns_its_error_and_hands_the_key_on() {
    let cache = ShardedCache::<u64, u64>::new(100);
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    let mut context = Context::from_waker(&waker);
    let mut leader = pin!(cache.get_or_try_insert_async(&4, async {
        YieldOnce(false).await;
        Err("the load fails")
    }));
    assert!(leader.as_mut().poll(&mut context).is_pending());
    let mut waiter = pin!(cache.get_or_try_insert_async(&4, async { Ok::<_, &str>(40) }));
    assert!(waiter.as_mut().poll(&mut context).is_pending());
    flag.take();
    assert_eq!(
        leader.as_mut().poll(&mut context),
        Poll::Ready(Err("the load fails"))
    );
    assert!(flag.take(), "the failure wakes the waiter");
    assert_eq!(waiter.as_mut().poll(&mut context), Poll::Ready(Ok(40)));
    assert_eq!(cache.get(&4), Some(40));
}
