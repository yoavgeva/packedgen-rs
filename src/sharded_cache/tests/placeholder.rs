//! Loads through a placeholder guard.

use super::*;
use std::pin::pin;

#[test]
fn a_placeholder_guard_inserts_and_others_time_out_meanwhile() -> TestResult {
    let cache = ShardedCache::<u64, u64>::new(100);
    cache.insert(1, 10);
    assert!(matches!(
        cache.get_value_or_guard(&1, None),
        GuardResult::Value(10)
    ));
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&2, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    assert_eq!(*guard.key(), 2);
    // A zero timeout never waits: the guard is held on this thread.
    assert!(matches!(
        cache.get_value_or_guard(&2, Some(Duration::ZERO)),
        GuardResult::Timeout
    ));
    assert!(guard.insert(20));
    assert_eq!(cache.get(&2), Some(20));
    assert!(matches!(
        cache.get_value_or_guard(&2, Some(Duration::ZERO)),
        GuardResult::Value(20)
    ));
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

#[test]
fn a_dropped_placeholder_guard_hands_the_key_to_a_waiter() -> TestResult {
    let cache = ShardedCache::<u64, u64>::new(100);
    let flag = Arc::new(WakeFlag::default());
    let waker = Waker::from(Arc::clone(&flag));
    let mut context = Context::from_waker(&waker);
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&3, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    let mut waiter = pin!(cache.get_value_or_guard_async(&3));
    assert!(waiter.as_mut().poll(&mut context).is_pending(), "it waits");
    drop(guard);
    assert!(flag.take(), "abandoning the guard wakes the waiter");
    let Poll::Ready(Err(next)) = waiter.as_mut().poll(&mut context) else {
        return Err("the waiter takes the guard".into());
    };
    assert!(next.insert(30));
    let mut hit = pin!(cache.get_value_or_guard_async(&3));
    assert!(matches!(
        hit.as_mut().poll(&mut context),
        Poll::Ready(Ok(30))
    ));
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn callers_wait_for_a_placeholder_guard_or_their_timeout() -> TestResult {
    let cache = Arc::new(ShardedCache::<u64, u64>::new(100));
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&4, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    let started = Instant::now();
    assert!(matches!(
        cache.get_value_or_guard(&4, Some(Duration::from_millis(30))),
        GuardResult::Timeout
    ));
    assert!(started.elapsed() >= Duration::from_millis(30), "it waited");
    let loader = {
        let cache = Arc::clone(&cache);
        thread::spawn(move || cache.get_or_insert_with(&4, || 41))
    };
    let waiter = {
        let cache = Arc::clone(&cache);
        thread::spawn(move || match cache.get_value_or_guard(&4, None) {
            GuardResult::Value(value) => Some(value),
            _ => None,
        })
    };
    wait_for_waiters(&cache, 4, 2)?;
    assert!(guard.insert(40));
    let value = loader.join().map_err(|_| "the loader panicked")?;
    assert_eq!(value, 40, "the guard loads");
    let value = waiter.join().map_err(|_| "the waiter panicked")?;
    assert_eq!(value, Some(40), "the guard's value");
    Ok(())
}

#[test]
fn placeholder_guards_and_their_futures_are_send() -> TestResult {
    fn assert_send<T: Send>(_: &T) {}
    let cache = ShardedCache::<u64, String>::new(100);
    let waiting = cache.get_value_or_guard_async(&1);
    assert_send(&waiting);
    let Err(guard) = block_on(waiting) else {
        return Err("a missing key hands its caller the guard".into());
    };
    assert_send(&guard);
    assert!(guard.insert("one".to_owned()));
    Ok(())
}
