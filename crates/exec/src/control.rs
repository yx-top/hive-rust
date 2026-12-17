//! Cooperative cancellation and deadlines inherited by execution on the current thread.
use std::{
    cell::RefCell,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    Cancelled,
    TimedOut,
}

#[derive(Debug)]
pub struct Stopped(pub StopReason);
impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            StopReason::Cancelled => "query cancelled",
            StopReason::TimedOut => "query timed out",
        })
    }
}
impl std::error::Error for Stopped {}

#[derive(Clone)]
pub struct Control(Arc<State>);
struct State {
    stop: AtomicU8,
    started: Instant,
    timeout: Option<Duration>,
}

impl Control {
    pub fn new(timeout: Option<Duration>) -> Self {
        Self(Arc::new(State {
            stop: AtomicU8::new(0),
            started: Instant::now(),
            timeout,
        }))
    }
    pub fn cancel(&self) {
        let _ = self.status();
        let _ = self
            .0
            .stop
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
    }
    pub fn status(&self) -> Option<StopReason> {
        if self
            .0
            .timeout
            .is_some_and(|limit| self.0.started.elapsed() >= limit)
        {
            let _ = self
                .0
                .stop
                .compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire);
        }
        match self.0.stop.load(Ordering::Acquire) {
            1 => Some(StopReason::Cancelled),
            2 => Some(StopReason::TimedOut),
            _ => None,
        }
    }
    /// Call only after a statement's side effects have successfully committed.
    /// Committed work wins over a stop request racing with its final publication.
    pub fn mark_committed(&self) {
        self.0.stop.store(3, Ordering::Release);
    }
    pub fn is_committed(&self) -> bool {
        self.0.stop.load(Ordering::Acquire) == 3
    }
    pub fn check(&self) -> anyhow::Result<()> {
        match self.status() {
            Some(reason) => Err(Stopped(reason).into()),
            None => Ok(()),
        }
    }
}

thread_local! { static CURRENT: RefCell<Option<Control>> = const { RefCell::new(None) }; }

/// Install a control for a scope, restoring the previous scope even during unwinding.
pub fn with_control<T>(control: Control, action: impl FnOnce() -> T) -> T {
    struct Restore(Option<Control>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT.with(|current| *current.borrow_mut() = self.0.take());
        }
    }
    let previous = CURRENT.with(|current| current.borrow_mut().replace(control));
    let _restore = Restore(previous);
    action()
}

/// Call at bounded intervals in scans, joins, sort comparisons and before publishing writes.
pub fn checkpoint() -> anyhow::Result<()> {
    CURRENT.with(|current| match &*current.borrow() {
        Some(control) => control.check(),
        None => Ok(()),
    })
}

/// Record successful DDL/DML/USE publication in the current execution scope.
pub fn mark_committed() {
    CURRENT.with(|current| {
        if let Some(control) = &*current.borrow() {
            control.mark_committed();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cancellation_is_shared_and_scope_is_restored_after_unwind() {
        let control = Control::new(None);
        let other = control.clone();
        other.cancel();
        let result = std::panic::catch_unwind(|| {
            with_control(control, || {
                assert_eq!(
                    checkpoint()
                        .unwrap_err()
                        .downcast_ref::<Stopped>()
                        .unwrap()
                        .0,
                    StopReason::Cancelled
                );
                panic!("exercise scope restoration");
            })
        });
        assert!(result.is_err());
        assert!(checkpoint().is_ok());
    }
    #[test]
    fn expired_deadline_retains_timeout_reason_after_cancel() {
        let control = Control::new(Some(Duration::ZERO));
        control.cancel();
        assert_eq!(control.status(), Some(StopReason::TimedOut));
    }
    #[test]
    fn committed_publication_wins_over_late_cancellation_or_deadline() {
        let control = Control::new(Some(Duration::ZERO));
        assert_eq!(control.status(), Some(StopReason::TimedOut));
        with_control(control.clone(), mark_committed);
        control.cancel();
        assert!(control.is_committed());
        assert!(control.check().is_ok());
        assert_eq!(control.status(), None);
    }
}
