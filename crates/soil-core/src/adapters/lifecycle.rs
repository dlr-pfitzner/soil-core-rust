use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

pub(crate) type OnCloseCallback = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
pub(crate) struct Lifecycle {
    closed: AtomicBool,
    callbacks: Mutex<Vec<OnCloseCallback>>,
    notify: Notify,
}

impl Lifecycle {
    pub(crate) fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.notify.notify_waiters();
        let callbacks = {
            let mut registered = self.callbacks.lock().expect("close callback lock poisoned");
            std::mem::take(&mut *registered)
        };
        for callback in callbacks {
            let _ = catch_unwind(AssertUnwindSafe(|| callback()));
        }
    }

    pub(crate) fn on_close(&self, callback: Option<OnCloseCallback>) {
        if self.is_open() {
            let mut registered = self.callbacks.lock().expect("close callback lock poisoned");
            match callback {
                Some(callback) => registered.push(callback),
                None => registered.clear(),
            }
            return;
        }
        if let Some(callback) = callback {
            let _ = catch_unwind(AssertUnwindSafe(|| callback()));
        }
    }

    pub(crate) async fn notified(&self) {
        if !self.is_open() {
            return;
        }
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_open() {
            return;
        }
        notified.await;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Lifecycle;

    #[tokio::test]
    async fn close_before_wait_is_not_missed() {
        let lifecycle = Lifecycle::default();
        lifecycle.close();
        tokio::time::timeout(Duration::from_secs(1), lifecycle.notified())
            .await
            .unwrap();
    }
}
