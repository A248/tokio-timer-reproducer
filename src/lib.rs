pub mod join_array;
pub mod join_array_boxed;

use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};

#[derive(Default)]
struct WakerNotify(Mutex<WakerNotifyInner>);

struct WakerNotifyInner {
    poll_waker: Option<Waker>,
    woken: bool
}

impl Default for WakerNotifyInner {
    fn default() -> Self {
        Self {
            poll_waker: None,
            woken: true // Needed for initial poll!
        }
    }
}

impl Wake for WakerNotify {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let poll_waker = {
            let mut guard = self.0.lock().unwrap();
            guard.woken = true;
            guard.poll_waker.take()
        };
        if let Some(waker) = poll_waker {
            waker.wake();
        }
    }
}

