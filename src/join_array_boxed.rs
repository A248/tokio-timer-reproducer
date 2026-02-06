use crate::WakerNotify;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

pub struct JoinArray<const N: usize, F: Future> {
    /// All futures, initialized at creation. Some implies the future is incomplete
    futures: [Option<Pin<Box<F>>>; N],
    completions: [Option<F::Output>; N],
    waker_notify: Arc<WakerNotify>,
}

impl<const N: usize, F: Future> JoinArray<N, F> {
    pub fn new(futures: [F; N]) -> Self {
        Self {
            futures: futures.map(|fut| Some(Box::pin(fut))),
            completions: [const { None }; N],
            waker_notify: Arc::default(),
        }
    }
}

impl<const N: usize, F: Future> Unpin for JoinArray<N, F> {}

impl<const N: usize, F: Future> Future for JoinArray<N, F> {
    type Output = [F::Output; N];

    fn poll(mut self: Pin<&mut Self>, orig_cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            // Check if woken, if not then stop
            {
                let mut guard = self.waker_notify.0.lock().unwrap();
                let woken = mem::take(&mut guard.woken);
                if !woken {
                    break Poll::Pending;
                }
                guard.poll_waker = Some(orig_cx.waker().clone());
            }
            let notifying_waker = Waker::from(self.waker_notify.clone());
            let mut poll_cx = Context::from_waker(&notifying_waker);
            let mut all_complete = true;
            for idx in 0..N {
                if let Some(future) = &mut self.futures[idx] {
                    let poll_result = {
                        let pinned_fut = future.as_mut();
                        pinned_fut.poll(&mut poll_cx)
                    };
                    if let Poll::Ready(output) = poll_result {
                        // Completion. Mark output and de-initialize future
                        let drop_fut = mem::take(&mut self.futures[idx]);
                        self.completions[idx] = Some(output);
                        drop(drop_fut);
                    } else {
                        all_complete = false;
                    }
                }
            }
            if all_complete {
                let completions = mem::replace(&mut self.completions, [const { None }; N]);
                let outputs = completions.map(|completion| {
                    completion.expect("JoinArray Future polled after completion")
                });
                break Poll::Ready(outputs);
            }
            #[cfg(feature = "cooperative")]
            break Poll::Pending;
        }
    }
}

impl<const N: usize, F: Future> Drop for JoinArray<N, F> {
    fn drop(&mut self) {
        let mut guard = self.waker_notify.0.lock().unwrap();
        guard.poll_waker = None; // prevent reference cycles
    }
}
