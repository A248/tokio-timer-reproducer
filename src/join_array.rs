use crate::WakerNotify;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::{mem, ptr};

pub struct JoinArray<const N: usize, F: Future> {
    /// All futures, initialized at creation, gradually de-initialized
    futures: [MaybeUninit<F>; N],
    /// Buffered outputs. FutureOngoing implies the future is 1.) initialized 2.) not complete
    completions: [Completion<F::Output>; N],
    waker_notify: Arc<WakerNotify>,
}

enum Completion<V> {
    FutureOngoing,
    Complete(V),
    Taken
}

impl<V> Completion<V> {
    fn is_ongoing(&self) -> bool {
        matches!(self, Completion::FutureOngoing)
    }
}

impl<const N: usize, F: Future> JoinArray<N, F> {
    pub fn new(futures: [F; N]) -> Self {
        Self {
            futures: futures.map(MaybeUninit::new),
            completions: [const { Completion::FutureOngoing }; N],
            waker_notify: Arc::default(),
        }
    }
}

impl<const N: usize, F: Future> Future for JoinArray<N, F> {
    type Output = [F::Output; N];

    fn poll(self: Pin<&mut Self>, orig_cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (mut futures, completions, waker_notify) = unsafe {
            // SAFETY
            // We keep the futures array pinned at all times
            let this = self.get_unchecked_mut();
            let futures = Pin::new_unchecked(&mut this.futures);
            (futures, &mut this.completions, &mut this.waker_notify)
        };
        loop {
            // Check if woken, if not then stop
            {
                let mut guard = waker_notify.0.lock().unwrap();
                let woken = mem::take(&mut guard.woken);
                if !woken {
                    break Poll::Pending;
                }
                guard.poll_waker = Some(orig_cx.waker().clone());
            }
            let notifying_waker = Waker::from(waker_notify.clone());
            let mut poll_cx = Context::from_waker(&notifying_waker);
            let mut all_complete = true;
            for idx in 0..N {
                unsafe {
                    // SAFETY
                    // We use the completion slot to track initialization state
                    if completions[idx].is_ongoing() {
                        // We keep the future pinned while polling it
                        let futures = futures.as_mut().get_unchecked_mut();
                        let future_ptr = &mut futures[idx];

                        let poll_result = {
                            let pinned_fut = Pin::new_unchecked(future_ptr.assume_init_mut());
                            pinned_fut.poll(&mut poll_cx)
                        };
                        if let Poll::Ready(output) = poll_result {
                            // Completion. Mark output and de-initialize future
                            completions[idx] = Completion::Complete(output);
                            // If drop panics, that's okay because completion slot tracks de-initialization
                            ptr::drop_in_place(future_ptr.as_mut_ptr());
                        } else {
                            all_complete = false;
                        }
                    }
                }
            }
            if all_complete {
                let completions = mem::replace(completions, [const { Completion::Taken }; N]);
                let outputs = completions.map(|completion| {
                    match completion {
                        Completion::FutureOngoing => unreachable!("All futures should be completed"),
                        Completion::Complete(output) => output,
                        Completion::Taken => panic!("JoinArray Future polled after completion")
                    }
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
        {
            let mut guard = self.waker_notify.0.lock().unwrap();
            guard.poll_waker = None; // prevent reference cycles
        }
        unsafe {
            // SAFETY
            // We keep the futures array pinned at all times
            drop_pinned(
                Pin::new_unchecked(&mut self.futures),
                &mut self.completions,
            );
        }
    }
}

unsafe fn drop_pinned<const N: usize, F: Future>(mut futures: Pin<&mut [MaybeUninit<F>; N]>, completions: &mut [Completion<F::Output>; N]) {
    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("panicking to abort program (uphold Drop guarantee for pinned data)");
        }
    }
    let panic_on_drop = PanicOnDrop;

    for idx in 0..N {
        unsafe {
            // SAFETY
            // We use the completion slot to track initialization state
            if completions[idx].is_ongoing() {
                let future = &mut futures.as_mut().get_unchecked_mut()[idx];
                // If this panics, we abort the program (PanicOnDrop gets dropped)
                ptr::drop_in_place(future.as_mut_ptr());
            }
        }
    }
    mem::forget(panic_on_drop);
}