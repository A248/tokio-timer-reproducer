use std::hint::black_box;
use std::time::Duration;
use tokio::runtime::{Runtime, Builder};
use tokio::time::sleep;

async fn sleep_fut() -> u32 {
    sleep(Duration::from_micros(1)).await;
    2
}

fn reproduce_join_array_boxed<const N: usize>(runtime: &Runtime) {
    let futures = [(); N].map(|_| sleep_fut());
    let join_array_boxed = livelock_reproducer::join_array_boxed::JoinArray::new(futures);
    runtime.block_on(async {
        black_box(join_array_boxed.await);
    })
}

fn reproduce_join_array<const N: usize>(runtime: &Runtime) {
    let futures = [(); N].map(|_| sleep_fut());
    let join_array = livelock_reproducer::join_array::JoinArray::new(futures);
    runtime.block_on(async {
        black_box(join_array.await);
    })
}

fn main() {
    #[cfg(feature = "cooperative")]
    println!("Cooperative mode is enabled");
    let runtime = Builder::new_multi_thread().enable_time().build().unwrap();
    fn reproduce_size<const N: usize>(runtime: &Runtime) {
        println!("Starting runs for size {}...", N);
        for idx in 0..1_024 {
            if idx % 128 == 0 {
                println!("Advanced to index {}", idx);
            }
            reproduce_join_array_boxed::<N>(runtime);
            //reproduce_join_array::<N>(runtime);
        }
    }
    reproduce_size::<64>(&runtime);
    reproduce_size::<128>(&runtime);
    reproduce_size::<256>(&runtime);
    reproduce_size::<512>(&runtime);
    reproduce_size::<1024>(&runtime);
    println!("All runs passed");
}
