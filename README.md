
Reproducer for the livelock described in https://github.com/tokio-rs/tokio/issues/7883

Run the reproducer with

```
cargo run --release
```

To verify that runtime starvation is what causes an outright livelock, enable cooperation. With the following command, all runs should pass:

```
cargo run --release --features cooperative
```

### Ingredients

* Combinator starves the runtime by adopting an eager polling policy
* Timers assume that using yields will "escape" the combinator (see Tokio issue)
* The Tokio multithreaded flavor is used (`Builder::new_multi_thread()`). The livelock can't be reproduced with the single-threaded flavor.
