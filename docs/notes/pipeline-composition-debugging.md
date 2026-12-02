# Debugging pipeline composition failures

## What failed

`TestCh01_Pipeline_Composition` expected five even squares but received only `[4]`. The stages produced values, but `pipeline.Drain` read only one item: its `select` handled a single receive and then returned. That left upstream sends blocked, which also caused the goroutine-leak check to fail.

The fix is for `Drain` to keep receiving in a loop, appending each item until the input closes or the context is cancelled. On cancellation it returns the values collected so far along with `ctx.Err()`.

## How to investigate similar failures

1. Run the smallest failing test first, with race detection when concurrency is involved:

   ```sh
   go test ./internal/pipeline -run '^TestCh01_Pipeline_Composition$' -race -v
   ```

2. Compare the observed values with the expected values. If only the first value arrives, check whether a consumer returns after one receive instead of draining the channel.
3. Trace the data path from the consumer back toward the source. Check each stage's contract: keep reading until input closes or cancellation occurs; use cancellation-aware selects for blocking sends and receives; close outputs only after all senders finish.
4. Treat a goroutine-leak report as a clue. Run with a timeout to capture a goroutine dump, then inspect the reported blocked send or receive to identify which stage stopped making progress.
5. Add or use tests that check the full result set, channel closure, and cancellation behavior. Re-run the focused test, then the package suite.

For pipelines that can stop consuming early, ensure they cancel the shared context; otherwise upstream stages may correctly remain blocked applying back-pressure.
