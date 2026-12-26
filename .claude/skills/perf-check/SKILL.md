---
name: perf-check
description: Measure whether a change makes clipstream faster or slower, against a base commit. Use before finishing any change to clipstream other than the command line, when asked to optimise something, and before stating any performance figure.
---

# Performance check

1. **Pick the base**: `origin/main`, or `HEAD` for uncommitted work on top of it.
2. **Run** it with nothing else heavy running, tests included:

   ```bash
   python3 benchmarks/run.py --against <base>
   ```

   It takes about two minutes and never touches the real clipboard. Exit status 1 means a
   metric got worse than its threshold.
3. **Confirm surprises.** Repeat any `WORSE`, and any gain you want to claim, with
   `--rounds 7`. If the two runs disagree, it is noise: say so. If only `/poll` rows
   moved, with as many writes as before, the polling of the two ends may just have got
   in step, and more rounds won't tell. Use `--jitter 20 --scale 2 --rounds 15` for
   those (some 6 minutes: run it in the background). That is noisy: with fewer rounds,
   equal versions often differ by more than the limit.
4. **Explain the result** through the operation counts. `reads` and `writes` are what a
   real clipboard charges for; a speed change without a change in either comes from
   waiting or CPU.
5. **Decide.** Fix or revert a confirmed regression. If it buys correctness, keep it, but
   tell the user the cost and let them decide.

Report base and new numbers for the metrics that moved, and say that they come from a
modelled clipboard (50 ms per operation).

## When optimising

- Measure first, and write down which metric should move and why.
- One change at a time. Drop those that do not show up in the numbers.
- If the benchmark has no scenario for the case, add one to `TRANSFERS` first.
- What the model leaves out: process start-up of `wl-copy`/`xclip`, sync delay between two
  clipboards, other programs using the clipboard. Do not claim gains there from it.
- If figures quoted in `docs/performance.md` and `README.md` changed, update them.
