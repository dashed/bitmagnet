# Spock models of the Rust rewrite

Models of the parts of the `process_torrent` handoff ([#16](https://github.com/dashed/bitmagnet/issues/16))
where the order of steps matters. They are written in [Spock](https://github.com/leostera/spock) 0.18.

```sh
spock check docs/dev/rust-rewrite/spec
```

Every model is graded against its `expect`. A `bug_` model breaks the design on purpose and must
fail, which shows that the rule can catch it. A `known_limit_` model reproduces a documented limit.

| Spec                    | Question                                                                                                 | Answer in the model                       |
| ----------------------- | -------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `queue_ownership.spock` | Does some consumer settle every kind of job through the rollout and back, in any order the guards allow? | Yes, once a rejected TMDB key is replaced |
| `sole_settlement.spock` | Can carving, splitting, a retry or a crash lose a torrent, or fail a good one?                           | No, with 3 torrents and up to 2 crashes   |

## What the broken variants show

- **Go off before sole, or sole off before Go is back:** the queue has no full consumer.
- **A worker image that ignores the sole switch:** a guard that reads only the setting passes, and
  the queue is still not served. Check the worker's startup line.
- **Split jobs inserted outside the settling transaction:** a crash between the two loses every torrent.
- **Splitting a job of one torrent:** the new job has the fingerprint of the row being settled, so
  `ON CONFLICT DO NOTHING` skips the insert and the torrent is lost. Such a job must fail instead.
- **Publishing the retry job after the settle:** a crash between the two loses the carved torrents.

## What the models leave out

- They check the design, not the code: nothing here runs the Rust or the Go.
- Time is not modelled, so neither is the choice of the 15-minute standby lag.
- `queue_ownership.spock` treats each switch as one step. In `sole_settlement.spock` a persist never
  fails, and there is one worker and no Go beside it.
