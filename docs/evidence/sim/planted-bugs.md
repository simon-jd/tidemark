# Deliberate faults

Each build enables one compile-time mutation. All five builds ran seeds 1 through 2,000 with the same 200,000-event budget and fault generator as the passing baseline. Each seed stops at its own first failure. The first failing seed is the smallest numeric seed, independent of worker completion order. “Earlier” counts preceding seeds. The failed column includes every non-passing schedule, with individual reasons retained alongside the raw seed records.

| Mutation | First seed | Earlier | Event | First check | Failed / 2,000 | Data |
| --- | ---: | ---: | ---: | --- | ---: | --- |
| `vote_ignores_log` | 1 | 0 | 4416 | LeaderCompleteness | 2000 | [Counts](vote_ignores_log.json) · [Seeds](vote_ignores_log.jsonl.gz) |
| `commit_old_term` | 1 | 0 | 3648 | CurrentTermCommit | 1500 | [Counts](commit_old_term.json) · [Seeds](commit_old_term.jsonl.gz) |
| `no_truncate` | 1 | 0 | 10003 | DurableAppend | 2000 | [Counts](no_truncate.json) · [Seeds](no_truncate.jsonl.gz) |
| `vote_before_fsync` | 1 | 0 | 76 | DurableVote | 2000 | [Counts](vote_before_fsync.json) · [Seeds](vote_before_fsync.jsonl.gz) |
| `readindex_no_quorum` | 1 | 0 | 503 | ReadBarrier | 2000 | [Counts](readindex_no_quorum.json) · [Seeds](readindex_no_quorum.jsonl.gz) |

The vote and read guards detect an unsafe action before it must necessarily turn into two leaders or an observed stale value. The old-term check catches direct commitment by replica count. First failures are reported as observed. Diagnostic panics and liveness failures, if present, are classified separately in the counts.

~~~sh
TM_DATA=/path/to/scratch make sim-mutations
go test -v -tags tmbug_vote_ignores_log ./sim -run '^TestSim$' -args -seed=2 -events=200000
~~~

The tagged test is expected to fail. Remove the tag to replay the same starting seed with the corrected implementation. A mutation can change subsequent choices because it changes the event queue.

The old-term mutation triggered on 1,500 of 2,000 schedules. The remaining 500 schedules did not expose that path. The no-truncate run produced 1,941 conflicting commits, 45 invalid durable-append acknowledgements, 11 leader-completeness failures and 3 failures to settle. Counts classify each seed by its first observation. There were no checker timeouts in these controls. The request and application counters in a failed schedule are partial, so they are excluded from the aggregate workload claims.
