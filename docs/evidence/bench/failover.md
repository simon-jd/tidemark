# Recovery on a three-node cluster

## Time to the next acknowledged write

Over [30 leader kills](failover.json), nearest-rank **p50 was 1,397.083 ms, p95 was 1,910.414 ms and the maximum was 2,014.033 ms**. These times include election, client rerouting and the replacement leader's first successful write. They do not measure election time in isolation.

One registered client issued a new value for the same key immediately after sending SIGKILL. The measurement began at signal dispatch. After receiving the acknowledgement, the driver checked the value and exact version with a linearizable read, restarted the killed process and waited for all three nodes to apply the write. The next trial started only after this verification. The 100 ms tick and randomized 10–20 tick election settings were unchanged.

| Trial | Killed | Elected | Revision | Until acknowledgement (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 3 | 1 | 1,692.283 |
| 2 | 3 | 1 | 2 | 1,294.083 |
| 3 | 1 | 3 | 3 | 1,100.334 |
| 4 | 3 | 2 | 4 | 1,299.850 |
| 5 | 2 | 3 | 5 | 1,606.887 |
| 6 | 3 | 1 | 6 | 2,014.033 |
| 7 | 1 | 2 | 7 | 1,196.849 |
| 8 | 2 | 1 | 8 | 1,097.276 |
| 9 | 1 | 3 | 9 | 1,910.414 |
| 10 | 3 | 1 | 10 | 1,397.083 |
| 11 | 1 | 2 | 11 | 1,195.806 |
| 12 | 2 | 1 | 12 | 1,703.555 |
| 13 | 1 | 3 | 13 | 1,199.087 |
| 14 | 3 | 2 | 14 | 1,196.438 |
| 15 | 2 | 3 | 15 | 1,401.820 |
| 16 | 3 | 1 | 16 | 1,293.942 |
| 17 | 1 | 3 | 17 | 1,815.370 |
| 18 | 3 | 1 | 18 | 1,603.265 |
| 19 | 1 | 3 | 19 | 1,094.028 |
| 20 | 3 | 1 | 20 | 1,894.873 |
| 21 | 1 | 2 | 21 | 1,503.001 |
| 22 | 2 | 1 | 22 | 1,706.764 |
| 23 | 1 | 2 | 23 | 1,092.763 |
| 24 | 2 | 1 | 24 | 1,189.911 |
| 25 | 1 | 3 | 25 | 1,095.808 |
| 26 | 3 | 1 | 26 | 1,908.995 |
| 27 | 1 | 2 | 27 | 1,126.794 |
| 28 | 2 | 1 | 28 | 1,504.232 |
| 29 | 1 | 2 | 29 | 1,803.778 |
| 30 | 2 | 3 | 30 | 1,404.089 |

## Follower catch-up

Follower 3 was offline for 300.000316 s. The surviving pair accepted 8,192 unique keys with 256 KiB values, totaling 2,147,483,648 bytes (2 GiB) of user values. After restart the follower reached applied index 8,194 in **5.989926 s**. Its snapshot index was 8,066. The InstallSnapshot receiver counted **2,114,837,765 payload bytes**. Transport framing and the remaining replicated log entries are outside this counter.

The driver polled for the target index after starting the process. It separately compared the revision and KV digests on the leader and restored follower. Their SHA-256 was `ea693ed153dfb33677ca9a1bbef364b95617e6a586dd972feb9993c6e346da33`. [Raw observation](catchup.json).

## Reproduce

Follow the [protocol](PREREG.md). From the repository root, run `make -C bench build`. With `TM_DATA` pointing to the scratch disk, run `GOMAXPROCS=4 bin/recovery -bin bin -mode failover` and `GOMAXPROCS=4 bin/recovery -bin bin -mode catchup` separately. Collect stdout as `failover.json` and `catchup.json`. Run `python3 bench/supplement.py recovery /path/to/records` to verify and regenerate this page.

This is one host, one shared NVMe and loopback networking. Killing a process leaves the kernel page cache intact. The catch-up experiment has one observation.
