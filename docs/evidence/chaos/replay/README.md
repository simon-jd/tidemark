# Mixed faults after the compaction changes

[Run 50560275564](https://github.com/simon-jd/tidemark/actions/runs/50560275564) used commit [`3c67a5328759aecf80935e2048a324c2340d5f44`](https://github.com/simon-jd/tidemark/commit/3c67a5328759aecf80935e2048a324c2340d5f44). The [workflow](../../../../.github/workflows/mixed.yml) assigned five consecutive seeds to each of six Ubuntu 24.04 runners. Each runner built the five-member system and harness with Go 1.27.1, linux/amd64, `GOAMD64=v1`, `CGO_ENABLED=1` and empty `GOFLAGS`. All processes within a trial shared one VM. No trial was retried.

Each seed has its own unmodified JSON report. The table identifies the original GitHub artifact ZIPs by SHA-256. Each archive digest was checked before extracting the reports. The operation counts in the job logs matched the files.

| Seeds and job | Completed calls | Acknowledged mutations | Artifact SHA-256 |
|---|---:|---:|---|
| [10001–10005](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027334) | 518,627 | 191,337 | `5f747dd13e1878f4ee30e32234ee0a5f1a2ecd89e39bcb419f9bbd672a56b5c9` |
| [10006–10010](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027396) | 682,980 | 252,743 | `50b483d21d416f3ab299f4bf134615861aeb7bf28dd1e89fb2a4eba669b9ae72` |
| [10011–10015](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027143) | 523,531 | 193,079 | `4e10d544119c47288b73f6536e7f5141c4766ab4b4561b2ac8d562de5165604d` |
| [10016–10020](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027365) | 355,865 | 131,930 | `c322211628ced8e21079cdf96c82c455b6882b3008274c32a1b5f4ae20c78cf0` |
| [10021–10025](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027348) | 564,652 | 208,985 | `808a6228b6989ec55611fef57e65e7e349ddad1d4f64aa05816dc7301a537d0a` |
| [10026–10030](https://github.com/simon-jd/tidemark/actions/runs/50560275564/job/156009027423) | 554,623 | 204,412 | `37ed4ccd9a4ad864f0cd81a9faa86f3653555fd976124c2f3554e95a75717bcc` |

The harness used the [original protocol](../README.md) with 16 clients, 25-second call deadlines, 180 seconds per seed, and no faults during the first or last 15 seconds. Each of the eight fault types ran twice per seed, in the original order. Live leader selection, pacing and proxy traffic vary. All 480 windows completed. The proxies dropped 8,000 reply frames and clients observed 39,481 transport retries. These retries are included in the enclosing logical call. Sixty simulated power cuts discarded 5,829 dirty bytes in total.

From the repository root, `python3 -B scripts/check_campaigns.py replay` checks the 30 recorded reports against the original seeds and fault sequences. To run all trials again, use `gh workflow run mixed.yml --ref main`. The live harness reruns Porcupine. The offline check validates the recorded outcomes and totals.
