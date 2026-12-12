import unittest

from supplement import verify_engine, verify_kills, verify_transfer


class TestSupplement(unittest.TestCase):
    def test_expected_kill_count_and_nearest_rank(self):
        records = [{"trial": i,"leader_killed": 1,"leader_elected": 3,
                    "revision": i, "until_ack_us":31-i} for i in range(1,31)]
        sample = dict(samples=records,p50_us=15,p95_us=29,max_us=30)
        verify_kills(sample)
        sample['p95_us'] = 28
        with self.assertRaises(ValueError):
            verify_kills(sample)
        sample.update(p95_us=29)
        records.pop()
        with self.assertRaises(ValueError):
            verify_kills(sample)

    def test_no_transfer_is_not_snapshot_catchup(self):
        data = dict(user_bytes=2**31,operations=8192,offline_us=300000000,until_applied_us=10,
                    snapshot_index=7000,target_index=8200,kv_sha256='a'*64,received_snapshot_bytes=1)
        verify_transfer(data)
        with self.assertRaises(ValueError):
            verify_transfer(dict(data,received_snapshot_bytes=0))
        with self.assertRaises(ValueError):
            verify_transfer(dict(data,offline_us=900000))

    def test_reject_incomplete_lookup(self):
        data = dict(backend="pebble", fill="fillrandom",seed=2,reads=100000,mib=1024,records=2**18,
                    batch=256,synced_batches=1024,gomaxprocs=2,user_bytes=2**30,fill_seconds=4,
                    fill_ops_per_s=2**16,verified_readrandom=100000,read_seconds=1,read_ops_per_s=100000,
                    sampled_peak_file_bytes=2**30,flush_seconds=0.1)
        verify_engine(data, "pebble", "fillrandom", 1024, 2)
        with self.assertRaises(ValueError):
            verify_engine(dict(data,verified_readrandom=99999), "pebble", "fillrandom", 1024, 2)

    def test_reject_incomplete_flush(self):
        stats = dict(BytesWritten=2**31,WALBytes=2**30,SSTBytes=2**30-16,ManifestBytes=16,
                     Sequence=2**18,DurableSequence=2**18,Pending=0)
        data = dict(backend="tidemark", fill="fillseq",seed=2,reads=0,mib=1024,records=2**18,
                    batch=256,synced_batches=1024,gomaxprocs=2,user_bytes=2**30,fill_seconds=4,
                    fill_ops_per_s=2**16,verified_readrandom=0, sampled_peak_file_bytes=2**30,
                    flush_seconds=0.1,tidemark=stats,write_amplification=2)
        verify_engine(data,"tidemark","fillseq",1024,2)
        with self.assertRaises(ValueError):
            verify_engine(dict(data,tidemark=dict(stats,Pending=1)),"tidemark","fillseq",1024,2)
