import json

from tools.partition_invariant import KeyObservation as K
from tools.partition_invariant import check_partition_invariant


def key(i):
    return json.dumps({"order_id": i}, separators=(",", ":"))


def lifecycle(i, partition, start_offset, lsns):
    return [K(key(i), partition, start_offset + n, lsn) for n, lsn in enumerate(lsns)]


def test_clean_stream():
    recs = lifecycle(1, 0, 0, [10, 20, 30, 40]) + lifecycle(2, 3, 0, [11, 21])
    r = check_partition_invariant(recs)
    assert r.clean and r.keys == 2 and r.key_fields == {"order_id"}


def test_key_split_across_partitions_breaks_invariant():
    recs = lifecycle(1, 0, 0, [10, 20]) + [K(key(1), 4, 0, 30)]
    r = check_partition_invariant(recs)
    assert not r.partition_invariant_ok and r.multi_partition_keys[key(1)] == {0, 4}


def test_duplicates_and_stale_replays_reported_separately():
    dup = lifecycle(1, 0, 0, [10, 20]) + [K(key(1), 0, 2, 20)]
    stale = lifecycle(2, 1, 0, [10, 20, 30]) + [K(key(2), 1, 3, 20)]
    r = check_partition_invariant(dup + stale)
    assert r.partition_invariant_ok
    assert key(1) in r.duplicate_lsn_keys and key(2) in r.lsn_regression_keys and key(2) in r.duplicate_lsn_keys


def test_interleaved_consumption_order_is_fine():
    recs = lifecycle(1, 0, 0, [10, 20, 30])
    r = check_partition_invariant(list(reversed(recs)))
    assert r.clean
