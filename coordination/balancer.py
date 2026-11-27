"""Load-based split / merge decisions (owner: Aymane).

STUB: does nothing yet.
TODO(Aymane): every 2 s read store.load_stats(); if an event I own exceeds
config.SPLIT_THRESHOLD, send /map/split_request to the coordinator;
if below config.MERGE_THRESHOLD and the event is split, request a MERGE.
"""


def start():
    pass
