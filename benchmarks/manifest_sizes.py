"""Model v5 root bytes with one append per fragment and no maintenance."""

import json
from pathlib import Path


def layout(fragments, leaf, fanout):
    """Return total and peak root bytes, snapshot PUTs and deepest snapshot."""
    if fragments < 0 or leaf < 1 or fanout < 2:
        raise ValueError("expected fragments >= 0, leaf >= 1 and fanout >= 2")
    total = peak = snapshots = tail = 0
    levels = [0]
    while fragments:
        # Each append can publish one snapshot. As in generate_snapshot,
        # a full parent takes precedence over moving the oldest direct leaf.
        full = next((i for i in reversed(range(len(levels))) if levels[i] >= fanout), None)
        if full is not None:
            levels[full] -= fanout
            if full + 1 == len(levels):
                levels.append(0)
            levels[full + 1] += 1
            snapshots += 1
        elif tail >= leaf:
            tail -= leaf
            levels[0] += 1
            snapshots += 1

        # Count all appends up to the next rollover together. The 110 bytes
        # include writer "producer", the first direct sequence and CRC32.
        steps = 1 if max(levels) >= fanout else min(fragments, max(1, leaf - tail))
        base = 110 + 49 * sum(levels)
        total += steps * base + 48 * (steps * tail + steps * (steps + 1) // 2)
        tail += steps
        peak = max(peak, base + 48 * tail)
        fragments -= steps
    return total, peak, snapshots, len(levels) if snapshots else 0


if __name__ == "__main__":
    path = Path(__file__).resolve().parents[1] / "tests/s3_AA_construct_garbage/MANIFEST"
    last = json.loads(path.read_bytes())["fragments"][-1]["seq_no"]
    print("fragments leaf fanout manifest_bytes largest snapshot_puts depth")
    for size, fanout in [(256, 1846), (128, 1846), (128, 128), (128, 64), (64, 128)]:
        print(last, size, fanout, *layout(last, size, fanout))
