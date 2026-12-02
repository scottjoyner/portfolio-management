#!/usr/bin/env python3
"""Murphy decomposition of harness Brier scores: BS = REL - RES + UNC + WBV.

Input: per-window pairs dumped by run-sentiment-decision-harness.mjs
--dump-pairs (index, y, p_base, p_aug, p_oracle, score, confidence).

For each arm (baseline, sentiment-augmented, oracle-on-same-windows):
  REL (reliability) = mean_k (f_k - o_k)^2   lower is better calibrated
  RES (resolution)  = mean_k (o_k - ybar)^2  higher discriminates better
  UNC (uncertainty) = ybar (1 - ybar)         irreducible base-rate term
  WBV (within-bin variance) = mean (f_i - f_k)^2  vanishes as bins narrow
  COV (within-bin forecast-outcome covariance term)
      = 2 * mean_k mean_{i in k} (f_i - f_k)(o_k - y_i)
      vanishes iff forecasts are constant within bins; nonzero means
      sub-bin-scale discrimination exists

Identities verified, not assumed: UNC must match across arms (same windows),
and REL - RES + UNC + WBV + COV must reproduce each arm's mean Brier.

The interesting number is the DELTA attribution:
  dBS = dREL - dRES + dWBV + dCOV  (UNC cancels on paired windows)

dBS < 0 via dREL < 0 means the tilt improved calibration; via dRES > 0 means
it sharpened discrimination. A 2000-resample paired bootstrap on dBS
quantifies whether the headline delta is distinguishable from noise.
"""
import json
import math
import random
import sys

N_BINS = (10, 5)
BOOTSTRAP_B = 2000
BOOTSTRAP_SEED = 7


def load(path):
    rows = [json.loads(l) for l in open(path) if l.strip()]
    for r in rows:
        assert r["y"] in (0, 1), r
    return rows


def decompose(pairs, n_bins):
    """pairs: [(p, y)]. Returns dict with REL/RES/UNC/BS + per-bin detail."""
    n = len(pairs)
    ybar = sum(y for _, y in pairs) / n
    width = 1.0 / n_bins
    bins = [[] for _ in range(n_bins)]
    for p, y in pairs:
        k = min(int(p / width), n_bins - 1)
        bins[k].append((p, y))
    rel = res = wbv = cov = 0.0
    detail = []
    for k, b in enumerate(bins):
        if not b:
            detail.append((k, 0, None, None))
            continue
        fk = sum(p for p, _ in b) / len(b)
        ok = sum(y for _, y in b) / len(b)
        w = len(b) / n
        rel += w * (fk - ok) ** 2
        res += w * (ok - ybar) ** 2
        wbv += sum((p - fk) ** 2 for p, _ in b) / n
        cov += 2 * sum((p - fk) * (ok - y) for p, y in b) / n
        detail.append((k, len(b), round(fk, 4), round(ok, 4)))
    unc = ybar * (1 - ybar)
    bs = sum((p - y) ** 2 for p, y in pairs) / n
    return {"n": n, "ybar": round(ybar, 4), "REL": rel, "RES": res,
            "UNC": unc, "WBV": wbv, "COV": cov, "BS": bs,
            "check": rel - res + unc + wbv + cov, "bins": detail}


def show(name, d):
    print(f"  {name:<12} n={d['n']:<4} BS={d['BS']:.6f} "
          f"REL={d['REL']:.6f} RES={d['RES']:.6f} UNC={d['UNC']:.6f} "
          f"WBV={d['WBV']:.6f} COV={d['COV']:+.6f} (sum={d['check']:.6f})")


def main(path, since_ms=None):
    rows = load(path)
    if since_ms is not None:
        before = len(rows)
        rows = [r for r in rows if r["timestampMs"] > since_ms]
        print(f"forward filter: timestampMs > {since_ms} keeps {len(rows)}/{before}")
    print(f"pairs: {len(rows)}")
    base = [(r["p_base"], r["y"]) for r in rows]
    aug = [(r["p_aug"], r["y"]) for r in rows]
    orows = [(r["p_oracle"], r["y"]) for r in rows if r["p_oracle"] is not None]

    for nb in N_BINS:
        print(f"\n--- Murphy decomposition, K={nb} fixed-width bins ---")
        db, da = decompose(base, nb), decompose(aug, nb)
        show("baseline", db)
        show("augmented", da)
        assert abs(db["UNC"] - da["UNC"]) < 1e-12, "UNC must match on paired windows"
        assert abs(db["check"] - db["BS"]) < 1e-9, "identity failed (baseline)"
        assert abs(da["check"] - da["BS"]) < 1e-9, "identity failed (augmented)"
        dbs = da["BS"] - db["BS"]
        drel = da["REL"] - db["REL"]
        dres = da["RES"] - db["RES"]
        dwbv = da["WBV"] - db["WBV"]
        dcov = da["COV"] - db["COV"]
        print(f"  dBS={dbs:+.6f} = dREL({drel:+.6f}) - dRES({dres:+.6f}) "
              f"+ dWBV({dwbv:+.6f}) + dCOV({dcov:+.6f})")
        if nb == N_BINS[0]:
            print("  augmented bins (k, n, f_k, o_k):")
            print("   ", [(k, c, f, o) for k, c, f, o in da["bins"]])

    if orows:
        print(f"\n--- oracle headroom on same windows (n={len(orows)}) ---")
        do = decompose(orows, N_BINS[0])
        show("oracle", do)
        bsub = decompose([(r["p_base"], r["y"]) for r in rows if r["p_oracle"] is not None],
                         N_BINS[0])
        print(f"  oracle dBS vs baseline-on-those-windows: {do['BS'] - bsub['BS']:+.6f}")

    # Paired bootstrap on dBS (augmented - baseline), fixed seed.
    assert [y for _, y in base] == [y for _, y in aug], "paired outcomes misaligned"
    rng = random.Random(BOOTSTRAP_SEED)
    diffs = [(pa - y) ** 2 - (pb - y) ** 2 for (pb, y), (pa, _) in zip(base, aug)]
    boots = []
    n = len(diffs)
    for _ in range(BOOTSTRAP_B):
        boots.append(sum(rng.choice(diffs) for _ in range(n)) / n)
    boots.sort()
    lo, hi = boots[int(0.025 * BOOTSTRAP_B)], boots[int(0.975 * BOOTSTRAP_B)]
    pneg = sum(1 for v in boots if v < 0) / BOOTSTRAP_B
    obs = sum(diffs) / n
    print(f"\n--- paired bootstrap on dBS (B={BOOTSTRAP_B}, seed={BOOTSTRAP_SEED}) ---")
    print(f"  observed dBS={obs:+.6f}  mean={sum(boots)/len(boots):+.6f} "
          f"95% CI [{lo:+.6f}, {hi:+.6f}]  P(dBS<0)={pneg:.3f}")

    # Tilt-magnitude split: does a bigger tilt help more? (descriptive)
    tilts = sorted(abs(r["p_aug"] - r["p_base"]) for r in rows)
    med = tilts[len(tilts) // 2]
    for tag, sel in (("small-tilt", [r for r in rows if abs(r["p_aug"] - r["p_base"]) <= med]),
                     ("large-tilt", [r for r in rows if abs(r["p_aug"] - r["p_base"]) > med])):
        db = sum((r["p_base"] - r["y"]) ** 2 for r in sel) / len(sel)
        da = sum((r["p_aug"] - r["y"]) ** 2 for r in sel) / len(sel)
        print(f"  {tag:<11} n={len(sel):<4} dBS={da - db:+.6f}")


if __name__ == "__main__":
    _path = sys.argv[1] if len(sys.argv) > 1 else \
        "/home/scott/git/portfolio-management/data/sentiment_harness/decomposition_pairs.jsonl"
    _since = int(sys.argv[2]) if len(sys.argv) > 2 else None
    main(_path, _since)
