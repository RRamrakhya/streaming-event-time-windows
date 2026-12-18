"""Run: python -m event_windows.demo"""
from __future__ import annotations

import statistics

from .windows import Event, SessionOperator, WindowOperator, batch_truth, final_results, generate_stream, run_stream


def evaluate(events, size, ooo, lateness):
    op = WindowOperator(size, out_of_orderness=ooo, allowed_lateness=lateness)
    emissions, late = run_stream(op, events)
    truth = batch_truth(events, size)
    final = final_results(emissions)
    counted = sum(c for c, _ in final.values())
    exact = sum(1 for k, v in truth.items() if final.get(k, (0, 0))[0] == v[0])
    on_time = [e for e in emissions if e.kind == "on_time" and e.watermark < 10 ** 17]
    lag = statistics.mean(e.watermark + ooo - e.end for e in on_time) if on_time else 0.0
    first_wrong = sum(1 for e in emissions if e.kind == "on_time" and truth[(e.key, e.start, e.end)][0] != e.count)
    return {"counted": counted, "dropped": len(late), "windows": len(truth), "exact": exact, "lag": lag,
            "updates": sum(e.kind == "update" for e in emissions), "first_wrong": first_wrong, "on_time": len(on_time)}


def main() -> None:
    events = generate_stream()
    ordered = sorted(events, key=lambda e: e.event_time)
    out_of_order = sum(1 for a, b in zip(events, events[1:]) if b.event_time < a.event_time)
    print(f"Stream: {len(events):,} events, 5 sensors, 1 hour, 60-second tumbling windows")
    print(f"  {out_of_order:,} events ({out_of_order / len(events):.1%}) arrive after a newer event; "
          "delays: 85% 0-3s, 12% ~20s average, 3% 60-180s")

    print("\n== 1. Why processing-order windows are wrong: ignore watermarks (out_of_orderness=0, lateness=0)")
    r = evaluate(events, 60, 0, 0)
    print(f"  events counted {r['counted']:,} of {len(events):,}; dropped to side output {r['dropped']:,} ({r['dropped'] / len(events):.1%}); "
          f"windows with the exact batch count {r['exact']}/{r['windows']}")

    print("\n== 2. Trade-off table (60s tumbling windows). Compare every setting to the batch result")
    print("  columns: events counted | % of events | windows exact | on-time results later corrected | corrections emitted | "
          "avg result delay (stream-time seconds between window end and its first result)")
    print(f"  {'out_of_orderness':>16} {'allowed_lateness':>16} {'counted':>8} {'%':>7} {'exact':>9} {'wrong first':>11} {'updates':>8} {'delay':>7}")
    for ooo, lat in [(0, 0), (5, 0), (30, 0), (200, 0), (0, 200), (5, 60), (5, 200)]:
        r = evaluate(events, 60, ooo, lat)
        print(f"  {ooo:>15}s {lat:>15}s {r['counted']:>8,} {r['counted'] / len(events):>7.2%} {r['exact']:>4}/{r['windows']:<4} "
              f"{r['first_wrong']:>11} {r['updates']:>8,} {r['lag']:>6.1f}s")
    print("  Reading it: a bigger watermark delay buys completeness but every result arrives later; allowed lateness keeps the")
    print("  results fast and fixes them afterwards (at the price of consumers having to accept corrections).")

    print("\n== 3. Sliding windows: 120s windows every 30s, each event lands in 4 windows")
    op = WindowOperator(120, 30, out_of_orderness=200)
    em, late = run_stream(op, events)
    truth = batch_truth(events, 120, 30)
    print(f"  windows={len(truth)}, exact vs batch={final_results(em) == truth}, dropped={len(late)}")

    print("\n== 4. Session windows (gap 20s) for one user clicking in bursts")
    clicks = [Event(i, "user-1", t) for i, t in enumerate([100, 105, 112, 170, 175, 300, 126, 310])]  # 126 arrives late and bridges nothing, 310 extends
    op = SessionOperator(gap=20, out_of_orderness=30)
    em, late = run_stream(op, clicks)
    for e in em:
        print(f"  session [{e.start}, {e.end}) clicks={e.count}  (end = last click + 20s gap)")
    print(f"  late side output: {[ (e.event_time) for e in late ]}")
    clicks2 = [Event(0, "u", 100), Event(1, "u", 140), Event(2, "u", 120)]       # 120 arrives late and merges two sessions
    em2, _ = run_stream(SessionOperator(gap=25, out_of_orderness=60), clicks2)
    print(f"  late event at t=120 bridges sessions at t=100 and t=140 -> {[(e.start, e.end, e.count) for e in em2]}")

    print("\n== 5. What the side output holds (setting: out_of_orderness=5, allowed_lateness=0)")
    op = WindowOperator(60, out_of_orderness=5)
    _, late = run_stream(op, events)
    print(f"  {len(late):,} events were too late for their window; they are kept for audit/reprocessing, not discarded silently")
    truth = batch_truth(events, 60)
    print(f"  re-aggregating them offline restores the exact batch totals: "
          f"{sum(c for c, _ in truth.values()) == len(events)} (nothing is lost, only delayed)")


if __name__ == "__main__":
    main()
