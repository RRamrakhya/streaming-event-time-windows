import random

import pytest

from event_windows.windows import (Event, SessionOperator, WindowOperator, batch_truth, final_results, generate_stream,
                                   run_stream, sliding_windows, tumbling_windows)


def ev(i, t, key="k", v=1.0):
    return Event(i, key, t, v)


def test_window_assignment():
    assert tumbling_windows(125, 60) == [(120, 180)]
    assert tumbling_windows(120, 60) == [(120, 180)]                   # start is inclusive
    w = sliding_windows(125, 60, 20)
    assert w == [(80, 140), (100, 160), (120, 180)] and all(s <= 125 < e for s, e in w)
    assert len(sliding_windows(7, 100, 10)) == 10 or len(sliding_windows(7, 100, 10)) <= 10


def test_each_event_in_size_over_slide_sliding_windows():
    for t in range(500, 530):
        assert len(sliding_windows(t, 120, 30)) == 4


def test_in_order_stream_equals_batch():
    events = [ev(i, i * 3, "a" if i % 2 else "b") for i in range(200)]
    em, late = run_stream(WindowOperator(60), events)
    assert not late and final_results(em) == batch_truth(events, 60)


def test_windows_fire_only_when_watermark_passes_end():
    op = WindowOperator(60, out_of_orderness=10)
    assert op.process(ev(1, 5)) == []
    assert op.process(ev(2, 65)) == []                                 # watermark 55 < 60
    out = op.process(ev(3, 70))                                        # watermark 60 -> window [0,60) fires
    assert [(e.start, e.end, e.count) for e in out] == [(0, 60, 1)]


def test_late_event_goes_to_side_output_not_dropped_silently():
    op = WindowOperator(60)
    run = [ev(1, 10), ev(2, 130), ev(3, 20)]                           # 20 arrives after watermark 130
    em, late = run_stream(op, run)
    assert [e.event_id for e in late] == [3]
    assert final_results(em)[("k", 0, 60)][0] == 1


def test_allowed_lateness_emits_correction():
    op = WindowOperator(60, allowed_lateness=100)
    em, late = run_stream(op, [ev(1, 10), ev(2, 70), ev(3, 130), ev(4, 20)])   # 4 is 110s behind: wm=130, end 60+100=160 > 130
    kinds = [(e.kind, e.start, e.count) for e in em if e.start == 0]
    assert kinds == [("on_time", 0, 1), ("update", 0, 2)] and not late


def test_lateness_expires():
    op = WindowOperator(60, allowed_lateness=50)
    em, late = run_stream(op, [ev(1, 10), ev(2, 300), ev(3, 20)])
    assert [e.event_id for e in late] == [3]


@pytest.mark.parametrize("size,slide", [(60, None), (120, 30)])
def test_generous_settings_reproduce_batch_exactly(size, slide):
    events = generate_stream(n=3000, duration=1800, seed=2)
    op = WindowOperator(size, slide, out_of_orderness=400)
    em, late = run_stream(op, events)
    assert not late and final_results(em) == batch_truth(events, size, slide)


def test_conservation_counted_plus_dropped_equals_total():
    events = generate_stream(n=4000, duration=1800, seed=3)
    for ooo, lat in [(0, 0), (5, 0), (5, 60), (30, 30)]:
        op = WindowOperator(60, out_of_orderness=ooo, allowed_lateness=lat)
        em, late = run_stream(op, events)
        assert sum(c for c, _ in final_results(em).values()) + len(late) == len(events)


def test_more_slack_never_loses_more_events():
    events = generate_stream(n=4000, duration=1800, seed=4)
    drops = [len(run_stream(WindowOperator(60, out_of_orderness=o), events)[1]) for o in (0, 5, 30, 120, 400)]
    assert drops == sorted(drops, reverse=True) and drops[-1] == 0


def test_state_is_bounded_after_eviction():
    op = WindowOperator(60, out_of_orderness=5, allowed_lateness=10)
    for i in range(2000):
        op.process(ev(i, i))
    assert len(op.state) < 10


def test_arrival_permutation_does_not_change_result_with_enough_slack():
    base = [ev(i, random.Random(1).randint(0, 600) + i % 7, "a") for i in range(300)]
    truth = batch_truth(base, 60)
    for seed in range(5):
        shuffled = base[:]
        random.Random(seed).shuffle(shuffled)
        em, late = run_stream(WindowOperator(60, out_of_orderness=10_000), shuffled)
        assert not late and final_results(em) == truth


def test_session_windows_split_and_merge():
    em, late = run_stream(SessionOperator(gap=20, out_of_orderness=30),
                          [ev(0, 100), ev(1, 105), ev(2, 112), ev(3, 170), ev(4, 175)])
    assert [(e.start, e.end, e.count) for e in em] == [(100, 132, 3), (170, 195, 2)] and not late
    em, _ = run_stream(SessionOperator(gap=25, out_of_orderness=60), [ev(0, 100), ev(1, 140), ev(2, 120)])
    assert [(e.start, e.end, e.count) for e in em] == [(100, 165, 3)]   # late event bridged two sessions into one


def test_session_late_event_side_output():
    _, late = run_stream(SessionOperator(gap=10), [ev(0, 100), ev(1, 200), ev(2, 50)])
    assert [e.event_id for e in late] == [2]


def test_invalid_config_rejected():
    with pytest.raises(ValueError):
        WindowOperator(0)
    with pytest.raises(ValueError):
        WindowOperator(60, out_of_orderness=-1)
