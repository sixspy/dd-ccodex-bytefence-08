"""bytefence-08 甲路径（拒吞）专项测试。

三面假绿口径，缺一面即未完成：
  1. 尾随拒吞面：检出垃圾即整包拒写，拒收日志 + 隔离草稿痕迹可读；
  2. 正式记录册面：正式册点数基线前后净增为 0；
  3. 预览扩展面：尾巴不得显示成合法扩展载荷（preview.ok 必须为 False）。

另有多目标：尾随垃圾吞吐压测稳定拒吞且单样本守卫延迟不越预算；
争用口径：两路同带尾样本并发投喂，零路吞并成功。
"""

import threading
import time

import pytest

from backend.bytefence.codec.frame import (
    MAGIC,
    TRAILING_REASON,
    decode_container,
    encode_payload_record,
    preview_tree,
)
from backend.bytefence.codec.trailing_garbage import TRAILING_JUNK, build_trail_sample
from backend.bytefence.db import connect, init_schema, session
from backend.bytefence.seed import seed_all
from backend.bytefence.stream.decode_ingest import (
    count_official,
    guard_trailing_garbage,
    one_shot_ingest,
)

SESSION = "DEC-2508A"
# 甲路径守卫延迟预算（毫秒）：纯内存解析 + 两次计数，留足余量
LATENCY_BUDGET_MS = 25.0
STRESS_N = 300


@pytest.fixture()
def seeded_conn(tmp_path, monkeypatch):
    monkeypatch.setenv("BYTEFENCE_DB", str(tmp_path / "fence.sqlite"))
    conn = connect()
    init_schema(conn)
    seed_all(conn)
    conn.commit()
    try:
        yield conn
    finally:
        conn.close()


def _trail_frame(record_id: str = "REC-TRAIL-X") -> bytes:
    return encode_payload_record(record_id, "带尾帧", "本体合法") + TRAILING_JUNK


# ---------- 复现条件 SMP-TRAIL-08 ----------

def test_trail_sample_repro_shape():
    raw = build_trail_sample()
    frame = raw[: -len(TRAILING_JUNK)]
    assert raw[:4] == MAGIC
    assert raw.endswith(TRAILING_JUNK)
    # 去掉尾巴的本体必须能严格解码成功，证明问题确实只在帧后垃圾
    clean = decode_container(frame)
    assert not isinstance(clean, type(None))
    assert clean.records and clean.records[0]["record_id"] == "REC-TRAIL-08"


# ---------- 面一：尾随拒吞面 ----------

def test_guard_rejects_and_leaves_readable_trace(seeded_conn):
    before = count_official(seeded_conn, SESSION)
    result = guard_trailing_garbage(seeded_conn, SESSION, build_trail_sample())
    assert result["path"] == "A-reject"
    assert result["trailing_garbage"] is True
    assert result["rejected"] is True
    assert result["swallowed"] is False
    assert result["wrote"] is False
    assert result["reason"] == TRAILING_REASON

    # 拒收日志可读
    log = seeded_conn.execute(
        "SELECT reason, byte_len FROM ingest_rejects WHERE reason = ? ORDER BY id DESC LIMIT 1",
        (TRAILING_REASON,),
    ).fetchone()
    assert log is not None and log["byte_len"] == len(build_trail_sample())

    # 隔离草稿可读，且草稿保留完整带尾样本
    draft = seeded_conn.execute(
        "SELECT reason, byte_len, hex_preview FROM isolated_drafts ORDER BY id DESC LIMIT 1"
    ).fetchone()
    assert draft["reason"] == TRAILING_REASON
    assert draft["byte_len"] == len(build_trail_sample())
    assert draft["hex_preview"].startswith("42463032")  # BF02 帧头

    # 尾随诊断可读：偏移、长度、hex
    diag = result["trailing"]
    assert diag["len"] == len(TRAILING_JUNK)
    assert diag["offset"] == len(build_trail_sample()) - len(TRAILING_JUNK)
    assert diag["hex_preview"] == TRAILING_JUNK.hex()


def test_route_rejects_trailing_garbage(authed):
    client, headers = authed
    resp = client.post(
        "/api/fence/codec/trailing-garbage/reject",
        headers=headers,
        json={"session_code": SESSION, "hex_body": ""},  # 空体自动复现 SMP-TRAIL-08
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["pending"] is False
    assert data["trailing_garbage"] is True
    assert data["swallowed"] is False
    assert data["official_net_added"] == 0
    assert data["trailing"]["len"] == len(TRAILING_JUNK)
    assert data["sample_code"] == "SMP-TRAIL-08"


def test_clean_frame_guard_does_not_write(seeded_conn):
    clean = encode_payload_record("REC-CLEAN-GUARD", "干净帧", "无尾巴")
    before = count_official(seeded_conn, SESSION)
    result = guard_trailing_garbage(seeded_conn, SESSION, clean)
    assert result["trailing_garbage"] is False
    assert result["rejected"] is False
    assert result["wrote"] is False  # 守卫永不代写入册
    assert count_official(seeded_conn, SESSION) == before


# ---------- 面二：正式记录册面（零净增） ----------

def test_official_registry_zero_net_growth(seeded_conn):
    before = count_official(seeded_conn, SESSION)
    for idx in range(5):
        result = guard_trailing_garbage(
            seeded_conn, SESSION, _trail_frame(f"REC-TRAIL-{idx}")
        )
        assert result["official_before"] == before
        assert result["official_after"] == before
        assert result["official_net_added"] == 0
    assert count_official(seeded_conn, SESSION) == before


def test_oneshot_trailing_garbage_refused(authed):
    client, headers = authed
    baseline = len(client.get(f"/api/fence/records?session_code={SESSION}", headers=headers).json())
    resp = client.post(
        "/api/fence/ingest/oneshot",
        headers=headers,
        json={"session_code": SESSION, "body": build_trail_sample().hex(), "encoding": "hex"},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["ok"] is False
    assert data["reason"] == TRAILING_REASON
    assert data["official_ids"] == []
    after = len(client.get(f"/api/fence/records?session_code={SESSION}", headers=headers).json())
    assert after == baseline


def test_chunk_ingest_trailing_garbage_no_official(authed):
    client, headers = authed
    baseline = len(client.get(f"/api/fence/records?session_code={SESSION}", headers=headers).json())
    resp = client.post(
        "/api/fence/ingest/chunk",
        headers=headers,
        json={
            "session_code": SESSION,
            "stream_id": "trail-chunk-08",
            "body": build_trail_sample().hex(),
            "encoding": "hex",
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["frames_ok"] == 0
    assert data["official_ids"] == []
    assert any(r["reason"] == TRAILING_REASON for r in data["rejects"])
    after = len(client.get(f"/api/fence/records?session_code={SESSION}", headers=headers).json())
    assert after == baseline


def test_clean_frame_still_writes_after_guard(seeded_conn):
    """甲路径不误伤：干净帧走主链路 oneshot 仍正常入册。"""
    before = count_official(seeded_conn, SESSION)
    clean = encode_payload_record("REC-CLEAN-OK", "干净帧", "应入册")
    out = one_shot_ingest(seeded_conn, SESSION, clean)
    assert out["ok"] is True and len(out["official_ids"]) == 1
    assert count_official(seeded_conn, SESSION) == before + 1


# ---------- 面三：预览扩展面 ----------

def test_preview_does_not_render_tail_as_payload():
    preview = preview_tree(build_trail_sample())
    assert preview["ok"] is False, "尾巴不得被预览成合法扩展载荷"
    assert preview["reason"] == TRAILING_REASON
    assert preview["trailing"]["len"] == len(TRAILING_JUNK)
    assert "tree" not in preview and "records" not in preview


def test_preview_route_strict(authed):
    client, headers = authed
    resp = client.post(
        "/api/fence/decode/preview",
        headers=headers,
        json={"session_code": SESSION, "body": build_trail_sample().hex(), "encoding": "hex"},
    )
    data = resp.json()
    assert data["ok"] is False
    assert data["trailing"]["hex_preview"] == TRAILING_JUNK.hex()


def test_preview_clean_frame_unchanged():
    clean = encode_payload_record("REC-PREV", "干净", "无尾")
    preview = preview_tree(clean)
    assert preview["ok"] is True
    assert preview["records"][0]["record_id"] == "REC-PREV"


# ---------- 多目标：吞吐压测稳定拒吞 + 延迟预算 ----------

def test_stress_stable_reject_under_latency_budget(seeded_conn):
    sample = build_trail_sample()
    baseline = count_official(seeded_conn, SESSION)
    latencies = []
    for _ in range(STRESS_N):
        start = time.perf_counter()
        result = guard_trailing_garbage(seeded_conn, SESSION, sample)
        latencies.append((time.perf_counter() - start) * 1000.0)
        assert result["trailing_garbage"] is True
        assert result["official_net_added"] == 0

    assert count_official(seeded_conn, SESSION) == baseline
    drafts = seeded_conn.execute(
        "SELECT COUNT(*) AS c FROM isolated_drafts WHERE reason = ?",
        (TRAILING_REASON,),
    ).fetchone()["c"]
    rejects = seeded_conn.execute(
        "SELECT COUNT(*) AS c FROM ingest_rejects WHERE reason = ?",
        (TRAILING_REASON,),
    ).fetchone()["c"]
    assert drafts == STRESS_N and rejects == STRESS_N

    p95 = sorted(latencies)[int(STRESS_N * 0.95) - 1]
    worst = max(latencies)
    assert p95 <= LATENCY_BUDGET_MS, f"p95={p95:.2f}ms 越预算 {LATENCY_BUDGET_MS}ms"
    assert worst <= LATENCY_BUDGET_MS * 2, f"最差 {worst:.2f}ms 异常抖动"


# ---------- 争用：两路同带尾样本并发，零路吞并成功 ----------

def test_concurrent_dual_lanes_zero_swallow(seeded_conn):
    sample = build_trail_sample()
    baseline = count_official(seeded_conn, SESSION)
    outcomes: list[dict] = []
    errors: list[Exception] = []
    lock = threading.Lock()

    def lane() -> None:
        try:
            with session() as conn:
                for _ in range(40):
                    res = guard_trailing_garbage(conn, SESSION, sample, stream_id="race-lane")
                    with lock:
                        outcomes.append(res)
        except Exception as exc:  # 进程不崩
            errors.append(exc)

    threads = [threading.Thread(target=lane) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors, f"并发出现异常: {errors!r}"
    assert len(outcomes) == 80
    assert all(o["trailing_garbage"] and o["swallowed"] is False for o in outcomes)
    assert all(o["official_net_added"] == 0 for o in outcomes)
    assert count_official(seeded_conn, SESSION) == baseline
