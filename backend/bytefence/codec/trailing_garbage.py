"""切口 8：合法帧后尾随垃圾禁吞并入册。

当班口径：**甲路径（拒吞）**，与乙路径（尾巴进隔离草稿、清理后保留合法帧）
二选一，本班固定甲路径，不改口。

甲路径三条硬口径：
1. 检出尾随垃圾时整包拒写，正式册不得因尾巴净增（official_net_added == 0）；
2. 拒吞痕迹可读：ingest_rejects 日志 + isolated_drafts 草稿 + 响应 trailing 诊断；
3. 解码预览（frame.preview_tree）严格解析，尾巴不会显示成合法扩展载荷。
"""

from backend.bytefence.codec.frame import body_from_text
from backend.bytefence.stream.decode_ingest import guard_trailing_garbage

CUT_NO = 8
TITLE = "合法帧后尾随垃圾禁吞并入册"
PATH = "/api/fence/codec/trailing-garbage/reject"

# 复现条件 SMP-TRAIL-08：合法 BF02 帧后附加的垃圾字节（非 BF02 魔数）。
TRAILING_JUNK = bytes.fromhex("deadbeefcafe")


def build_trail_sample() -> bytes:
    """构造 SMP-TRAIL-08 复现样本：合法单载荷帧 + 帧后垃圾。"""
    from backend.bytefence.codec.frame import encode_payload_record

    frame = encode_payload_record(
        "REC-TRAIL-08",
        "尾随垃圾复现帧",
        "合法帧本体，帧后另附垃圾字节",
    )
    return frame + TRAILING_JUNK


def reject_trailing_garbage(conn, session_code: str, hex_body: str, *, operator: str) -> dict:
    if not (hex_body or "").strip():
        # 复现条件 SMP-TRAIL-08：未自带样本时由后端构造「合法帧 + 帧后垃圾」
        raw = build_trail_sample()
        sample_hex = raw.hex()
    else:
        raw = body_from_text(hex_body or "", "hex")
        sample_hex = raw.hex()
    guard = guard_trailing_garbage(conn, session_code, raw, stream_id="cut-08-trail")
    guard.update(
        {
            "cut": CUT_NO,
            "title": TITLE,
            "detail": (
                "检出尾随垃圾，已整包拒吞并留隔离/拒收痕迹，正式册零净增"
                if guard["trailing_garbage"]
                else "未检出尾随垃圾；守卫未代写正式册，写入请走主链路投喂"
            ),
            "pending": False,
            "operator": operator,
            "sample_code": "SMP-TRAIL-08",
            "sample_hex": sample_hex,
            "observation": {
                "session_code": session_code,
                "hex_len": len(sample_hex),
                "raw_len": len(raw),
            },
        }
    )
    return guard
