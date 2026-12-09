export function buildCutBody(cut, sessionCode, streamId) {
  const base = { session_code: sessionCode, stream_id: streamId || "demo-stream" };
  if (cut === 10 || cut === 15) {
    if (cut === 15) {
      return {};
    }
    return { session_code: sessionCode };
  }
  if (cut === 12 || cut === 13) {
    return base;
  }
  if (cut === 14) {
    return { session_code: sessionCode, last_block: 3 };
  }
  if (cut === 2) {
    return { session_code: sessionCode, hex_body: "42414430" };
  }
  if (cut === 8) {
    // SMP-TRAIL-08：空 hex 时后端守卫自行复现「合法帧 + 帧后垃圾」
    return { session_code: sessionCode, hex_body: "" };
  }
  return { session_code: sessionCode, hex_body: "424630320100" };
}