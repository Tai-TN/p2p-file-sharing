"""
tracker_ctl.py — Xem thống kê và điều khiển tracker đang chạy trên cùng máy, qua terminal.

Cách chạy:
    python3 tracker_ctl.py                 # bảng tổng quan, tự làm mới (Ctrl+C để thoát)
    python3 tracker_ctl.py peers           # peer | relay | swarms | events | blocks
    python3 tracker_ctl.py kick PEER_ID    # kick | block | unblock
"""
import argparse
import os
import shutil
import sys
import time
import unicodedata
from typing import Any, Callable, Dict, List, Optional, Sequence

from protocol.auth import connect_tracker
from protocol.messages import MessageType, recv_msg, send_msg
from tracker.admin import DEFAULT_ADMIN_PORT

NAT_LABELS = {"symmetric": "symmetric", "open": "open", "no_stun": "không STUN", "unknown": "chưa rõ"}


# ── Định dạng ──

def clean(value: Any) -> str:
    """Bỏ ký tự điều khiển: tên peer/file do máy khác gửi có thể chứa mã phá màn hình terminal."""
    return "".join(c if c.isprintable() else "?" for c in str(value))


def char_width(char: str) -> int:
    if unicodedata.combining(char):
        return 0
    return 2 if unicodedata.east_asian_width(char) in "WF" else 1


def text_width(text: str) -> int:
    return sum(map(char_width, text))


def shorten(text: str, width: int) -> str:
    if text_width(text) <= width:
        return text
    result, used = "", 0
    for char in text:
        used += char_width(char)
        if used > width - 1:
            break
        result += char
    return result + "…"


def fmt_bytes(count: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if count < 1024:
            return f"{count:.0f} {unit}" if unit == "B" else f"{count:.1f} {unit}"
        count /= 1024
    return f"{count:.1f} TB"


def fmt_rate(rate: float) -> str:
    return f"{fmt_bytes(rate)}/s" if rate else "-"


def fmt_time(seconds: Optional[float]) -> str:
    if seconds is None:
        return "-"
    total = int(seconds)
    if total < 60:
        return f"{total}s"
    if total < 3600:
        return f"{total // 60}m{total % 60:02d}s"
    if total < 86400:
        return f"{total // 3600}h{total % 3600 // 60:02d}m"
    return f"{total // 86400}d{total % 86400 // 3600:02d}h"


def table(headers: Sequence[str], rows: List[Sequence[Any]], empty: str,
          limits: Optional[Dict[int, int]] = None) -> List[str]:
    """Bảng chữ căn cột. ``limits`` là độ rộng tối đa của từng cột cần cắt ngắn."""
    if not rows:
        return [f"  {empty}"]
    limits = limits or {}
    cells = [[shorten(clean(value), limits.get(i, 10_000)) for i, value in enumerate(row)]
             for row in [headers, *rows]]
    widths = [max(text_width(row[i]) for row in cells) for i in range(len(headers))]
    return ["  " + "  ".join(value + " " * (widths[i] - text_width(value))
                             for i, value in enumerate(row)).rstrip() for row in cells]


# ── Các màn hình ──

def view_header(s: Dict[str, Any]) -> List[str]:
    relay, punch = s["relay"], s["punch"]
    return [
        f"Tracker {s['host']}:{s['port']}   chạy {fmt_time(s['uptime'])}   "
        f"Peer {s['peer_count']}   Signal online {s['signal_count']}   File {s['swarm_count']}",
        f"Relay: {len(relay['sessions'])}/{relay['max_sessions']} phiên   "
        f"đang chuyển {fmt_bytes(relay['rate'])}/s   tổng {fmt_bytes(relay['total_bytes'])}   "
        f"đã mở {relay['opened']}   thất bại {relay['failed']}   quá giới hạn {relay['rejected']}",
        f"Đục lỗ UDP: {punch['requests']} yêu cầu   {punch['offline']} lần peer kia offline",
    ]


def view_peers(s: Dict[str, Any], short: bool = False) -> List[str]:
    rows = [[p["peer_id"], p["public_ip"] or "-", NAT_LABELS.get(p["nat"], "-"),
             fmt_time(p["signal_seconds"]) if p["signal_seconds"] is not None else "offline",
             f"{p['seeding']}/{p['leeching']}", fmt_rate(p["relay_rate"]), fmt_bytes(p["relay_bytes"]),
             *([] if short else [p["udp"] or "-", f"{p['lan_ip'] or '?'}:{p['tcp_port']}",
                                 fmt_time(p["signal_idle"]), fmt_time(p["last_seen_ago"])])]
            for p in s["peers"]]
    headers = ["PEER", "PUBLIC IP", "NAT", "SIGNAL", "SEED/LEECH", "RELAY", "TỔNG RELAY"]
    if not short:
        headers += ["UDP (STUN)", "LAN", "TÍN HIỆU CUỐI", "BÁO DANH CUỐI"]
    lines = table(headers, rows, "Chưa có peer nào.", {0: 24} if short else None)
    return lines + more(s["peer_count"], len(s["peers"]))


def view_relay(s: Dict[str, Any], short: bool = False) -> List[str]:
    rows = [[r["target"], "↔", r["requester"], r["file"],
             fmt_time(r["seconds"]) if r["seconds"] is not None else "đang chờ",
             fmt_rate(r["rate"]), fmt_bytes(r["bytes"])] for r in s["relay"]["sessions"]]
    return table(["MÁY GỬI", "", "MÁY TẢI", "FILE", "THỜI GIAN", "TỐC ĐỘ", "ĐÃ CHUYỂN"], rows,
                 "Không có phiên relay nào đang chạy.", {0: 24, 2: 24, 3: 30} if short else {3: 60})


def view_swarms(s: Dict[str, Any]) -> List[str]:
    lines: List[str] = []
    for swarm in s["swarms"]:
        lines.append(clean(f"{swarm['name']}  [{swarm['info_hash'][:12]}]  "
                           f"{swarm['seeders']} seeder, {swarm['leechers']} leecher"))
        lines += table(["PEER", "TIẾN ĐỘ", "BÁO LỖI"],
                       [[p["peer_id"], "seeder" if p["is_seeder"] else f"{p['progress']}%", p["reports"]]
                        for p in swarm["peers"]], "")
        lines += more(swarm["peer_count"], len(swarm["peers"])) + [""]
    return (lines or ["  Chưa có file nào được chia sẻ."]) + more(s["swarm_count"], len(s["swarms"]))


def view_events(s: Dict[str, Any], limit: int = 50) -> List[str]:
    rows = [[time.strftime("%d/%m %H:%M:%S", time.localtime(e["time"])), e["kind"], e["text"]]
            for e in s["events"][:limit]]
    return table(["LÚC", "LOẠI", "NỘI DUNG"], rows, "Chưa có hoạt động nào.")


def view_blocks(s: Dict[str, Any]) -> List[str]:
    rows = [["peer", value] for value in s["blocked_peer_ids"]] + [["ip", value] for value in s["blocked_ips"]]
    return table(["LOẠI", "GIÁ TRỊ"], rows, "Chưa chặn peer nào.")


def more(total: int, shown: int) -> List[str]:
    return [f"  … và {total - shown} dòng khác"] if total > shown else []


def view_dashboard(s: Dict[str, Any]) -> List[str]:
    return [*view_header(s), "", "PHIÊN RELAY", *view_relay(s, short=True),
            "", "PEER", *view_peers(s, short=True),
            "", "HOẠT ĐỘNG GẦN ĐÂY", *view_events(s, 8)]


VIEWS: Dict[str, Callable[[Dict[str, Any]], List[str]]] = {
    "peers": view_peers, "relay": view_relay, "swarms": view_swarms,
    "events": view_events, "blocks": view_blocks,
}


# ── Kết nối tới tracker ──

class ControlError(Exception):
    """Lỗi có thông báo sẵn cho người dùng."""


def request(port: int, message: Dict[str, Any]) -> Dict[str, Any]:
    try:
        with connect_tracker("127.0.0.1", port) as sock:
            send_msg(sock, message)
            reply = recv_msg(sock)
    except PermissionError as exc:
        raise ControlError("Sai P2P_TRACKER_SECRET.") from exc
    except ConnectionRefusedError as exc:
        raise ControlError(f"Không kết nối được 127.0.0.1:{port}. Tracker đã chạy bản mới "
                           "và đúng --admin-port chưa?") from exc
    except TimeoutError as exc:
        raise ControlError("Tracker không trả lời. Nếu tracker không đặt P2P_TRACKER_SECRET "
                           "thì lệnh này cũng không được đặt.") from exc
    except (OSError, EOFError, ValueError) as exc:
        raise ControlError(f"Lỗi khi nói chuyện với tracker: {exc}") from exc
    if reply.get("type") == MessageType.AUTH_CHALLENGE.value:
        raise ControlError("Tracker cần P2P_TRACKER_SECRET. Đặt biến môi trường này hoặc dùng --env-file.")
    if not reply.get("ok"):
        raise ControlError(clean(reply.get("error", "Tracker trả lời không hợp lệ")))
    return reply


def load_secret(path: str) -> None:
    """Đọc P2P_TRACKER_SECRET từ file môi trường của systemd."""
    try:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                name, separator, value = line.strip().partition("=")
                if separator and name.strip() == "P2P_TRACKER_SECRET":
                    value = value.strip()
                    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
                        value = value[1:-1]
                    os.environ["P2P_TRACKER_SECRET"] = value
                    return
    except OSError as exc:
        raise ControlError(f"Không đọc được {path}: {exc.strerror}. Thử chạy bằng sudo.") from exc
    raise ControlError(f"{path} không có P2P_TRACKER_SECRET.")


def watch(port: int, interval: float) -> None:
    """Vẽ lại bảng tổng quan theo chu kỳ trên màn hình phụ, thoát ra thì terminal như cũ."""
    if sys.platform == "win32":
        os.system("")  # Bật mã ANSI trên cmd.exe
    request(port, {"cmd": "stats"})  # Báo lỗi ngay nếu chưa kết nối được
    sys.stdout.write("\x1b[?1049h\x1b[?25l")
    try:
        while True:
            try:
                lines = view_dashboard(request(port, {"cmd": "stats"})["stats"])
            except ControlError as exc:
                lines = [f"{exc}", "Đang thử lại…"]
            columns, height = shutil.get_terminal_size()
            footer = f"{time.strftime('%H:%M:%S')}   làm mới mỗi {interval:g} giây   Ctrl+C để thoát"
            if len(lines) > height - 2:
                hidden = len(lines) - (height - 3)
                lines = lines[:max(height - 3, 0)] + [f"… ẩn {hidden} dòng, phóng to cửa sổ hoặc dùng lệnh con"]
            frame = [shorten(line, columns - 1) + "\x1b[K" for line in [*lines, "", footer]]
            sys.stdout.write("\x1b[H" + "\r\n".join(frame) + "\x1b[J")
            sys.stdout.flush()
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        sys.stdout.write("\x1b[?25h\x1b[?1049l")
        sys.stdout.flush()


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass
    parser = argparse.ArgumentParser(description="Thống kê và điều khiển tracker qua terminal")
    parser.add_argument("command", nargs="?", default="watch",
                        choices=["watch", *VIEWS, "kick", "block", "unblock"],
                        help="mặc định: watch (bảng tổng quan tự làm mới)")
    parser.add_argument("peer_id", nargs="?", help="peer cần kick / block / unblock")
    parser.add_argument("--admin-port", type=int, default=DEFAULT_ADMIN_PORT)
    parser.add_argument("--env-file", help="file chứa P2P_TRACKER_SECRET, ví dụ /etc/p2p-file-sharing/tracker.env")
    parser.add_argument("--interval", type=float, default=2.0, help="số giây giữa hai lần làm mới")
    args = parser.parse_args()
    needs_peer = args.command in ("kick", "block", "unblock")
    if needs_peer != bool(args.peer_id):
        parser.error(f"{args.command} cần peer_id" if needs_peer else f"{args.command} không nhận peer_id")

    try:
        if args.env_file:
            load_secret(args.env_file)
        if needs_peer:
            print(clean(request(args.admin_port, {"cmd": args.command, "peer_id": args.peer_id})["message"]))
        elif args.command == "watch" and sys.stdout.isatty():
            watch(args.admin_port, max(args.interval, 0.5))
        else:
            view = VIEWS.get(args.command, view_dashboard)
            print("\n".join(view(request(args.admin_port, {"cmd": "stats"})["stats"])))
    except ControlError as exc:
        print(f"Lỗi: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
