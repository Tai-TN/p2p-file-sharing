"""
run_client.py — P2P Client (Seeder + Leecher)

Cách chạy:
    python run_client.py                        # tracker trên cùng máy, cổng 6881
    python run_client.py 6882                   # cổng tùy chọn
    python run_client.py 6881 192.168.1.10      # qua mạng LAN
    python run_client.py 6881 203.0.113.10 --transport auto  # tracker/relay trên VPS
"""
import argparse
import ipaddress
import os
import secrets
import sys
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass
from nat.udp_transfer import MAX_WINDOW, MIN_WINDOW, WINDOW
from peer.client import P2PClient

# ── Cấu hình ──
TRACKER_PORT = 8000

BASE_DIR     = os.path.dirname(os.path.abspath(__file__))
SHARED_DIR   = os.path.join(BASE_DIR, "demo_workspace", "shared")
DOWNLOAD_DIR = os.path.join(BASE_DIR, "demo_workspace", "downloads")


def ipv4_address(value: str) -> str:
    """Chỉ chấp nhận IPv4 vì các socket của dự án đang dùng AF_INET."""
    try:
        return str(ipaddress.IPv4Address(value))
    except ipaddress.AddressValueError as exc:
        raise argparse.ArgumentTypeError(f"IPv4 không hợp lệ: {value}") from exc


def parse_args(argv=None):
    """Phân tích và kiểm tra hợp lệ các tham số dòng lệnh của P2P client.

    Args:
        argv: Danh sách tham số dòng lệnh tùy chọn (mặc định đọc từ ``sys.argv``).

    Returns:
        ``argparse.Namespace`` chứa cấu hình khởi chạy client.
    """
    parser = argparse.ArgumentParser(description="P2P client chia sẻ file")
    parser.add_argument("listen_port", nargs="?", type=int, default=6881)
    parser.add_argument("tracker_host", nargs="?", default="127.0.0.1",
                        help="Địa chỉ Tracker/Relay (IPv4 hoặc host:port), mặc định: 127.0.0.1")
    parser.add_argument(
        "--tracker-port",
        type=int,
        default=None,
        help="Cổng của Tracker (mặc định: 8000 hoặc lấy từ tracker_host)",
    )
    parser.add_argument(
        "--advertise-ip",
        type=ipv4_address,
        help="IPv4 TCP có thể truy cập trực tiếp; mặc định dùng IP LAN",
    )
    parser.add_argument("--transport", choices=("auto", "tcp", "udp"), default="auto",
                        help="auto: tải ngay qua TCP trực tiếp hoặc relay, tự nâng lên UDP; "
                             "tcp/udp: chỉ thử đường trực tiếp")
    parser.add_argument("--udp-parallel", type=int, default=4,
                        help="Số mảnh UDP tải đồng thời (1–4, mặc định: 4)")
    parser.add_argument("--udp-window", type=int, default=WINDOW,
                        help=f"Trần số gói UDP chờ ACK mỗi mảnh; mức thực tế tự điều chỉnh "
                             f"({MIN_WINDOW}–{MAX_WINDOW}, mặc định: {WINDOW})")
    parser.add_argument("--encrypt", action=argparse.BooleanOptionalAction, default=True,
                        help="--no-encrypt: gửi không mã hóa khi nối thẳng tới máy cũng tắt mã hóa; "
                             "qua relay luôn mã hóa")
    args = parser.parse_args(argv)
    if not 1 <= args.listen_port <= 65535:
        parser.error("listen_port phải nằm trong khoảng 1–65535")
    if not 1 <= args.udp_parallel <= 4:
        parser.error("--udp-parallel phải trong khoảng 1–4")
    if not MIN_WINDOW <= args.udp_window <= MAX_WINDOW:
        parser.error(f"--udp-window phải trong khoảng {MIN_WINDOW}–{MAX_WINDOW}")

    # Hỗ trợ truyền tracker dạng host:port (tiện khi dùng ngrok TCP)
    tracker_port = TRACKER_PORT
    if ":" in args.tracker_host and not args.tracker_host.startswith("["):
        parts = args.tracker_host.split(":")
        args.tracker_host = parts[0]
        try:
            tracker_port = int(parts[1])
        except ValueError:
            parser.error(f"Cổng tracker không hợp lệ trong '{parts[0]}:{parts[1]}'")
    if args.tracker_port is not None:
        tracker_port = args.tracker_port

    args.tracker_port = tracker_port
    return args


def print_menu(peer_id: str, listen_port: int, tracker_host: str, tracker_port: int = TRACKER_PORT) -> None:
    print(f"\n{'='*50}")
    print(f"  P2P CLIENT [{peer_id}] - Cổng {listen_port} | Tracker {tracker_host}:{tracker_port}")
    print(f"{'='*50}")
    print("  1. Chia sẻ file")
    print("  2. Tải file")
    print("  3. Xem tiến độ")
    print("  4. Thoát")
    print(f"{'='*50}")


def main() -> None:
    args = parse_args()
    peer_id = f"peer_{secrets.token_hex(8)}"

    client = P2PClient(
        peer_id=peer_id,
        listen_port=args.listen_port,
        tracker_host=args.tracker_host,
        tracker_port=args.tracker_port,
        advertise_ip=args.advertise_ip,
        transport=args.transport,
        udp_parallel=args.udp_parallel,
        udp_window=args.udp_window,
        encrypt=args.encrypt,
    )
    client.start()

    os.makedirs(SHARED_DIR,   exist_ok=True)
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)

    try:
        while True:
            print_menu(peer_id, args.listen_port, args.tracker_host, args.tracker_port)
            choice = input("Lựa chọn: ").strip()

            if choice == "1":
                # ── Chia sẻ file ──
                src = input("Đường dẫn file cần chia sẻ: ").strip().strip("'\"")
                if not os.path.exists(src):
                    print(f"  Lỗi: Không tìm thấy file.")
                    continue
                meta_path = os.path.join(SHARED_DIR, os.path.basename(src) + ".meta.json")
                try:
                    client.share_file(src, meta_path)
                    print(f"  - Đang Seed: {os.path.basename(src)}")
                    print(f"  - Metadata: {meta_path}")
                except Exception as e:
                    print(f"  Lỗi: {e}")

            elif choice == "2":
                # ── Tải file 
                meta_path = input("Đường dẫn file .meta.json: ").strip().strip("'\"")
                if not os.path.exists(meta_path):
                    print(f"  Lỗi: Không tìm thấy file metadata.")
                    continue
                try:
                    client.download_file(meta_path, DOWNLOAD_DIR)
                    print(f"  - Đã bắt đầu tải ngầm — chọn mục 3 để xem tiến độ.")
                except Exception as e:
                    print(f"  Lỗi: {e}")

            elif choice == "3":
                # ── Xem tiến độ ──
                tasks = client.get_status_list()
                if not tasks:
                    print("  Chưa có file nào.")
                else:
                    print(f"\n  {'Tên file':<30} {'Loại':<8} {'Tiến độ':<9} {'Mảnh':<16} Trạng thái")
                    print(f"  {'-'*80}")
                    for t in tasks:
                        print(f"  {t['name'][:28]:<30} {t['type']:<8} {t['progress']:<9} {t['pieces']:<16} {t['status']}")

            elif choice == "4":
                break

            else:
                print("  Lựa chọn không hợp lệ.")

    except KeyboardInterrupt:
        print("\nĐang dừng...")
    finally:
        client.stop()
        print("Đã thoát.")


if __name__ == "__main__":
    main()
