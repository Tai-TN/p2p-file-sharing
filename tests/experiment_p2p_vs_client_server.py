"""
Thí nghiệm CHẠY THẬT so sánh P2P với khách – chủ khi số máy tải tăng:

  - P2P         : máy tải lấy mảnh từ seeder và từ nhau (chế độ tự động, mặc định của ứng dụng)
  - Khách – chủ : cùng chương trình, chỉ khác là máy tải chỉ được biết seeder

Kịch bản: 1 Tracker + 1 seeder + N máy tải vào cùng lúc, trên localhost, mỗi máy upload
tối đa RATE. Đo lúc máy CUỐI CÙNG tải xong, đặt cạnh cận dưới lý thuyết (Kurose & Ross):
  khách – chủ: N·F/us            P2P: max(F/us, N·F/(us + N·ui))

Chạy (ở thư mục gốc dự án):   python tests/experiment_p2p_vs_client_server.py   (khoảng 17 phút)
Kết quả: tests/experiment_results/p2p_vs_client_server.png + .csv
Cần matplotlib:  pip install matplotlib
"""
import contextlib
import csv
import hashlib
import io
import os
import statistics
import sys
import tempfile
import threading
import time

from experiment_peer_selection import free_port
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from peer.peer_node import PeerNode  # noqa: E402
from peer.transfer_engine import TransferEngine  # noqa: E402
from storage.metainfo import create_metainfo  # noqa: E402
from storage.piece_manager import PieceManager  # noqa: E402
from tracker.tracker_server import TrackerServer  # noqa: E402

# ═══════════════════ THAM SỐ THÍ NGHIỆM (chỉnh ở đây) ═══════════════════ #
MB = 1024 * 1024
FILE_SIZE = 64 * MB
RATE = 4 * MB              # băng thông upload của mỗi máy, kể cả seeder (byte/giây)
LEECHERS = [1, 2, 4, 8]
RUNS = 3
MAX_SECONDS = 400
# ════════════════════════════════════════════════════════════════════════ #

MODELS = {"cs": "Khách – chủ", "p2p": "P2P (dự án)"}
COLORS = {"cs": "#eb6834", "p2p": "#2a78d6"}
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "experiment_results")


class ClientServerEngine(TransferEngine):
    """Khách – chủ: chỉ được biết seeder."""

    def _discover_peers(self, *args, **kwargs):
        return [p for p in super()._discover_peers(*args, **kwargs) if p.get("peer_id") == "seeder"]


def lower_bound(model, n):
    if model == "cs":
        return n * FILE_SIZE / RATE
    return max(FILE_SIZE / RATE, n * FILE_SIZE / (RATE + n * RATE))


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).digest()


def run_once(model, n, source, meta, folder):
    """Trả về (giây tới khi máy cuối tải xong, % mảnh lấy từ seeder)."""
    tracker_port = free_port()
    tracker = TrackerServer(host="127.0.0.1", port=tracker_port)
    tracker.start()
    time.sleep(0.1)
    engine_class = TransferEngine if model == "p2p" else ClientServerEngine
    peers = []
    for k in range(n + 1):
        peer_id = f"leecher_{k}" if k else "seeder"
        pm = PieceManager(os.path.join(folder, f"{peer_id}.bin") if k else source, meta)
        port = free_port()
        node = PeerNode(peer_id, "127.0.0.1", port, pm, upload_rate_limit=RATE)
        node.start_listening()
        peers.append((pm, node, engine_class(peer_id, "127.0.0.1", tracker_port, port, pm,
                                             transport="auto", my_ip="127.0.0.1")))
    seeder_pm, seeder_node, seeder = peers[0]
    seeder_pm.verify_all_pieces()
    seeder.start_announcing(peer_node=seeder_node)
    leechers = peers[1:]
    try:
        start = time.perf_counter()
        for _, node, engine in leechers:
            threading.Thread(target=engine.start_download, args=(node,), daemon=True).start()
        while not all(pm.is_complete() for pm, _, _ in leechers):
            if time.perf_counter() - start > MAX_SECONDS:
                raise TimeoutError(f"{model}, N={n}: quá {MAX_SECONDS} giây chưa tải xong")
            time.sleep(0.01)
        elapsed = time.perf_counter() - start
        for pm, _, _ in leechers:
            assert sha256(pm.target_file_path) == sha256(source), "SHA-256 không khớp"
        got = [{p: m.total for p, m in engine.peer_meters.items()} for _, _, engine in leechers]
        from_seeder = sum(g.get("seeder", 0) for g in got) / sum(sum(g.values()) for g in got)
        return elapsed, 100 * from_seeder
    finally:
        stops = [threading.Thread(target=engine.stop) for _, _, engine in peers]
        for t in stops:
            t.start()
        for t in stops:
            t.join()
        for pm, node, _ in peers:
            node.stop()
            pm.close()
        tracker.stop()


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    rows = []
    with tempfile.TemporaryDirectory(prefix="p2p_vs_cs_", ignore_cleanup_errors=True) as work:
        source = os.path.join(work, "source.bin")
        with open(source, "wb") as f:
            f.write(os.urandom(FILE_SIZE))
        meta = create_metainfo(source)
        print(f"File {FILE_SIZE / MB:g} MB, {len(meta['info']['pieces'])} mảnh, "
              f"mỗi máy upload {RATE / MB:g} MB/s, {RUNS} lần chạy\n")
        for n in LEECHERS:
            for model, label in MODELS.items():
                for run in range(1, RUNS + 1):
                    with tempfile.TemporaryDirectory(dir=work, ignore_cleanup_errors=True) as folder:
                        with contextlib.redirect_stdout(io.StringIO()):
                            seconds, seeder_pct = run_once(model, n, source, meta, folder)
                    rows.append({"model": label, "leechers": n, "run": run,
                                 "seconds": round(seconds, 3), "pct_from_seeder": round(seeder_pct, 1),
                                 "lower_bound": round(lower_bound(model, n), 3)})
                done = [r for r in rows if r["model"] == label and r["leechers"] == n]
                print(f"N={n}  {label:<12} {statistics.mean(r['seconds'] for r in done):6.2f} s"
                      f"  (cận dưới {lower_bound(model, n):5.2f} s)"
                      f"  từ seeder {statistics.mean(r['pct_from_seeder'] for r in done):5.1f}%"
                      f"  ({', '.join('%.2f' % r['seconds'] for r in done)})")

    with open(os.path.join(OUT_DIR, "p2p_vs_client_server.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    plot(rows)
    print(f"\nĐã lưu đồ thị và CSV vào: {OUT_DIR}")


def plot(rows):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ink, quiet, grid = "#0b0b0b", "#52514e", "#e4e3df"
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 11, "axes.edgecolor": quiet,
        "axes.labelcolor": ink, "xtick.color": quiet, "ytick.color": quiet,
        "axes.spines.top": False, "axes.spines.right": False,
    })
    fig, ax = plt.subplots(figsize=(9, 5.2))
    for (model, label), marker in zip(MODELS.items(), "so"):
        ys = [statistics.mean(r["seconds"] for r in rows if r["model"] == label and r["leechers"] == n)
              for n in LEECHERS]
        ax.plot(LEECHERS, [lower_bound(model, n) for n in LEECHERS], color=COLORS[model],
                linewidth=1.5, linestyle=(0, (4, 3)), alpha=0.7, label=f"{label}, cận dưới lý thuyết")
        ax.plot(LEECHERS, ys, color=COLORS[model], linewidth=2, marker=marker, markersize=8,
                markeredgecolor="white", label=f"{label}, đo được")
        ax.annotate(f"{ys[-1]:.1f} s".replace(".", ","), (LEECHERS[-1], ys[-1]), xytext=(9, 0),
                    textcoords="offset points", va="center", color=ink)
    ax.set_title("Thêm máy tải, P2P chậm đi ít hơn nhiều so với khách – chủ", loc="left",
                 fontsize=14, fontweight="bold", color=ink, pad=26)
    ax.text(0, 1.02, f"Thời gian tới khi máy cuối cùng tải xong tệp {FILE_SIZE / MB:g} MB, "
                     f"trung bình {RUNS} lần (thấp hơn là tốt hơn)",
            transform=ax.transAxes, fontsize=10.5, color=quiet)
    ax.set_xticks(LEECHERS)
    ax.set_xlabel("Số máy tải N")
    ax.set_ylabel("Thời gian (giây)")
    ax.set_ylim(bottom=0)
    ax.grid(axis="y", color=grid, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, loc="upper left")
    fig.tight_layout()
    fig.savefig(os.path.join(OUT_DIR, "p2p_vs_client_server.png"), dpi=160)
    plt.close(fig)


if __name__ == "__main__":
    main()
