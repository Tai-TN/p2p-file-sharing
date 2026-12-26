"""
Cầu nối giữa giao diện (JavaScript) và P2PClient.

Mọi phương thức public của PeerApi được pywebview đưa sang JS dưới dạng
`window.pywebview.api.<tên>()`. Thuộc tính nội bộ phải bắt đầu bằng "_" để
pywebview không cố đưa chúng sang JS.
"""
import itertools
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional

from app.config import AppConfig
from app.log_buffer import LogBuffer
from peer.client import P2PClient, STATE_PAUSED, _format_nat_detail, check_tracker
from storage.metainfo import collect_files, load_metainfo, path_total_size
from storage.safe_path import UnsafeMetaError
from peer.tracker_pool import format_tracker, parse_tracker_list

try:  # pywebview chỉ cần khi chạy app thật; test có thể import module này mà không cần nó.
    import webview
except ImportError:  # pragma: no cover
    webview = None


TRACKER_CHECK_INTERVAL = 30.0  # Giây giữa hai lần tự kiểm tra Tracker


def _ok(**data) -> Dict[str, Any]:
    return {"ok": True, **data}


def _err(message: str) -> Dict[str, Any]:
    return {"ok": False, "error": message}


def _path_key(path: str) -> str:
    return os.path.normcase(os.path.abspath(path))


def _is_deleted(path: str) -> bool:
    """File đã bị xóa hay chuyển đi. Mất cả thư mục chứa (ổ USB chưa cắm) thì chưa tính là xóa."""
    return not os.path.exists(path) and os.path.isdir(os.path.dirname(os.path.abspath(path)))


def _backup_trackers(config) -> list:
    """Danh sách tracker dự phòng trong cấu hình; mục sai định dạng thì bỏ qua cả danh sách."""
    try:
        return parse_tracker_list(config["backup_trackers"])
    except ValueError as exc:
        print(f"[App] Bỏ qua tracker dự phòng: {exc}")
        return []


class PeerApi:
    def __init__(self, config: AppConfig, log_buffer: LogBuffer):
        self._cfg = config
        self._log = log_buffer
        self._window = None
        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}  # Các lượt chia sẻ đang tính SHA-256
        self._job_ids = itertools.count(1)
        self._needs_restart = False
        self._start_error: Optional[str] = None
        self._tracker_ok: Optional[bool] = None
        self._last_saved_tasks = ""
        # Mục của lần mở trước chưa khôi phục được; vẫn ghi lại vào tasks.json để không bị mất.
        self._unrestored: List[Dict[str, Any]] = [
            t for t in (config.load_tasks() if config["auto_resume"] else [])
            if all(t.get(k) and isinstance(t[k], str) for k in ("meta_path", "file_path"))]
        self._closing = False
        self._nat_checking = False

        self._client = P2PClient(
            peer_id=config["peer_name"],
            listen_port=config["listen_port"],
            tracker_host=config["tracker_host"],
            tracker_port=config["tracker_port"],
            backup_trackers=_backup_trackers(config),
            regular_slots=config["regular_slots"],
            optimistic_slots=config["optimistic_slots"],
            choking_interval=float(config["choking_interval"]),
            max_workers=config["max_workers"],
            upload_rate_limit=self._upload_limit_bytes(),
            encrypt=config["encrypt"],
        )

    def _upload_limit_bytes(self) -> Optional[float]:
        """Quy đổi ``upload_limit_kbps`` trong cấu hình sang byte/giây cho ``PeerNode``.

        Returns:
            Số byte/giây nếu ``upload_limit_kbps > 0``, ngược lại ``None`` (không giới hạn).
        """
        kbps = int(self._cfg["upload_limit_kbps"] or 0)
        return kbps * 1024.0 if kbps > 0 else None

    # ── Vòng đời ──────────────────────────────────────────────────────── #

    def _attach_window(self, window) -> None:
        self._window = window

    def _start(self) -> None:
        """Mở cổng lắng nghe, rồi khôi phục nhiệm vụ cũ (nếu bật) trên luồng nền."""
        try:
            self._client.start()
        except OSError as e:
            self._start_error = (f"Không mở được cổng {self._cfg['listen_port']} ({e}). "
                                 "Đổi cổng lắng nghe trong Cài đặt rồi khởi động lại app.")
            print(f"[App] Lỗi: {self._start_error}")
            return
        threading.Thread(target=self._tracker_watch_loop, daemon=True).start()
        if self._cfg["auto_resume"]:
            threading.Thread(target=self._restore_tasks, daemon=True).start()

    def _shutdown(self) -> None:
        if self._closing:
            return  # Đã dừng rồi (ví dụ restart_app rồi cửa sổ đóng)
        self._closing = True
        self._persist_tasks()
        if self._start_error is None:
            self._client.stop()

    def _tracker_watch_loop(self) -> None:
        """Kiểm tra Tracker định kỳ để thanh trạng thái luôn đúng, kể cả khi chưa có file nào."""
        while not self._closing:
            # "Ổn" khi ít nhất một tracker (chính hoặc dự phòng) trả lời.
            self._tracker_ok = any(check_tracker(host, port) for host, port in self._client.trackers)
            next_check = time.monotonic() + TRACKER_CHECK_INTERVAL
            while time.monotonic() < next_check:
                if self._closing:
                    return
                time.sleep(0.1)

    def _restore_tasks(self) -> None:
        with self._lock:
            saved = list(self._unrestored)
        for task in saved:
            meta_path, file_path = task["meta_path"], task["file_path"]
            is_share = task.get("type") == "Share"
            try:
                if _is_deleted(meta_path) or (is_share and _is_deleted(file_path)):
                    self._forget_unrestored(file_path)
                elif not os.path.exists(meta_path) or (is_share and not os.path.exists(file_path)):
                    print(f"[App] Chưa mở được '{file_path}', giữ lại cho lần mở sau")
                elif is_share:
                    self._start_share_job(file_path, meta_path)  # Xong thì _run_share_job tự gỡ
                else:
                    self._client.download_file(meta_path, os.path.dirname(file_path),
                                               start_paused=bool(task.get("paused")))
                    self._forget_unrestored(file_path)
            except Exception as e:
                print(f"[App] Lỗi khôi phục '{file_path}': {e}")
                self._forget_unrestored(file_path, error=e)

    def _forget_unrestored(self, path: str, error: Optional[Exception] = None) -> None:
        """Mục đã khôi phục hoặc hỏng hẳn. Lỗi mạng, lỗi ổ đĩa (OSError) thì giữ để lần sau thử lại."""
        if isinstance(error, OSError):
            return
        with self._lock:
            self._unrestored = [t for t in self._unrestored
                                if _path_key(t["file_path"]) != _path_key(path)]

    def _persist_tasks(self) -> None:
        """Ghi danh sách nhiệm vụ ra tasks.json (chỉ ghi khi có thay đổi)."""
        # Đọc phần đang chờ trước snapshot: mục vừa chuyển sang chạy sẽ có ở ít nhất một bên.
        with self._lock:
            waiting = [{"type": "Share", "meta_path": job["meta_path"],
                        "file_path": job["path"], "paused": False}
                       for job in self._jobs.values() if job["state"] == "running"]
            waiting += self._unrestored
        tasks = []
        for t in self._client.snapshot()["tasks"]:
            tasks.append({
                "type": t["type"],
                "meta_path": t["meta_path"],
                "file_path": t["file_path"],
                "paused": t["state"] == STATE_PAUSED,
            })
        listed = {_path_key(t["file_path"]) for t in tasks}
        for t in waiting:
            key = _path_key(t["file_path"])
            if key not in listed:
                listed.add(key)
                tasks.append(t)
        encoded = json.dumps(tasks, sort_keys=True)
        if encoded != self._last_saved_tasks:
            self._cfg.save_tasks(tasks)
            self._last_saved_tasks = encoded

    # ── Trạng thái ────────────────────────────────────────────────────── #

    def get_state(self, last_log_id: int = 0) -> Dict[str, Any]:
        snap = None if self._start_error else self._client.snapshot()
        if snap is not None:
            if snap["tracker_ok"] is None:
                snap["tracker_ok"] = self._tracker_ok
            self._persist_tasks()
        with self._lock:
            jobs = [dict(j) for j in self._jobs.values()]
            # Lượt chia sẻ đã xong quá 15 giây thì không cần hiện nữa
            now = time.time()
            for job_id in [k for k, j in self._jobs.items()
                           if j["state"] != "running" and now - j["finished_at"] > 15]:
                del self._jobs[job_id]
        return {
            "client": snap,
            "jobs": jobs,
            "logs": self._log.since(int(last_log_id or 0)),
            "start_error": self._start_error,
            "needs_restart": self._needs_restart,
            "config": dict(self._cfg.values),
        }

    # ── Hộp thoại chọn file / thư mục ─────────────────────────────────── #

    def _dialog(self, kind, file_types=()) -> Optional[str]:
        if self._window is None or webview is None:
            return None
        result = self._window.create_file_dialog(kind, allow_multiple=False, file_types=file_types)
        if not result:
            return None
        return result[0] if isinstance(result, (list, tuple)) else result

    def pick_file(self) -> Optional[str]:
        return self._dialog(webview.FileDialog.OPEN)

    def pick_meta_file(self) -> Optional[str]:
        return self._dialog(webview.FileDialog.OPEN,
                            ("File metadata (*.meta.json;*.json)", "Tất cả (*.*)"))

    def pick_folder(self) -> Optional[str]:
        return self._dialog(webview.FileDialog.FOLDER)

    # ── Chia sẻ file ──────────────────────────────────────────────────── #

    def share(self, path: str) -> Dict[str, Any]:
        if self._start_error:
            return _err(self._start_error)
        if not path or not os.path.exists(path):
            return _err("Không tìm thấy file hoặc thư mục. Chọn lại.")
        path = os.path.normpath(path)
        name = os.path.basename(path)
        if os.path.isdir(path):
            if not name:
                return _err("Không chia sẻ được cả ổ đĩa. Hãy chọn một thư mục.")
            if path_total_size(path) == 0:
                return _err("Thư mục không có dữ liệu để chia sẻ.")
        elif os.path.getsize(path) == 0:
            return _err("File rỗng, không có gì để chia sẻ.")
        os.makedirs(self._cfg["meta_dir"], exist_ok=True)
        meta_path = os.path.join(self._cfg["meta_dir"], name + ".meta.json")
        job_id = self._start_share_job(path, meta_path)
        return _ok(job_id=job_id)

    def _start_share_job(self, path: str, meta_path: str) -> str:
        job_id = str(next(self._job_ids))
        is_folder = os.path.isdir(path)
        entries = collect_files(path) if is_folder else None
        job = {
            "id": job_id, "path": os.path.abspath(path), "name": os.path.basename(os.path.normpath(path)),
            "size": sum(e[1] for e in entries) if is_folder else os.path.getsize(path),
            "is_folder": is_folder, "file_count": len(entries) if is_folder else 1,
            "meta_path": meta_path,
            "stage": "hash", "done": 0, "total": 0,
            "state": "running", "error": None, "info_hash": None, "finished_at": 0.0,
        }
        with self._lock:
            self._jobs[job_id] = job
        threading.Thread(target=self._run_share_job, args=(job_id,), daemon=True).start()
        return job_id

    def _run_share_job(self, job_id: str) -> None:
        with self._lock:
            job = self._jobs[job_id]
            path, meta_path = job["path"], job["meta_path"]

        def progress(stage: str, done: int, total: int) -> None:
            with self._lock:
                job.update(stage=stage, done=done, total=total)

        try:
            # File .meta.json cũ trùng tên nhưng là file khác → tạo lại.
            if os.path.exists(meta_path):
                try:
                    old = load_metainfo(meta_path)
                    if (old["info"]["file_size"] != path_total_size(path)
                            or ("files" in old["info"]) != os.path.isdir(path)):
                        os.remove(meta_path)
                except Exception:
                    os.remove(meta_path)
            had_meta = os.path.exists(meta_path)
            try:
                info_hash = self._client.share_file(path, meta_path, progress_cb=progress)
            except UnsafeMetaError as e:
                raise ValueError(f"Có tên tệp không dùng được trên mọi máy: {e}") from e
            except ValueError:
                if not had_meta:
                    raise
                # Metadata cũ cùng kích thước nhưng nội dung khác → băm lại một lần.
                os.remove(meta_path)
                info_hash = self._client.share_file(path, meta_path, progress_cb=progress)
            self._forget_unrestored(path)
            with self._lock:
                job.update(state="done", info_hash=info_hash, finished_at=time.time())
        except Exception as e:
            print(f"[App] Lỗi chia sẻ {os.path.basename(path)}: {e}")
            self._forget_unrestored(path, error=e)
            with self._lock:
                job.update(state="error", error=str(e), finished_at=time.time())

    # ── Tải file ──────────────────────────────────────────────────────── #

    def preview(self, meta_path: str, download_dir: str = "") -> Dict[str, Any]:
        if self._start_error:
            return _err(self._start_error)
        if not meta_path or not os.path.isfile(meta_path):
            return _err("Không tìm thấy file .meta.json.")
        try:
            info = self._client.preview_meta(meta_path, download_dir or self._cfg["download_dir"])
        except UnsafeMetaError as e:
            return _err(f"File .meta.json không an toàn, đã từ chối: {e}")
        except (ValueError, KeyError, TypeError):
            return _err("File này không phải .meta.json hợp lệ.")
        except OSError as e:
            return _err(f"Không đọc được file: {e}")
        return _ok(preview=info, meta_path=os.path.abspath(meta_path))

    def download(self, meta_path: str, download_dir: str = "") -> Dict[str, Any]:
        if self._start_error:
            return _err(self._start_error)
        target_dir = download_dir or self._cfg["download_dir"]
        try:
            info_hash = self._client.download_file(meta_path, target_dir)
        except Exception as e:
            return _err(f"Không bắt đầu tải được: {e}")
        self._learn_trackers(meta_path)
        return _ok(info_hash=info_hash)

    def _learn_trackers(self, meta_path: str) -> None:
        """
        Tự thêm tracker dự phòng ghi trong meta vào Cài đặt, để những file mình chia sẻ
        sau này cũng mang đủ danh sách. Lỗi ở đây không ảnh hưởng tới việc tải.
        """
        try:
            added = self._client.learn_trackers_from_meta(load_metainfo(meta_path))
            if added:
                backups = [format_tracker(t) for t in self._client.trackers[1:]]
                self._cfg.update({"backup_trackers": ", ".join(backups)})
        except Exception as exc:
            print(f"[App] Không lưu được tracker dự phòng học từ meta: {exc}")

    # ── Điều khiển nhiệm vụ ───────────────────────────────────────────── #

    def pause(self, info_hash: str) -> Dict[str, Any]:
        return _ok() if self._client.pause_task(info_hash) else _err("Không tạm dừng được file này.")

    def resume(self, info_hash: str) -> Dict[str, Any]:
        return _ok() if self._client.resume_task(info_hash) else _err("Không tiếp tục được file này.")

    def remove(self, info_hash: str, delete_file: bool = False) -> Dict[str, Any]:
        ok = self._client.remove_task(info_hash, delete_file=bool(delete_file))
        self._persist_tasks()
        return _ok() if ok else _err("Không tìm thấy file trong danh sách.")

    def open_folder(self, path: str) -> Dict[str, Any]:
        """Mở thư mục chứa file (và chọn sẵn file đó trên Windows)."""
        if not path:
            return _err("Không có đường dẫn.")
        try:
            if os.path.isfile(path) and sys.platform == "win32":
                subprocess.Popen(["explorer", "/select,", os.path.normpath(path)])
            else:
                folder = path if os.path.isdir(path) else os.path.dirname(path)
                if sys.platform == "win32":
                    os.startfile(folder)
                elif sys.platform == "darwin":
                    subprocess.Popen(["open", folder])
                else:
                    subprocess.Popen(["xdg-open", folder])
            return _ok()
        except OSError as e:
            return _err(f"Không mở được thư mục: {e}")

    # ── Cài đặt ───────────────────────────────────────────────────────── #

    def save_settings(self, values: Dict[str, Any]) -> Dict[str, Any]:
        """Lưu cấu hình mới từ giao diện và áp dụng ngay các mục không cần khởi động lại.

        Args:
            values: Từ điển giá trị cài đặt từ form giao diện.

        Returns:
            Kết quả chuẩn ``{"ok": True, "needs_restart": bool}`` hoặc thông báo lỗi.
        """
        try:
            needs_restart = self._cfg.update(values or {})
        except ValueError as e:
            return _err(str(e))
        # Cập nhật giới hạn upload ngay lập tức trên PeerNode đang chạy.
        self._client.set_upload_rate_limit(self._upload_limit_bytes())
        if needs_restart:
            self._needs_restart = True
        return _ok(needs_restart=self._needs_restart)

    def check_nat(self) -> Dict[str, Any]:
        """Kiểm tra loại NAT và Public IP qua STUN (RFC 3489) theo yêu cầu người dùng.

        Returns:
            Từ điển ``{"ok": True, "nat": str, "nat_info": dict}`` nếu kiểm tra xong,
            hoặc ``{"ok": False, "error": str}`` nếu đang kiểm tra hoặc có lỗi mạng.
        """
        with self._lock:
            if self._nat_checking:
                return _err("Đang kiểm tra NAT, vui lòng đợi xong.")
            self._nat_checking = True
        try:
            info = self._client.check_nat()
            detail = _format_nat_detail(info)
            endpoint = f"{info.public_ip}:{info.public_port}" if info.public_port else (info.public_ip or "không rõ IP")
            nat_text = f"{endpoint} ({info.nat_type})"
            print(f"[App] Kiểm tra NAT xong: {nat_text}")
            return _ok(nat=nat_text, nat_info=detail)
        except Exception as e:
            return _err(f"Kiểm tra NAT thất bại: {e}")
        finally:
            with self._lock:
                self._nat_checking = False

    def verify_integrity(self, info_hash: str) -> Dict[str, Any]:
        """Xác minh SHA-256 trên đĩa cho nhiệm vụ ``info_hash`` theo yêu cầu từ giao diện.

        Args:
            info_hash: Mã băm định danh nhiệm vụ cần kiểm tra.

        Returns:
            Kết quả chi tiết gồm số mảnh hợp lệ, mảnh hỏng và SHA-256 toàn file (nếu là file đơn).
        """
        if not isinstance(info_hash, str) or not info_hash:
            return _err("Mã file không hợp lệ.")
        try:
            result = self._client.verify_task_integrity(info_hash)
            return _ok(**result)
        except KeyError as e:
            return _err(str(e).strip("'"))
        except Exception as e:
            return _err(f"Không kiểm tra được SHA-256: {e}")

    def test_tracker(self, host: str, port: Any) -> Dict[str, Any]:
        try:
            port_num = int(port)
        except (TypeError, ValueError):
            return _err("Cổng tracker phải là số.")
        if check_tracker(str(host).strip(), port_num):
            return _ok()
        return _err(f"Không kết nối được tracker {host}:{port_num}.")

    def restart_app(self) -> Dict[str, Any]:
        """Khởi động lại app để áp dụng cài đặt mới."""
        self._shutdown()
        env = os.environ.copy()
        if getattr(sys, "frozen", False):
            cmd: List[str] = [sys.executable] + sys.argv[1:]
            # Bản .exe (PyInstaller --onefile): nếu không đặt biến này, app mới dùng
            # chung thư mục giải nén _MEIxxxx của app cũ, nên app cũ thoát không xóa
            # được thư mục đó và hiện cảnh báo "Failed to remove temporary directory".
            env["PYINSTALLER_RESET_ENVIRONMENT"] = "1"
        else:
            cmd = [sys.executable] + sys.argv
        subprocess.Popen(cmd, env=env)
        if self._window is not None:
            self._window.destroy()
        return _ok()

    # ── Nhật ký ───────────────────────────────────────────────────────── #

    def clear_logs(self) -> Dict[str, Any]:
        self._log.clear()
        return _ok()

    def export_logs(self, dest_path: str = "") -> Dict[str, Any]:
        """Xuất toàn bộ nhật ký hiện có trong bộ đệm ra file ``.log`` (UTF-8).

        Args:
            dest_path: Đường dẫn đích tùy chọn; nếu rỗng sẽ mở hộp thoại Lưu (khi có cửa sổ)
                hoặc tự ghi vào ``<data_dir>/logs/``.

        Returns:
            ``{"ok": True, "path": str, "count": int}``, ``{"ok": True, "cancelled": True}``
            nếu người dùng hủy hộp thoại, hoặc ``{"ok": False, "error": str}``.
        """
        stamp = time.strftime("%Y%m%d-%H%M%S")
        default_name = f"p2p-log-{stamp}.log"
        target_path = ""
        try:
            if dest_path:
                target_path = os.path.abspath(str(dest_path))
            elif self._window is not None and webview is not None:
                result = self._window.create_file_dialog(
                    webview.FileDialog.SAVE,
                    directory=self._cfg.data_dir,
                    save_filename=default_name,
                    file_types=("File nhật ký (*.log)", "Tất cả (*.*)"),
                )
                chosen = result[0] if isinstance(result, (list, tuple)) and result else result
                if not chosen:
                    return _ok(cancelled=True)
                target_path = os.path.abspath(str(chosen))
            else:
                target_path = os.path.join(self._cfg.data_dir, "logs", default_name)
        except Exception as e:
            return _err(f"Không mở được hộp thoại lưu nhật ký: {e}")

        lines = self._log.since(0)
        try:
            parent = os.path.dirname(target_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            with open(target_path, "w", encoding="utf-8") as f:
                for entry in lines:
                    ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(entry["time"]))
                    f.write(f"[{ts}] [{entry['level']}] {entry['text']}\n")
            return _ok(path=target_path, count=len(lines))
        except OSError as e:
            return _err(f"Không xuất được file nhật ký: {e}")
