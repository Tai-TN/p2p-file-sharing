"""
Nhiều tracker cho một peer (việc 8B — tracker dự phòng).

Ý tưởng lấy từ BEP 12 (multitracker) của BitTorrent, rút gọn cho P2PShare:

* ANNOUNCE gửi tới **mọi** tracker (song song); một tracker lỗi không làm hỏng cả lượt.
* Mỗi peer được ghi nhớ là do tracker nào trả về. Đục lỗ UDP và relay chỉ thành công
  khi cả hai peer cùng nối vào một tracker, nên luôn đi qua tracker đã trả về peer kia.
* Kênh signal mở tới mọi tracker cùng lúc (``SignalHub``): tracker chính sập thì các
  tracker còn lại vẫn chuyển tiếp được yêu cầu đục lỗ / lời mời relay, không cần
  "chuyển đổi" gì; kênh tới tracker sập tự thử nối lại.

Các tracker chạy độc lập, không đồng bộ với nhau; mã tracker không phải sửa.
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

Tracker = Tuple[str, int]

MAX_TRACKERS = 5           # Chặn meta liệt kê hàng loạt tracker làm app mở quá nhiều kết nối.
DEAD_AFTER_FAILS = 2       # Lỗi liên tiếp bao nhiêu lần thì coi tracker là đang sập.
RETRY_DEAD_AFTER = 60.0    # Giây; tracker đang sập chỉ được thử lại sau khoảng này.


def parse_tracker(text: str) -> Tracker:
    """
    Đọc ``"host:port"`` thành ``(host, port)``.

    Raises:
        ValueError: chuỗi sai định dạng hoặc cổng ngoài 1–65535.
    """
    text = str(text or "").strip()
    host, sep, port_text = text.rpartition(":")
    if not sep or not host or not port_text.isdigit():
        raise ValueError(f"Tracker '{text}' phải có dạng địa_chỉ:cổng")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"Cổng tracker '{text}' phải trong khoảng 1–65535")
    return host.strip("[]"), port


def parse_tracker_list(text: str) -> List[Tracker]:
    """Đọc danh sách tracker cách nhau bởi dấu phẩy, dấu chấm phẩy hoặc xuống dòng."""
    items = [p for p in str(text or "").replace(";", ",").replace("\n", ",").split(",") if p.strip()]
    return merge_trackers([parse_tracker(p) for p in items])


def format_tracker(tracker: Tracker) -> str:
    return f"{tracker[0]}:{tracker[1]}"


def merge_trackers(*groups: Iterable[Tracker]) -> List[Tracker]:
    """Gộp nhiều danh sách tracker, bỏ trùng, giữ thứ tự xuất hiện, tối đa ``MAX_TRACKERS``."""
    result: List[Tracker] = []
    for group in groups:
        for tracker in group:
            key = (str(tracker[0]).lower(), int(tracker[1]))
            if all((h.lower(), p) != key for h, p in result):
                result.append((str(tracker[0]), int(tracker[1])))
    return result[:MAX_TRACKERS]


def trackers_from_meta(meta: Dict[str, Any]) -> List[Tracker]:
    """Lấy danh sách tracker trong ``.meta.json`` (``trackers`` mới, rồi ``tracker`` cũ); bỏ mục hỏng."""
    found: List[Tracker] = []
    raw = meta.get("trackers")
    candidates = (list(raw) if isinstance(raw, list) else []) + [meta.get("tracker")]
    for item in candidates:
        if not isinstance(item, str):
            continue
        try:
            found.append(parse_tracker(item))
        except ValueError:
            continue
    return merge_trackers(found)


def trackers_listed_in_meta(meta: Dict[str, Any]) -> List[Tracker]:
    """
    Chỉ các tracker trong danh sách ``trackers`` (meta tạo bởi bản có tracker dự phòng).

    Dùng để app tự học tracker dự phòng. Không học từ trường ``tracker`` cũ: meta cũ
    thường mang địa chỉ tracker đã bỏ, học vào chỉ làm danh sách thêm tracker chết.
    """
    raw = meta.get("trackers")
    if not isinstance(raw, list):
        return []
    found: List[Tracker] = []
    for item in raw:
        if isinstance(item, str):
            try:
                found.append(parse_tracker(item))
            except ValueError:
                continue
    return merge_trackers(found)


class TrackerPool:
    """
    Trạng thái sống/chết của từng tracker và peer nào do tracker nào trả về.

    Thread-safe; mỗi TransferEngine giữ một pool cho file của nó.
    """

    def __init__(self, trackers: List[Tracker]):
        if not trackers:
            raise ValueError("Cần ít nhất một tracker")
        self.trackers: List[Tracker] = merge_trackers(trackers)
        self._lock = threading.Lock()
        self._fails: Dict[Tracker, int] = {t: 0 for t in self.trackers}
        self._ok: Dict[Tracker, Optional[bool]] = {t: None for t in self.trackers}
        self._errors: Dict[Tracker, str] = {}
        self._last_try: Dict[Tracker, float] = {}
        self._peer_trackers: Dict[str, List[Tracker]] = {}

    def record_ok(self, tracker: Tracker) -> None:
        with self._lock:
            self._fails[tracker] = 0
            self._ok[tracker] = True
            self._errors.pop(tracker, None)

    def record_fail(self, tracker: Tracker, error: str = "") -> None:
        with self._lock:
            self._fails[tracker] = self._fails.get(tracker, 0) + 1
            if self._fails[tracker] >= DEAD_AFTER_FAILS or self._ok.get(tracker) is None:
                self._ok[tracker] = False
            if error:
                self._errors[tracker] = error

    def is_alive(self, tracker: Tracker) -> bool:
        """Tracker chưa thử lần nào cũng coi là sống."""
        with self._lock:
            return self._ok.get(tracker) is not False

    def any_ok(self) -> Optional[bool]:
        """True nếu ít nhất một tracker trả lời; False nếu mọi tracker đều lỗi; None nếu chưa thử."""
        with self._lock:
            states = list(self._ok.values())
        if any(s is True for s in states):
            return True
        if states and all(s is False for s in states):
            return False
        return None

    def remember_peers(self, tracker: Tracker, peers: List[Dict[str, Any]]) -> None:
        """Ghi nhận các peer mà ``tracker`` vừa trả về."""
        with self._lock:
            for peer in peers:
                peer_id = peer.get("peer_id") if isinstance(peer, dict) else None
                if not isinstance(peer_id, str):
                    continue
                seen = self._peer_trackers.setdefault(peer_id, [])
                if tracker not in seen:
                    seen.append(tracker)

    def trackers_for(self, peer_id: str) -> List[Tracker]:
        """
        Các tracker nên dùng để đục lỗ / mở relay tới ``peer_id``, theo thứ tự ưu tiên.

        Trước hết là các tracker còn sống đã trả về peer đó (theo thứ tự trong danh sách),
        sau đó mới tới các tracker còn sống khác. Tracker đang sập để cuối cùng.
        """
        with self._lock:
            seen = set(self._peer_trackers.get(peer_id, []))
            alive = [t for t in self.trackers if self._ok.get(t) is not False]
            dead = [t for t in self.trackers if self._ok.get(t) is False]
        known = [t for t in alive if t in seen]
        return known + [t for t in alive if t not in seen] + dead

    def status(self) -> List[Dict[str, Any]]:
        """Trạng thái từng tracker cho giao diện."""
        with self._lock:
            return [{"tracker": format_tracker(t), "ok": self._ok.get(t),
                     "error": self._errors.get(t, "")} for t in self.trackers]

    def _due_trackers(self) -> List[Tracker]:
        """
        Tracker nên thử ở lượt này: mọi tracker còn sống, cộng tracker đang sập đã quá
        ``RETRY_DEAD_AFTER`` giây chưa thử lại. Nhờ vậy một tracker chết không làm mỗi
        lượt ANNOUNCE phải chờ hết thời gian kết nối.
        """
        now = time.monotonic()
        with self._lock:
            due = [t for t in self.trackers
                   if self._ok.get(t) is not False
                   or now - self._last_try.get(t, 0.0) >= RETRY_DEAD_AFTER]
            if not due:
                due = list(self.trackers)
            for t in due:
                self._last_try[t] = now
        return due

    def request_all(self, fn: Callable[[Tracker], Any], timeout: float = 8.0) -> Dict[Tracker, Any]:
        """
        Gọi ``fn(tracker)`` song song cho các tracker đến lượt thử, cập nhật trạng thái sống/chết.

        Returns:
            ``{tracker: kết quả}`` chỉ gồm các tracker gọi thành công.
        """
        results: Dict[Tracker, Any] = {}
        targets = self._due_trackers()
        if len(targets) == 1:
            tracker = targets[0]
            try:
                results[tracker] = fn(tracker)
                self.record_ok(tracker)
            except Exception as exc:
                self.record_fail(tracker, str(exc))
                raise
            return results

        errors: Dict[Tracker, Exception] = {}
        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            futures = {tracker: pool.submit(fn, tracker) for tracker in targets}
            deadline = time.monotonic() + timeout
            for tracker, future in futures.items():
                try:
                    results[tracker] = future.result(timeout=max(0.1, deadline - time.monotonic()))
                    self.record_ok(tracker)
                except Exception as exc:
                    errors[tracker] = exc
                    self.record_fail(tracker, str(exc) or type(exc).__name__)
        if not results and errors:
            # Mọi tracker đều lỗi: ném lỗi đầu tiên để nơi gọi xử lý như khi chỉ có một tracker.
            first = next(iter(errors.values()))
            raise ConnectionError("; ".join(f"{format_tracker(t)}: {e}" for t, e in errors.items())) from first
        return results


class SignalHub:
    """
    Gom các kênh signal tới nhiều tracker, dùng thay một ``TrackerSignalChannel`` đơn.

    Giữ cùng giao diện mà TransferEngine dùng (``is_connected``, ``request_punch``),
    thêm tham số ``prefer`` để đục lỗ qua tracker đã trả về peer đích.
    """

    def __init__(self, factory: Callable[[Tracker], Any]):
        """
        Args:
            factory: hàm tạo một kênh signal (chưa ``start``) cho một tracker.
        """
        self._factory = factory
        self._lock = threading.Lock()
        self._channels: Dict[Tracker, Any] = {}
        self._stopped = False

    def ensure(self, trackers: Iterable[Tracker], wait: bool = False) -> None:
        """
        Mở thêm kênh tới các tracker chưa có (kênh tự thử nối lại nếu tracker đang sập).

        Args:
            wait: True thì chờ từng kênh kết nối xong (dùng lúc khởi động app); False thì
                kết nối chạy nền để tracker chết không làm đứng giao diện tới vài giây.
        """
        for tracker in trackers:
            with self._lock:
                if self._stopped or tracker in self._channels or len(self._channels) >= MAX_TRACKERS:
                    continue
                channel = self._factory(tracker)
                self._channels[tracker] = channel
            if wait:
                channel.start()
            else:
                threading.Thread(target=channel.start, daemon=True,
                                 name=f"signal-{format_tracker(tracker)}").start()

    def channels(self) -> Dict[Tracker, Any]:
        with self._lock:
            return dict(self._channels)

    @property
    def is_connected(self) -> bool:
        return any(ch.is_connected for ch in self.channels().values())

    def connected_trackers(self) -> List[Tracker]:
        return [t for t, ch in self.channels().items() if ch.is_connected]

    def request_punch(self, target_peer_id: str, prefer: Optional[List[Tracker]] = None) -> bool:
        """Gửi yêu cầu đục lỗ qua kênh đang nối đầu tiên theo thứ tự ``prefer``."""
        channels = self.channels()
        order = list(prefer or []) + [t for t in channels if t not in (prefer or [])]
        for tracker in order:
            channel = channels.get(tracker)
            if channel is not None and channel.is_connected and channel.request_punch(target_peer_id):
                return True
        return False

    def update_endpoint(self, ip: str, udp_port: int, candidates: list) -> None:
        """Máy vừa đổi mạng: đăng ký lại địa chỉ mới với mọi tracker (không chờ mạng)."""
        for channel in self.channels().values():
            channel.update_endpoint(ip, udp_port, candidates)

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            channels = list(self._channels.values())
            self._channels.clear()
        for channel in channels:
            try:
                channel.stop()
            except Exception:
                pass
