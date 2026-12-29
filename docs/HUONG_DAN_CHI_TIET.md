# TÀI LIỆU HƯỚNG DẪN CHI TIẾT & GIẢI THÍCH MÃ NGUỒN DỰ ÁN P2P FILE SHARING

Tài liệu này giải thích chi tiết kiến trúc hệ thống, danh sách tất cả các hàm đã code, tham số đầu vào, kết quả đầu ra, luồng chạy thực tế và logic chi tiết từng dòng code của dự án chia sẻ file ngang hàng (P2P File Sharing).

> Cập nhật: Chế độ mặc định hiện là `auto`: tải ngay qua TCP trực tiếp (lọc IP
> private khi khác `public_ip`) hoặc relay TCP trên tracker, đồng thời đục lỗ UDP
> ngầm và chuyển sang UDP khi thông. Tải cùng lúc từ nhiều peer; máy đổi mạng thì
> tự lấy địa chỉ mới, không phải mở lại app. Hướng dẫn chạy trên VPS và giới hạn ở
> [TRIEN_KHAI_VPS.md](TRIEN_KHAI_VPS.md).
> TCP trực tiếp và relay dùng `PeerConnection` với **Binary `PIECE` framing**
> (`0x01`, tương thích ngược JSON Base64), `TCP_NODELAY`, **pipelining tối đa
> 4 request** và cơ chế choking. Đường UDP dùng giao thức `P2PF` (chunk 1200 B,
> SACK 256-bit, Adaptive RTO, Fast Retransmit, AIMD + pacing, buffer 4 MiB,
> cửa sổ gửi tự điều chỉnh, tối đa 256 gói) và không dùng thông điệp choking.

---

## TỔNG QUAN KIẾN TRÚC MẠNG P2P

```
 +--------------------------------------------------------------------+
 |                           TRACKER SERVER                           |
 |            (Quản lý danh sách Peer chia sẻ file theo Hash)          |
 +--------------------------------------------------------------------+
                   ^                               ^
      1. Announce  |                               | 1. Announce
      & Get Peers  v                               v & Get Peers
       +-----------------------+              +-----------------------+
       |   PEER A (Seeder)     |<============>|   PEER B (Leecher)    |
       |   (Đã có 100% file)   | 2. Direct P2P|   (Đang tải từng     |
       +-----------------------+    Transfer  |    mảnh Piece)        |
                                              +-----------------------+
```

---

## PHẦN 1: GIAO THỨC MẠNG & FRAMING PROTOCOL (`protocol/messages.py`)

File: [protocol/messages.py](file:///home/taitn/Study/Năm 3/PBL4/p2p-file-sharing/protocol/messages.py)

### 1.1. Các hàm xử lý Socket Framing

- **`MAX_MESSAGE_BYTES = 2 * 1024 * 1024`** (2 MiB), **`BINARY_PIECE_TAG = 0x01`**, **`_BINARY_PIECE_HEADER = struct.Struct(">IBI")`**.
- **`recv_exact(sock, num_bytes) -> bytes`**: Đọc đủ `num_bytes`; ném `EOFError` nếu socket đóng sớm.
- **`enable_tcp_nodelay(sock)`**: Bật `TCP_NODELAY` trên socket peer và relay để giảm độ trễ gửi frame nhỏ (bỏ qua nếu socket không hỗ trợ).
- **`send_msg(sock, payload: dict) -> bool`**:
  - Với `PIECE` có `data` dạng `bytes`/`bytearray`: gửi frame nhị phân **`[4B length][0x01][4B piece_index][raw bytes]`**, giảm 25% băng thông so với Base64 và gửi tách header/payload để tránh copy thừa.
  - Các thông điệp còn lại (bao gồm `PIECE` JSON cũ): đóng gói JSON UTF-8 với **4-byte length prefix**; kiểm tra `piece_index` và giới hạn `MAX_MESSAGE_BYTES`.
- **`recv_msg(sock) -> dict`**: Đọc length prefix, chặn frame quá 2 MiB; nhận diện byte tag `0x01` để giải mã Binary `PIECE` (trả `data` dạng `bytes`) và vẫn tương thích ngược với `PIECE` JSON Base64 cũ. Ném exception nếu EOF, timeout, header hoặc JSON sai.
- **`encode_message_body()`** & **`decode_message_body()`**: Đóng gói và đọc nội dung thông điệp (phần sau 4 byte độ dài). `send_msg`/`recv_msg` và kênh mã hóa `SecureChannel` (`protocol/secure.py`) dùng chung hai hàm này, nên `PIECE` và `BITFIELD` có cùng định dạng ở cả hai kênh.
- **`BINARY_BITFIELD_TAG = 0x02`**: `send_msg` gửi `BITFIELD` theo frame **`[4B length][0x02][4B tổng số mảnh][1 bit/mảnh]`** (mảnh 0 là bit cao nhất của byte đầu, bit thừa bằng 0); `recv_msg` trả lại danh sách `bool`. Frame sai độ dài, có bit thừa khác 0 hoặc vượt `MAX_PIECES` (1.048.576 mảnh) bị từ chối. Sau khi bắt tay, frame này đi trong kênh mã hóa. Vẫn đọc được `BITFIELD` JSON, nhưng bản cũ không đọc được frame `0x02` nên các máy cần cập nhật cùng lúc.
- **`pack_bitfield()`** & **`unpack_bitfield()`**: Nén và giải nén danh sách `bool` thành 1 bit/mảnh.

### 1.2. Danh sách Message Builders

- `create_announce_msg()`, `create_get_peers_msg()`, `create_handshake_msg()`, `create_bitfield_msg()`, `create_have_msg()`, `create_request_msg()`, `create_piece_msg()`, `create_keepalive_msg()`.

### 1.3. Tùy chọn mã hóa (`encrypt`)

Mặc định dữ liệu giữa hai peer được mã hóa bằng X25519 + AES-256-GCM (`protocol/secure.py`). Người dùng tắt được ở **Cài đặt nâng cao → Bảo mật** hoặc bằng `run_client.py --no-encrypt`, rồi khởi động lại app. Chỉ khi **cả hai máy cùng tắt** và **nối thẳng** thì dữ liệu mới gửi rõ:

| Máy A | Máy B | Nối thẳng (TCP, UDP) | Relay |
|---|---|---|---|
| bật | bật | mã hóa | mã hóa |
| bật | tắt | mã hóa | mã hóa |
| tắt | tắt | **không mã hóa** | mã hóa |

- **TCP**: máy tắt mã hóa thêm `"plain": true` vào `HANDSHAKE`. Máy kia cũng tắt thì trả `"plain": true` trong `HANDSHAKE_RESPONSE`, và hai bên dùng tiếp socket thô thay cho `SecureChannel`. Máy đang bật bỏ qua cờ này, nên sửa gói bắt tay trên đường truyền cũng không ép được nó gửi rõ.
- **UDP**: `REQUEST` của máy tắt mã hóa mang số gói `PLAIN_OK = 1`. Máy gửi cũng tắt thì trả mảnh bằng gói `PLAIN_DATA = 6` (phần đầu 21 byte + dữ liệu). `REQUEST`, `SACK`, `NAK` vẫn được mã hóa và lựa chọn tính riêng cho từng lượt gửi, nên gói giả mạo không đổi được nó. Máy đang bật bỏ mọi gói `PLAIN_DATA`.
- **Khi không mã hóa**: người trên đường truyền đọc được nội dung file; SHA-256 từng mảnh vẫn loại dữ liệu bị sửa. Giao diện hiện nhãn "không mã hóa", theo mảnh nhận được thật chứ không theo cài đặt.
- **Chạy chung với bản khác**: bản có mã hóa nhưng chưa có tùy chọn này vẫn tải chung được, và kết nối đó luôn mã hóa. Bản chưa có mã hóa vẫn bị từ chối, kể cả khi đã tắt mã hóa.

---

## PHẦN 2: QUẢN LÝ STORAGE & PIECE MANAGER (`storage/`)

### 2.1. Module Metainfo File (`storage/metainfo.py`)

- **`choose_piece_length(file_size) -> int`**: Chọn kích thước mảnh theo dung lượng file: đến 256 MiB dùng 256 KiB, đến 1 GiB dùng 512 KiB, lớn hơn dùng 1 MiB. Với thư mục, tính theo tổng dung lượng các tệp.
- **`create_metainfo(file_path, piece_length=None, tracker_url) -> dict`**: Đọc file gốc, chia thành các mảnh (tự chọn kích thước nếu `piece_length` để trống), tính mã băm SHA-256 từng mảnh và mã băm định danh duy nhất `info_hash` cho file.
- **`save_metainfo()`** & **`load_metainfo()`**: Đọc/ghi file `.meta.json`.

### 2.2. Module PieceManager (`storage/piece_manager.py`)

- **`PieceManager.__init__()`**: Khởi tạo mảng `bitfield = [False] * num_pieces` và đối tượng khóa đa luồng `self.file_lock = threading.Lock()`.
- **`_initialize_storage()`**: Tạo file trống và tiền phân bổ dung lượng (`truncate`). Khi tiếp tục tải, engine xác minh lại SHA-256 của từng mảnh trên đĩa.
- **`mark_all_pieces_valid()`**: Đánh dấu toàn bộ bitfield hợp lệ không băm lại; chỉ dùng trong `P2PClient.share_file()` khi `.meta.json` vừa được tạo mới (tránh băm SHA-256 hai lần).
- **`_get_piece_bounds(piece_index)`**: Tính vị trí byte `offset = piece_index * piece_length` trên đĩa.
- **`read_piece(piece_index)`**: Kiểm tra mảnh đã có chưa, sau đó đọc dữ liệu từ đĩa bọc trong `with self.file_lock:`.
- **`write_piece(piece_index, data)`**: Kiểm tra SHA-256 trước, ghi qua file handle dùng chung, `flush()` và cập nhật `bitfield[piece_index] = True`.

---

## PHẦN 3: MÁY CHỦ TRACKER SERVER (`tracker/`)

### 3.1. Class `TrackerState` (`tracker/state.py`)

- **`register_peer(...)`**: Đăng ký hoặc cập nhật thời gian `last_seen` của Peer trong cấu trúc Swarm `swarms[info_hash]`. Nếu `event == "stopped"`, xóa Peer ra khỏi Swarm.
- **`get_peers(...)`**: Trả về danh sách peer đang chia sẻ file gồm `peer_id`, `ip`, `port` và `public_ip` (từ STUN nếu có), tự động loại trừ chính nút gửi yêu cầu (`exclude_peer_id`).
- **`cleanup_stale_peers()`**: Quét dọn các Peer "chết" quá thời hạn timeout (60 giây).

### 3.2. Class `TrackerServer` (`tracker/tracker_server.py`)

- **`start()`**: Bind socket `(host, port)`, lắng nghe TCP và khởi chạy luồng ngầm `_accept_loop` và `_periodic_cleanup`.
- **`_handle_client(conn, addr)`**: Tiếp nhận thông điệp JSON từ Peer, phân loại `ANNOUNCE` hoặc `GET_PEERS` và trả về kết quả qua socket.

---

## PHẦN 4: PEER CLIENT & TRANSFER ENGINE (`peer/`)

Đây là bộ não trung tâm điều khiển việc kết nối P2P trực tiếp giữa các nút Peer với nhau và tải dữ liệu song song.

---

### 4.1. Thuật toán chọn mảnh Rarest-First (`peer/selection.py`)

File: [peer/selection.py](file:///home/taitn/Study/Năm 3/PBL4/p2p-file-sharing/peer/selection.py)

#### 🔹 `choose_next_piece(missing_pieces: List[int], peer_bitfields: Dict[str, List[bool]], strategy: str = "rarest_first") -> Optional[int]`
- **Mục đích**: Quyết định mảnh (`piece_index`) nào nên được tải tiếp theo từ danh sách các mảnh còn thiếu `missing_pieces`.
- **Tham số**:
  - `missing_pieces`: Danh sách các chỉ số piece mà local peer chưa có (VD: `[0, 2, 4]`).
  - `peer_bitfields`: Dictionary `{ peer_id: bitfield_list }` của tất cả các Peer đang kết nối với mình.
  - `strategy`: Chuỗi chiến lược (`"rarest_first"` hoặc `"random"`).
- **Trả về**: `int` (Chỉ số mảnh nên tải tiếp), hoặc `None` nếu không có mảnh nào khả dụng.
- **Logic hoạt động**:
  1. Đếm số lượng Peer sở hữu mảnh `i` trong `missing_pieces`.
  2. Tìm tần suất sở hữu nhỏ nhất `min_freq` ($> 0$).
  3. Lọc ra danh sách các mảnh có độ hiếm cao nhất trong mạng P2P.
  4. Trả về mảnh hiếm nhất để luồng worker ưu tiên tải trước.

#### 🔹 `rank_pieces(missing_pieces, peer_bitfields, strategy="rarest_first") -> List[int]`
- Xếp **toàn bộ** mảnh còn thiếu theo cùng tiêu chí với `choose_next_piece()`, mảnh cùng độ hiếm được xáo trộn. Chế độ `auto` xếp lại mỗi giây và khi có thêm peer, rồi lấy dần, nên file hàng nghìn mảnh không phải đếm lại độ hiếm cho từng mảnh.

---

### 4.2. Class `PeerNode` (`peer/peer_node.py`)

File: [peer/peer_node.py](file:///home/taitn/Study/Năm 3/PBL4/p2p-file-sharing/peer/peer_node.py)

Nút Peer đóng vai trò làm Server lắng nghe để phục vụ cho các Peer khác kết nối tới xin mảnh file (Seeding).

#### 🔹 `__init__(peer_id, host, port, piece_manager)`
- Khởi tạo các thuộc tính: `peer_id`, `host`, `port`, `piece_manager`, `info_hash`, và dictionary `active_sockets` lưu danh sách các kết nối P2P đang mở.

#### 🔹 `start_listening()`
- Bật TCP Socket lắng nghe kết nối tại cổng `port` (`bind` + `listen(64)`).
- Khởi chạy luồng chạy ngầm Daemon Thread `_accept_loop()`.

#### 🔹 `_accept_loop()`
- Vòng lặp `accept()` liên tục. Khi có kết nối P2P đến từ Peer khác, tạo 1 luồng worker `_handle_peer_connection(conn, addr)`.

#### 🔹 `_handle_peer_connection(conn, addr)`
- **Logic xử lý**:
  1. Đợi nhận thông điệp `HANDSHAKE` từ đối phương. Kiểm tra `info_hash` trong tin nhắn có đúng với file mình đang mở không.
  2. Phản hồi `HANDSHAKE_RESPONSE` và gửi ngay tin nhắn `BITFIELD` (báo mảng mảnh mình đang sở hữu).
  3. Vào vòng lặp nhận tin nhắn từ đối phương:
     - Nếu nhận `REQUEST(piece_index)`: Đọc dữ liệu mảnh từ đĩa qua `piece_manager.read_piece(piece_index)` và gửi phản hồi Binary `PIECE(piece_index, raw_bytes)`.
     - Nếu nhận `KEEP_ALIVE`: Bỏ qua duy trì kết nối.

#### 🔹 `broadcast_have(piece_index: int)`
- **Mục đích**: Phát tin nhắn `HAVE(piece_index)` cho tất cả các Peer đang kết nối mở socket với mình ngay sau khi vừa tải xong 1 mảnh mới.

#### 🔹 `stop()`
- Đặt `is_running = False`, đóng toàn bộ các kết nối socket trong `active_sockets` và đóng `server_socket`.

---

### 4.3. Class `TransferEngine` (`peer/transfer_engine.py`)

File: [peer/transfer_engine.py](file:///home/taitn/Study/Năm 3/PBL4/p2p-file-sharing/peer/transfer_engine.py)

Động cơ đa luồng chịu trách nhiệm hỏi Tracker, mở kết nối P2P tới các máy khác và tải song song các mảnh file.

#### 🔹 `__init__(peer_id, tracker_host, tracker_port, listen_port, piece_manager, max_workers=4)`
- Cấu hình địa chỉ Tracker, nút Peer Listener, và khởi tạo tập hợp `in_flight_pieces` (các mảnh đang được luồng worker tải) cùng đường dẫn file vết tiến độ `.progress.json`.

#### 🔹 `start_download(peer_node=None) -> bool`
- **Logic điều khiển**:
  1. Gửi `ANNOUNCE(event="started")` lên Tracker.
  2. Bắt đầu luồng gửi heartbeat định kỳ `_periodic_announce()`.
  3. Chế độ `auto` (mặc định): chạy `_auto_worker_loop()`, tải từ tối đa `max_workers` peer cùng lúc. Chế độ `tcp`: tạo nhóm **Worker Pool** gồm `max_workers` (4 luồng) chạy song song `_worker_loop()`.
  4. Vòng lặp chính ngủ `0.5s` và gọi `_save_progress()`.
  5. Khi `piece_manager.is_complete() == True`: Gửi `ANNOUNCE(event="completed")` báo Tracker đã thành Seeder, xóa file tiến độ và trả về `True`.

#### 🔹 `_announce_to_tracker(event="started") -> List[dict]`
- Mở kết nối TCP ngắn hạn tới Tracker Server, gửi tin nhắn `ANNOUNCE` chứa `downloaded` và `left`.
- Mở tiếp kết nối gửi `GET_PEERS` để lấy về danh sách các máy `[{"peer_id": ..., "ip": ..., "port": ...}]`.

#### 🔹 `_periodic_announce()`
- Vòng lặp vô tận ngủ 20 giây một lần (`time.sleep(20)`), gọi `_announce_to_tracker()` và cập nhật danh sách các máy mới qua `_update_peer_connections()`.

#### 🔹 `_update_peer_connections(peers_list)`
- Duyệt qua danh sách máy nhận từ Tracker. Mở kết nối socket TCP tới các máy mới chưa có trong `connected_peers`, gửi `HANDSHAKE` và nhận tin nhắn `BITFIELD` để cập nhật vào `connected_peers[p_id]`. Peer gửi `BITFIELD` khác số mảnh trong metadata bị từ chối.

#### 🔹 `_worker_loop(worker_id: int)`
- **Vòng lặp của từng luồng Worker**:
  1. Lấy danh sách các mảnh còn thiếu `missing` (loại bỏ các mảnh đang được luồng khác tải trong `in_flight_pieces`).
  2. Gọi `choose_next_piece()` theo thuật toán **Rarest-First** để chọn chỉ số mảnh `target_piece` tốt nhất.
  3. Thêm `target_piece` vào `in_flight_pieces` để các luồng khác không tải trùng.
  4. Gọi `_download_piece_from_any_peer(target_piece)` để xin dữ liệu mảnh.
  5. Xóa `target_piece` khỏi `in_flight_pieces`.

#### 🔹 `_download_piece_from_any_peer(piece_index) -> bool` / Pipelining (`peer/connection.py`, `peer/transfer_engine.py`, `peer/peer_selector.py`)
- **`PeerConnection.send_request()` / `receive_piece_or_control()`**: Tách gửi `REQUEST` và nhận phản hồi để hỗ trợ pipeline trên cùng socket TCP/Relay (bật `TCP_NODELAY`).
- **`TransferEngine.TCP_PIPELINE_DEPTH = 4`**: Duy trì hàng đợi FIFO tối đa 4 yêu cầu đang bay trên một phiên TCP/Relay. Khi nhận `CHOKE`, độ sâu giảm về 1; khi nhận `PIECE` hợp lệ, khôi phục về 4. Khi lỗi đường truyền, các slot dư được trả lại qua `PeerSelector.release_request()` để 1 lần rớt chỉ ghi nhận tối đa 1 thất bại.
- **`_extract_piece_bytes()`**: Nhận trực tiếp `bytes` từ Binary `PIECE` (`0x01`) và vẫn giải mã được JSON Base64 cũ để tương thích ngược.
- Gọi `piece_manager.write_piece(piece_index, data)` để ghi đĩa và kiểm tra checksum SHA-256; nếu thành công, gọi `peer_node.broadcast_have(piece_index)`.

#### 🔹 Tìm đường `auto` & Khởi động nhanh (`peer/client.py`, `peer/transfer_engine.py`)
- **`_should_try_direct_tcp(peer)`**: Bỏ qua dải private LAN / link-local (`10/8`, `172.16/12`, `192.168/16`, `169.254/16`) khi cả hai peer đều có `public_ip` khác nhau; vẫn thử cùng LAN, loopback và IP public/VPN (`--advertise-ip`). **`DIRECT_TCP_PROBE_TIMEOUT = 2.0s`**.
- **Tải từ nhiều peer (`_auto_worker_loop()`)**: hỏi tracker mỗi `20s`, mở cho mỗi peer một luồng `_auto_peer_loop()`, seeder trước, tối đa `max_workers` peer. Luồng này nối TCP thẳng nếu được, không thì đi `RELAY` ngay, không chờ đục lỗ. Còn seeder thì không mở relay tới máy đang tải dở (relay giới hạn 8 phiên mỗi peer). Seeder rớt giữa lượt thì thử lại sau khoảng `2s`. Peer nối TCP thẳng mà còn đang tải dở thì phiên không đóng khi hết mảnh để xin: nó chờ `HAVE` tối đa `HAVE_WAIT = 5s`, nhờ vậy các máy vào cùng lúc lấy được mảnh của nhau thay vì cùng dồn vào seeder. Danh sách peer lấy từ `_discover_peers()`: peer học qua PEX hoặc nhớ từ trước (có trường `source`) xếp sau peer tracker vừa trả về, vì có thể đã rời đi. Relay mở qua lần lượt các tracker biết peer đó (`_open_relay()`); mọi đường đều đi trong kênh mã hóa, trừ khi hai máy cùng tắt (mục 1.3).
- **Chia mảnh (`_claim_piece()`)**: mỗi phiên nhận một mảnh hiếm nhất chưa ai nhận (Rarest-First) trong `in_flight_pieces`, nên các peer không tải trùng nhau và máy nhanh tự nhận nhiều hơn. Khi mọi mảnh còn thiếu đều đã có phiên nhận, phiên rảnh tải trùng một mảnh để máy chậm không kéo dài đoạn cuối.
- **Nâng ngầm lên UDP (`_find_udp_peer()`)**: trong lúc relay đang tải, nhờ tracker cho hai bên đục lỗ, mỗi lúc một seeder: 3 lần đầu cách nhau `PUNCH_RETRY_INTERVAL = 6.0s`, sau đó mỗi `PUNCH_SLOW_INTERVAL = 60s`. Thông thì mở phiên UDP; relay chỉ thôi xin mảnh khi mảnh UDP đầu tiên đã về và qua SHA-256.
- **UDP đứt thì về relay**: UDP im lặng `UDP_SILENCE_LIMIT = 5.0s` thì relay chạy lại, UDP có gói trở lại thì relay nhường. Phiên UDP hỏng hẳn (một mảnh lỗi 3 lần) thì bỏ địa chỉ cũ và đục lỗ lại ngay. Đường im quá `KEEPALIVE_INTERVAL = 15s` (như khi tạm dừng lâu) cũng được đục lại trước khi dùng, vì NAT có thể đã đóng lỗ.
- **Chờ thay vì báo lỗi**: mất mạng hoặc relay hết chỗ (`RelayFullError`) thì chờ rồi thử lại. Chỉ dừng với "Không tải được qua RELAY sau 10 lượt" khi tracker vẫn trả lời mà 10 lượt liền không peer nào đưa được mảnh.
- **Đổi mạng giữa chừng (`P2PClient._on_stun_reply()`)**: cứ `15s` hỏi lại STUN trên chính socket UDP đang dùng. IP công khai, cổng hoặc IP LAN khác trước thì cập nhật `nat_info` cho mọi file, bỏ các lỗ NAT cũ, đăng ký lại kênh signaling tới mọi tracker với địa chỉ mới (`SignalHub.update_endpoint()`) và đục lỗ lại. App mở lúc chưa có mạng cũng tự có UDP khi mạng về.
- **Phát hiện Symmetric NAT**: `P2PClient.start()` đặt `NATType.SYMMETRIC` khi quan sát `> 1` mapping `srflx` khác nhau từ STUN; khi đó `_find_udp_peer()` không đục lỗ, chỉ dùng TCP trực tiếp và `RELAY`. Đổi sang mạng khác thì loại NAT về `UNKNOWN` và lại thử đục lỗ. Trong `nat/stun_client.py`, `_stun_request()` kiểm tra địa chỉ nguồn `resp_addr` khi bật `CHANGE_REQUEST` (tránh server RFC 5389 bỏ qua cờ này làm nhận diện nhầm `Full Cone NAT`), Test 3 và `gather_candidates()` lọc trùng theo địa chỉ IPv4 đã phân giải (tránh hỏi lặp server cùng IP như `stun.l.google.com` và `stun1.l.google.com`) rồi so sánh cả `public_ip` lẫn `public_port`, đồng thời tự động chuyển sang STUN server dự phòng hỗ trợ RFC 3489 (`stun.voipbuster.com:3478`) cho Test 2/Test 4 hoặc trả `NATType.UNKNOWN` nếu không có server nào hỗ trợ `CHANGE_REQUEST`.
- **Khôi phục tiến độ (`_load_progress()`)**: Bỏ qua bước băm SHA-256 trên file mới 0 byte khi không có `.progress.json` và file chưa tồn tại từ trước; khi resume luôn xác minh lại SHA-256 trên đĩa.

#### 🔹 `_save_progress()` & `_remove_progress_file()`
- Ghi đĩa file `.progress.json` chứa `info_hash`, `num_pieces` và `bitfield_hex` (1 bit/mảnh, viết dạng hex) để giao diện hiện phần trăm đã tải. `preview_meta()` vẫn đọc được danh sách `bitfield` của bản cũ.

#### 🔹 `stop()`
- Dừng `is_running = False` và đóng mọi kết nối đang mở, kể cả relay (`_close_auto_sockets()`), để các luồng tải thoát ngay.

---

## 🔄 LUỒNG CHẠY TỔNG THỂ KHI 1 PEER TẢI FILE (EXECUTION FLOW)

```mermaid
sequenceDiagram
    autonumber
    actor User as Máy Leecher (B)
    participant Engine as TransferEngine (B)
    participant Tracker as Tracker Server
    participant PeerA as Máy Seeder (A)
    participant Disk as PieceManager (B)

    User->>Engine: Bắt đầu tải file (start_download)
    Engine->>Tracker: ANNOUNCE (event="started", port=7002)
    Tracker-->>Engine: ANNOUNCE_RESPONSE (status="OK")
    Engine->>Tracker: GET_PEERS (info_hash)
    Tracker-->>Engine: GET_PEERS_RESPONSE ([Peer A: 127.0.0.1:7001])
    
    Engine->>PeerA: TCP Connect & HANDSHAKE (info_hash)
    PeerA-->>Engine: HANDSHAKE_RESPONSE & BITFIELD ([True, True, True])
    
    loop Pipeline TCP/Relay (tối đa 4 request, mỗi peer một luồng)
        Engine->>Engine: Nhận mảnh hiếm nhất chưa ai tải (_claim_piece, Rarest-First)
        Engine->>PeerA: REQUEST (piece_index=0..3)
        PeerA->>Engine: Binary PIECE [0x01][piece_index][raw bytes]
        Engine->>Disk: write_piece(0, data) -> Verify SHA-256
        Disk-->>Engine: Ghi đĩa thành công -> bitfield[0] = True
        Engine->>PeerA: broadcast_have(0)
    end

    Engine->>Tracker: ANNOUNCE (event="completed", left=0)
    Engine-->>User: 🎉 TẢI HOÀN TẤT 100% -> Chuyển sang chế độ Seeder
```

---

## PHẦN 5: TRUYỀN TRỰC TIẾP QUA UDP (`nat/udp_transfer.py`, `nat/hole_punch.py`)

- **Socket UDP dùng chung**: Cấu hình `SO_RCVBUF` và `SO_SNDBUF` lên **4 MiB** trong `P2PClient.start()`.
- **Giao thức `P2PF`**:
  - `CHUNK_SIZE = 1200` byte. Cửa sổ gửi tự điều chỉnh; `WINDOW = 256` chỉ là trần (hạ xuống `16–256` qua `--udp-window` khi cần thử nghiệm).
  - `REQUEST_RETRY_INTERVAL = 0.25s`, giới hạn upload `MAX_UPLOADS_PER_PEER = 4`, `MAX_TOTAL_UPLOADS = 16`.
  - Gói `SACK = 5` (struct `!I4Q`, payload 36 byte: `cum_ack` + bitmask **256-bit** cho tối đa 256 gói sau `cum_ack`). Phía nhận gửi SACK mỗi 8 gói mới, khi có 3 gói vượt thứ tự sau lỗ (và báo ngay khi lấp xong lỗ cũ), theo timer **15 ms**, và gửi **2 gói SACK hoàn tất** khi đủ mảnh.
  - **Phiên mã hóa khi đục lỗ lại**: mỗi lần mở app chỉ có một cặp khóa UDP, nên `HolePunchManager` giữ một `UdpSession` cho mỗi khóa công khai của peer và dùng tiếp khi đục lỗ lại. Tạo phiên mới sẽ đếm lại từ 0: trùng nonce AES-GCM và bị bên kia bỏ gói vì tưởng phát lại.
  - `NAK = 4`: bên gửi báo không có mảnh; ngược lại, bên nhận trả `NAK` khi gặp `DATA` của phiên đã bỏ (tạm dừng, hết giờ) để bên gửi dừng phiên đó ngay. Nhờ vậy tải tiếp không phải chờ phiên cũ hết `PIECE_TIMEOUT = 30s`. Bản cũ bỏ qua `NAK` chiều này nên vẫn chạy chung được, nhưng muốn hết chờ thì cả hai máy phải dùng bản mới.
- **Điều khiển phía gửi (`_send_piece`)**:
  - Rút toàn bộ hàng đợi ACK/SACK theo lô mỗi vòng và kiểm tra biên `cum_ack <= total_packets`.
  - **Adaptive RTO (Jacobson/Karels)**: `srtt + 4·rttvar + 30 ms`, khởi tạo `0.35s`, giới hạn `80 ms – 1.5 s`. Phần `30 ms` chừa chỗ cho bên nhận gom SACK. Có gói quá hạn thì RTO nhân đôi (tối đa một lần mỗi RTO, chỉ áp dụng cho các gói gửi từ lúc đó) cho tới khi có mẫu RTT mới, để seeder không dội gói vào máy đã tạm dừng hoặc mất mạng, và đo lại được khi RTT bỗng vọt lên quá RTO. Gói nằm ngoài tầm báo của SACK (hơn 256 gói sau chỗ thiếu đầu tiên) chưa tính là quá hạn, vì có thể đã tới nơi mà bên nhận chưa báo được.
  - **Fast Retransmit**: gửi lại ngay **mọi** gói còn thiếu có số thứ tự nhỏ hơn gói mới nhất đã tới nơi từ 3 bậc trở lên, cooldown lặp lại `max(0.05, srtt or 0.05)`.
  - **AIMD `cwnd`**: mảnh đầu tiên gửi cho một peer bắt đầu từ 16 gói, gấp đôi mỗi RTT tới `ssthresh`, sau đó `+1` gói mỗi RTT; không tăng khi mảnh đã hết gói để gửi. Khi RTT trung bình tới `0,5 s` thì trần tạm hạ về 64 gói, để đường gửi chậm có hàng đợi dài không bị dồn thêm. Chỉ giảm `× 0.7` (sàn `8`) khi một RTT mất quá `2%` cửa sổ và ít nhất 2 gói; mất lẻ tẻ thì chỉ gửi lại. Mỗi gói chỉ tính mất một lần, và gói gửi trước lần giảm gần nhất được bỏ qua vì thuộc cùng một sự cố, nên cửa sổ giảm tối đa 1 lần mỗi RTT.
  - **Nhớ theo peer (`_path_state`)**: gửi trọn một mảnh thì lưu `cwnd`, `ssthresh`, `srtt`, `rttvar`, `rto` theo địa chỉ UDP của peer để mảnh sau dùng tiếp, không dò lại từ 16. Mảnh hỏng thì xóa. Giữ tối đa 128 peer, chỉ trong RAM.
  - **Pacing**: chùm tối đa 4 gói rồi nghỉ `srtt / cwnd × số gói` (`0,5–5 ms`). Hệ điều hành đánh thức muộn bao nhiêu thì trừ vào các lần nghỉ sau bấy nhiêu (tối đa `30 ms`), nên timer 15,6 ms của Windows đời cũ không làm chậm việc gửi.
  - Log `[UDP upload]` của seeder in `cửa_sổ` là `cwnd` lúc gửi xong mảnh.
- **Theo dõi đường UDP (`HolePunchManager`)**: `last_heard(peer_id)` cho biết lần cuối có gói từ peer; `forget_endpoint()` / `forget_all_endpoints()` bỏ đường đã chết; `on_stun_reply(ip, port)` báo địa chỉ công khai hiện tại sau mỗi keepalive (chỉ nhận gói trả lời đúng mã giao dịch vừa gửi). `_receive_loop` không thoát khi Windows báo `ConnectionResetError` do gửi tới cổng đã đóng.
- **Quản lý hole punching (`HolePunchManager`)**: Cache kết quả phân giải DNS STUN trong `_keepalive_loop` và tách riêng `_punch_lock` để không giữ `_socket_lock` suốt 5 giây chạy `punch()`.

---

## PHẦN 6: GIAO DIỆN DESKTOP (`app/`)

Giao diện chạy qua `pywebview`, nối JavaScript với Python qua hai lớp cầu nối `PeerApi` và `TrackerApi`.

### 6.1. App Peer (`app/config.py`, `app/peer_api.py`, `app/ui/peer.html`, `app/ui/peer.js`)
- **Tracker mặc định**: `DEFAULTS["tracker_host"]` trong `app/config.py` (và mặc định của `run_client.py`) trỏ tới `54.206.125.121:8000`; cấu hình cũ đang lưu IP cũ `32.236.238.77` được tự động chuyển sang IP mới khi mở app (IP người dùng tự nhập khác vẫn giữ nguyên).
- **Public IP & Loại NAT**: `P2PClient.snapshot()` trả thêm `nat_info` (gồm `public_ip`, `public_port`, `nat_type`, `nat_label`, `can_hole_punch`) để hiển thị ngay trên thanh trên cùng và mục Cài đặt. Nút **Kiểm tra NAT** gọi `PeerApi.check_nat()` → `P2PClient.check_nat()`, chạy `STUNClient(local_port=0).get_nat_info()` trên cổng tạm để không đụng socket UDP đang mở của `HolePunchManager`: giữ nguyên `public_port` đang hoạt động khi cùng IP, không ghi đè trạng thái tốt bằng lỗi STUN tạm thời (`BLOCKED`/`UNKNOWN`), và không gán `public_port=0` vào `self.nat_info` của `TransferEngine`.
- **Bản đồ mảnh (Piece Map)**: `TransferEngine.snapshot()` trả thêm `in_flight_pieces`; `P2PClient.snapshot()` mã hóa trạng thái mảnh thành chuỗi `piece_states` tối đa 200 ô (`_encode_piece_map()`: `0` thiếu, `1` đã có, `2` đang tải, `3` có một phần khi gộp ô) để `peer.js` vẽ heatmap nhẹ ngay cả với file nhiều nghìn mảnh.
- **Giới hạn tốc độ upload (`upload_limit_kbps`)**: Cấu hình `0` (không giới hạn) hoặc `128–1.000.000` KB/s trong Cài đặt nâng cao (mức sàn `128 KB/s` giữ thời gian gửi mảnh lớn nhất 1 MiB dưới timeout đọc 15s của chế độ `auto`). `PeerApi.save_settings()` gọi `P2PClient.set_upload_rate_limit()` áp dụng trực tiếp lên `PeerNode.upload_rate_limit` mà không cần khởi động lại app (áp dụng cho luồng upload TCP/Relay; `PeerNode` ngủ từng lát ngắn tối đa `0.1s` để phản hồi nhanh khi đổi giới hạn hoặc dừng node).
- **Kiểm tra SHA-256 trên UI**: Nút **Kiểm tra SHA-256** gọi `PeerApi.verify_integrity(info_hash)` → `P2PClient.verify_task_integrity(info_hash)`, đọc từng mảnh trên đĩa ngoài lock để xác minh toàn bộ mảnh (hỗ trợ cả file đơn lẫn thư mục nhiều file), phân biệt rõ mảnh chưa tải (`missing_count`) với mảnh bị hỏng (`corrupted_count`) và trả mã SHA-256 toàn tệp (file đơn toàn vẹn) kèm nút sao chép.
- **Xuất nhật ký `.log`**: Nút **Xuất .log** trong mục Nhật ký gọi `PeerApi.export_logs()`, xuất toàn bộ dòng log trong `LogBuffer` ra file UTF-8 (hộp thoại lưu khi chạy cửa sổ, hoặc `<data_dir>/logs/` khi chạy không cửa sổ).

### 6.2. App Tracker Admin (`app/tracker_api.py`, `app/ui/tracker.html`, `app/ui/tracker.js`, `app/ui/chart.js`)
- **Nối số liệu từ `tracker/stats.py`**: `TrackerApi.get_state()` giữ nguyên `state` (tương thích ngược) và bổ sung `stats = collect_stats(self._server)`.
- **Tổng quan & Biểu đồ Relay**: Hiển thị số kênh **Signal Channel** đang nối, **Phiên Relay** (`active / max`), **Tốc độ Relay** và **Tổng dữ liệu Relay**, kèm biểu đồ băng thông Relay trực tiếp (tái sử dụng `SpeedChart` ở chế độ đơn tuyến `{ single: true }`) và bảng **Phiên Relay đang chạy**.
- **Bảng Peer mở rộng**: Ghép `stats.peers` theo `peer_id` vào bảng Peer của từng swarm để hiển thị `Public IP` (kèm LAN), loại `NAT`, trạng thái `Signal Channel` và dung lượng/tốc độ `Relay` theo từng peer; khi chưa có swarm nào vẫn hiển thị danh sách peer đang nối Signal Channel.

---

## SƠ ĐỒ TRỰC QUAN HÓA KIẾN TRÚC & CODEBASE

- **Sơ đồ kiến trúc tổng thể (Archify)**: [architecture.html](architecture.html) — sơ đồ tương tác kèm trích dẫn mã nguồn, ranh giới tiến trình và luồng fallback 3 tầng (`Direct TCP` → `UDP Hole Punch` → `TCP Relay`).
- **Bản đồ mặt bằng codebase (Floorplan)**: [floorplan.html](floorplan.html) — bản đồ tương tác 61 file mã nguồn, quan hệ import/RPC, 3 luồng xử lý chính và tour hướng dẫn (mở trực tiếp bằng trình duyệt).
