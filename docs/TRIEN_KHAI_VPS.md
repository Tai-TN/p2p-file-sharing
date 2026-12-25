# Chạy tracker và relay trên VPS

Ứng dụng chia sẻ file qua hai mạng Internet mà không cần Tailscale. Tracker và relay
dùng **cùng một cổng TCP**. Hai peer sau NAT chỉ cần mở kết nối TCP outbound tới VPS;
UDP outbound được dùng khi thử đường trực tiếp. Dữ liệu giữa hai peer mặc định được
mã hóa, nhưng chưa xác thực khóa (xem mục Giới hạn).

## 1. Chuẩn bị VPS

- VPS Linux có IPv4 công khai, Python 3 và một cổng TCP inbound, ví dụ `8000`.
- Cho phép `8000/tcp` trong firewall của VPS **và** firewall/security group của nhà
  cung cấp. Peer không cần mở cổng inbound khi dùng relay.
- Chép hoặc clone source vào `/opt/p2p-file-sharing`. Không cần cài Python dependency.

Tạo bí mật đủ dài bằng `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'`.
Lưu bí mật trong `/etc/p2p-file-sharing/tracker.env` với quyền chỉ root đọc:

```ini
P2P_TRACKER_SECRET=thay-bang-bi-mat-ngau-nhien
```

Nếu chạy lâu dài bằng systemd, tạo `/etc/systemd/system/p2p-tracker.service`:

```ini
[Unit]
Description=P2P tracker and TCP relay
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=p2p
WorkingDirectory=/opt/p2p-file-sharing
EnvironmentFile=/etc/p2p-file-sharing/tracker.env
ExecStart=/usr/bin/python3 /opt/p2p-file-sharing/run_tracker.py --host 0.0.0.0 --port 8000
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
```

Tạo user hệ thống `p2p`, cấp quyền đọc source cho user đó và đặt quyền `600` cho
file bí mật. Sau đó chạy `sudo systemctl daemon-reload`,
`sudo systemctl enable --now p2p-tracker` và xem log bằng
`journalctl -u p2p-tracker -f`. Có thể chạy thử trực tiếp bằng
`P2P_TRACKER_SECRET='...' python3 run_tracker.py --host 0.0.0.0 --port 8000`.
Không đưa bí mật vào repository hoặc log.

### Xem thống kê và điều khiển tracker

`run_tracker.py` mở thêm cổng quản trị `8001`, **chỉ trên `127.0.0.1`**. Không mở cổng
này trên firewall. SSH vào VPS rồi chạy (cần `sudo` để đọc file bí mật):

```sh
cd /opt/p2p-file-sharing
sudo python3 tracker_ctl.py --env-file /etc/p2p-file-sharing/tracker.env
```

Lệnh trên hiện bảng tổng quan, tự làm mới mỗi 2 giây, `Ctrl+C` để thoát mà không dừng
tracker. Thêm một trong các lệnh con sau để xem chi tiết một lần:

| Lệnh con | Nội dung |
| --- | --- |
| `peers` | Public IP, NAT type, thời gian signal online, số file, băng thông relay từng peer |
| `relay` | Phiên relay đang chạy: hai peer, file, tốc độ, số byte đã chuyển |
| `swarms` | File đang chia sẻ và tiến độ từng peer |
| `events`, `blocks` | Hoạt động gần đây, danh sách chặn |
| `kick PEER_ID` | Gỡ peer khỏi mọi file; peer có thể quay lại ở lần báo danh sau |
| `block PEER_ID`, `unblock PEER_ID` | Chặn / bỏ chặn peer nhận và báo danh file |

- Số liệu và danh sách chặn nằm trong bộ nhớ, mất khi khởi động lại tracker.
- `block` không ngắt signal hay phiên relay đang chạy của peer đó.
- Băng thông relay là số byte tracker chuyển tiếp. VPS nhận rồi gửi lại nên lưu lượng
  mạng thực tế gấp khoảng hai lần.
- NAT type suy từ địa chỉ STUN mà client gửi: `symmetric`, `open`, `không STUN` hoặc
  `chưa rõ` (thường là cone). Tracker không biết đục lỗ UDP có thành công hay không.
- Đổi cổng bằng `--admin-port` ở cả hai lệnh; `run_tracker.py --admin-port 0` để tắt.

## 2. Chạy hai peer

Đặt **cùng** `P2P_TRACKER_SECRET` trên VPS và cả hai máy. Ví dụ trên Linux:

```sh
export P2P_TRACKER_SECRET='thay-bang-bi-mat-giong-VPS'
python3 run_client.py 6881 VPS_IPV4 --tracker-port 8000 --transport auto
```

Trên máy seeder, chọn `1` để chia sẻ file. Chuyển file `.meta.json` sang leecher,
chạy client cùng lệnh (có thể dùng cổng lắng nghe `6882`), rồi chọn `2` để tải.
`auto` thử TCP trực tiếp (bỏ qua IP LAN private khi hai peer khác `public_ip`,
timeout thăm dò 2 giây); không được thì tải **ngay** qua `RELAY`, đồng thời đục lỗ
UDP ngầm và chuyển sang `DIRECT_UDP` khi thông (phát hiện **Symmetric NAT** thì ở
lại `RELAY`). UDP đứt thì relay chạy lại sau khoảng 5 giây và client tự thử nâng
lại. `--transport tcp` và `--transport udp` dùng để chỉ thử đường trực tiếp. `--advertise-ip` chỉ dùng khi có địa chỉ **TCP** thực sự truy cập
được; không nhập public IP lấy từ STUN vào tham số này.

Đường TCP trực tiếp và `RELAY` dùng frame `PIECE` nhị phân (`0x01`, tương thích
ngược JSON Base64), `TCP_NODELAY` và pipeline tối đa 4 yêu cầu mảnh. Đường UDP
(`P2PF`, buffer socket 4 MiB) mặc định tải tối đa bốn mảnh song song, sử dụng gói
1200 B, SACK 256-bit, Adaptive RTO (`80 ms – 1.5 s`), Fast Retransmit và điều khiển
tốc độ AIMD kèm pacing nhẹ. Cửa sổ gửi (số gói chờ ACK của mỗi mảnh) **tự điều chỉnh**
từ 8 tới 256 gói theo đường truyền và được nhớ cho từng máy nhận, không cần chỉnh tay.
Chỉ cần cập nhật máy seeder là có tác dụng. `--udp-parallel 1..4` trên leecher và
`--udp-window 16..256` trên seeder (hạ mức trần, mặc định 256) chỉ dùng khi muốn so
cấu hình; ví dụ `--udp-window 64` cho mức trần của các bản trước. Seeder in `ACK`,
`gửi_lại`, `cửa_sổ`, RTT trung bình và RTT cao theo từng mảnh: nếu RTT tăng cao làm
mạng nhà bị giật lúc đang gửi thì hạ mức trần. Leecher in tốc độ `DIRECT_UDP` tính từ byte đã kiểm
tra SHA-256; tốc độ tổng còn bao gồm thời gian tìm đường. Để so công bằng, thử
cùng một file từ 0% trên hai mạng Internet, lặp lại vài lần và so trung vị tốc độ.

Xem log hoặc mục tiến độ để biết `DIRECT_TCP`, `DIRECT_UDP` hay `RELAY`. Dùng
`sha256sum` trên file nguồn và file nhận để xác nhận nội dung trùng nhau. Khi thử
Internet, tắt Tailscale trên cả hai máy và dùng hai mạng khác nhau. Để kiểm tra
fallback, chặn đường peer trực tiếp nhưng vẫn cho hai máy kết nối outbound tới
VPS: log phải hiện `RELAY` và file nhận có SHA-256 trùng nguồn. Để kiểm tra đổi
mạng, đang tải thì chuyển máy từ Wi-Fi sang 4G: log hiện `Mạng đã đổi` và tải tiếp,
không cần mở lại app.

## Giới hạn

- Nếu một peer không kết nối TCP outbound được tới VPS, relay cũng không hoạt động.
- Bí mật chung và mã phiên giới hạn người dùng relay; nội dung file được mã hóa riêng
  giữa hai peer (`protocol/secure.py`), nên người chỉ nghe lén không đọc được. Khóa công
  khai chưa được xác thực: relay hoặc máy đứng giữa cố tình tráo khóa vẫn đọc được file.
- Hai máy cùng tắt mã hóa (`--no-encrypt`, hoặc mục Bảo mật trong Cài đặt nâng cao) thì
  đường trực tiếp gửi rõ; dữ liệu qua relay vẫn được mã hóa.
- Máy chạy bản chưa có mã hóa không tải chung được với bản này; mọi peer phải cùng cập
  nhật và cài `cryptography` (`requirements.txt`). Tracker/VPS không cần gói này.
- `auto` tải cùng lúc từ tối đa 4 peer (mục "Số luồng tải song song" trong Cài đặt
  nâng cao). Mỗi peer đi qua relay chiếm một phiên; relay cho tối đa 8 phiên mỗi máy
  và 32 phiên tổng, hết chỗ thì client chờ rồi thử lại.
- Đổi mạng được phát hiện trong vòng 15 giây sau khi có mạng mới. Máy **chia sẻ** đổi
  mạng thì máy tải có thể đứng khoảng 20–30 giây rồi mới tải tiếp, vì tracker chưa
  biết ngay kết nối cũ đã chết.
- Kiểm thử localhost xác nhận logic relay, không chứng minh kết nối qua hai NAT thật.
