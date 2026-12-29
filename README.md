# P2PShare

Ứng dụng chia sẻ file ngang hàng (P2P) bằng Python, chạy được trong mạng LAN và qua Internet, kể cả khi hai máy đều nằm sau NAT.

File được chia thành mảnh và tải song song từ nhiều máy. Mỗi mảnh được kiểm tra bằng SHA-256 và mã hóa khi truyền. Một tracker nhỏ giúp các máy tìm thấy nhau, còn dữ liệu đi thẳng giữa các máy bất cứ khi nào có thể.

![Màn hình File của tôi trong P2PShare](docs/images/ung-dung.png)

## Tính năng

- **Tải từ nhiều máy cùng lúc.** Máy đang tải cũng gửi lại những mảnh đã có cho máy khác.
- **Tự chọn đường truyền.** Thử TCP trực tiếp trước. Nếu không được thì tải ngay qua relay, đồng thời đục lỗ NAT để chuyển sang UDP trực tiếp.
- **Tải tiếp sau gián đoạn.** Dữ liệu trên đĩa được kiểm tra lại bằng SHA-256 trước khi tải phần còn thiếu.
- **Mã hóa từ máy gửi đến máy nhận** bằng X25519 và AES-256-GCM, bật sẵn trên cả ba đường truyền.
- **Chia sẻ cả thư mục**, không chỉ từng file.
- **Không phụ thuộc hoàn toàn vào một tracker.** Hỗ trợ tracker dự phòng và trao đổi danh sách máy giữa các peer (PEX).
- **Ứng dụng desktop** có kéo thả, bản đồ mảnh, biểu đồ tốc độ, kiểm tra NAT và giới hạn tốc độ gửi. Người quản trị tracker có ứng dụng riêng và lệnh `tracker_ctl.py`.

## Kiến trúc

![Kiến trúc tổng thể: tracker trên VPS, máy tải và máy có file](docs/images/kien-truc.png)

Tracker giữ danh sách máy đang có từng file, chuyển tín hiệu để hai máy đục lỗ NAT, và làm relay khi hai máy không nối thẳng được. Tracker không lưu file.

Hệ thống kế thừa Rarest-First và Tit-for-Tat của BitTorrent, và thêm hai thuật toán do nhóm thiết kế:

| Câu hỏi | Cách giải quyết | Nguồn gốc |
| --- | --- | --- |
| Tải mảnh nào trước? | Rarest-First: ưu tiên mảnh ít máy có nhất | BitTorrent |
| Xin mảnh từ máy nào? | Chọn máy có thời gian hoàn thành ước tính (ETA) nhỏ nhất, dành 10% lượt để thử máy khác | Nhóm thiết kế |
| Gửi cho máy nào? | Tit-for-Tat: 2 suất cho máy đóng góp nhiều, 1 suất ngẫu nhiên | BitTorrent |
| Đi đường nào? | Tải ngay qua relay, đục lỗ NAT ngầm rồi chuyển sang UDP | Nhóm thiết kế, dựa trên UDP hole punching |
| Gửi UDP nhanh bao nhiêu? | SACK, RTO thích ứng và AIMD, cửa sổ gửi tự điều chỉnh | Theo các chuẩn của TCP |

ETA của một máy được tính bằng `(số yêu cầu đang chờ + 1) × kích thước mảnh ÷ tốc độ đo được`. Ở chế độ tự động, ETA xếp thứ tự các máy cần kết nối; ở chế độ `tcp`, ETA chọn máy cho từng mảnh.

## Bắt đầu nhanh

Cần Python 3. Nhóm đã chạy ứng dụng trên Windows 11 (Python 3.13) và Fedora (Python 3.14), còn tracker trên Ubuntu (Python 3.12).

```sh
git clone https://github.com/Tai-TN/p2p-file-sharing.git
cd p2p-file-sharing
pip install -r requirements.txt
```

### Dùng ứng dụng desktop

```sh
python run_app.py
```

1. Chạy tracker trên một máy mà mọi người đều kết nối được: `python run_tracker.py`. Trong **Cài đặt** của ứng dụng, nhập địa chỉ máy đó rồi bấm **Kiểm tra**. Địa chỉ điền sẵn `127.0.0.1` chỉ dùng được khi tracker chạy trên cùng máy.
2. Để chia sẻ, kéo file hoặc thư mục vào **Chia sẻ file**, rồi gửi file `.meta.json` cho người cần tải. Giữ ứng dụng mở trong lúc họ tải.
3. Để tải, chọn file `.meta.json` nhận được trong **Tải file**.

Trên Linux, pywebview cần thêm GTK hoặc Qt, ví dụ `pip install "pywebview[qt]"`.

### Thử trên một máy bằng dòng lệnh

Mở ba cửa sổ terminal. Dòng lệnh chỉ cần gói `cryptography`; riêng tracker không cần cài gói nào.

```sh
python run_tracker.py                    # cửa sổ 1: tracker ở cổng 8000
python run_client.py 6881 127.0.0.1      # cửa sổ 2: máy chia sẻ, chọn 1
python run_client.py 6882 127.0.0.1      # cửa sổ 3: máy tải, chọn 2
```

Máy chia sẻ tạo file `.meta.json` trong `demo_workspace/shared/`. Nhập đường dẫn đó ở máy tải, file nhận được sẽ nằm trong `demo_workspace/downloads/`.

### Đóng gói thành `.exe` trên Windows

```powershell
powershell -ExecutionPolicy Bypass -File build_exe.ps1
```

Lệnh này tạo `P2PShare.exe` và `P2PTracker.exe` trong thư mục `dist`.

### Chạy qua Internet

Đặt tracker trên một VPS Linux có IPv4 công khai và mở một cổng TCP. Các bước cài đặt, đặt bí mật chung và chạy bằng systemd nằm trong [hướng dẫn triển khai VPS](docs/TRIEN_KHAI_VPS.md).

## Kết quả đo

### P2P so với khách – chủ

Với 8 máy cùng tải một file 64 MB, P2P xong sau 34,8 giây, còn mô hình khách – chủ mất 129,6 giây, tức P2P nhanh gấp 3,7 lần. Mỗi máy bị giới hạn gửi ở 4 MB/s, tất cả chạy trên cùng một laptop, trung bình 3 lần.

![Thời gian tải theo số máy: P2P gần như đi ngang, khách – chủ tăng tuyến tính](tests/experiment_results/p2p_vs_client_server.png)

### Qua Internet

Nhóm thử giữa bốn mạng, đều của Viettel, với tracker đặt ở Sydney. SHA-256 của file nhận luôn khớp file gốc.

| Loại mạng | Đường truyền | Tốc độ |
| --- | --- | --- |
| Hai phía đều có NAT Port-Restricted | UDP trực tiếp | 1,99 – 7,64 MiB/s |
| Một phía dùng 5G có NAT đối xứng | Relay | 0,90 – 1,29 MiB/s |

### Thuật toán

- **Chọn mảnh (mô phỏng 20 máy tải):** Rarest-First xong nhanh gấp 2,2 lần so với tải tuần tự. Nếu máy có file rời mạng ở vòng 35, mọi máy dùng Rarest-First vẫn tải đủ, còn chọn ngẫu nhiên và tải tuần tự thì không máy nào xong.
- **Chọn máy gửi (chế độ `tcp`):** với 2 máy nhanh và 6 máy chậm, ETA nhanh gấp khoảng 2,3 lần so với chọn máy ít việc nhất. Khi chỉ có 4 máy gửi, ETA không có lợi hơn.

Chạy lại các thí nghiệm (cần thêm `matplotlib`):

```sh
python benchmark/piece_selection_sim.py
python tests/experiment_peer_selection.py
python tests/experiment_p2p_vs_client_server.py    # khoảng 17 phút
```

## Kiểm thử

```sh
python -m unittest discover tests
```

Bộ kiểm thử có 363 bài, đều đạt trên Fedora với Python 3.14 và chạy mất khoảng 7 phút. Trên Windows, lần chạy gần nhất ở một bản trước đó có 2 bài của chế độ tự động bị hết thời gian chờ, nhóm chưa tìm ra nguyên nhân.

## Cấu trúc thư mục

```text
app/          Giao diện desktop (pywebview) cho người dùng và người quản trị tracker
peer/         Tải và gửi mảnh, chọn mảnh, chọn máy, Tit-for-Tat, PEX, tracker dự phòng
nat/          STUN, đục lỗ NAT, truyền mảnh qua UDP, kết nối tới relay
protocol/     Định dạng thông điệp, mã hóa kết nối, xác thực với tracker
storage/      Chia mảnh, .meta.json, kiểm tra SHA-256, chặn đường dẫn nguy hiểm
tracker/      Danh sách máy, tín hiệu đục lỗ, relay, thống kê
benchmark/    Mô phỏng thuật toán chọn mảnh
tests/        Kiểm thử tự động và các thí nghiệm chạy thật
docs/         Hướng dẫn chi tiết và triển khai VPS
```

[Hướng dẫn chi tiết](docs/HUONG_DAN_CHI_TIET.md) giải thích giao thức và từng phần của mã nguồn.

## Giới hạn

- Khóa mã hóa chưa được xác thực. Mã hóa chống được nghe lén, nhưng một relay cố tình tráo khóa vẫn đọc được dữ liệu.
- Tracker biết máy nào đang chia sẻ file nào.
- Khi hai máy phải đi qua relay, tốc độ phụ thuộc vào băng thông và vị trí của VPS.
- Với thông số hiện tại, Tit-for-Tat chưa làm chậm được máy chỉ tải mà không gửi.

## Nhóm thực hiện

Đồ án PBL4 (Hệ điều hành và Mạng máy tính), Khoa Công nghệ Thông tin, Trường Đại học Bách khoa – Đại học Đà Nẵng, tháng 12/2026.

| Thành viên | Phần việc chính |
| --- | --- |
| Nguyễn Hữu Tài | Phần lõi, tracker, vượt NAT, truyền qua UDP, relay, triển khai VPS |
| Phan Nguyễn Huy Hoàng | Tit-for-Tat, chọn máy theo ETA, mã hóa, chia sẻ thư mục, PEX, thực nghiệm thuật toán |
| Ngô Khải Hoàn | Ứng dụng desktop, quản trị tracker, đóng gói `.exe`, xử lý máy lỗi |

Giảng viên hướng dẫn: TS. Phạm Minh Tuấn.
