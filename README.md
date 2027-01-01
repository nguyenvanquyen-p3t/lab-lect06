# Lab 06 — Nhất quán và sao chép

## 1. Thông tin chung

- **Thông tin trường**: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh.
- **Thông tin môn học phần**: INT1405 Hệ thống Phân tán

## 2. Thông tin sinh viên

| Họ và tên | Mã sinh viên | Lớp | Email trường |
|---|---|---|---|
| Nguyễn Văn Quyến | N23DCCN049 | D23CQCNPM01 | n23dccn049@student.ptithcm.edu.vn |

## 3. Đề bài và mục tiêu

**Bài thực hành thuộc Chương 6 — Tính nhất quán và sao chép dữ liệu**  
*Consistency and Replication*

Kiểm tra hai bất đẳng thức quorum của Gifford với năm bản sao. So sánh các cấu hình ưu tiên đọc, nhiều lần ghi và cân bằng. Xác định khi nào hệ thống thiếu phiếu để tiếp tục.

**Vị trí đề bài** — Bảng bài tập chuyên cần (Group 1 – Attendance Labs), dòng Lecture 06. Slide 37–38 của bài giảng trình bày lý thuyết quorum.

### Các nội dung được minh họa

Số slide dưới đây là **số trong tiêu đề slide**, khác số trang PDF do có trang mục lục xen kẽ.

| Nội dung slide | Phần demo |
| --- | --- |
| Slide 17: Eventual consistency | Các replica có thể lệch nhau sau ghi; tiếp tục các vòng gossip sẽ đồng bộ write set |
| Slide 18–26: Client session/write-set tracking | C1/C2 giữ tập đã đọc và đã ghi; kiểm tra lịch sử trước khi trả kết quả hoặc thực hiện ghi |
| Slide 19–20: Monotonic Reads | Replica mới phải có đủ lịch sử mà client đã đọc |
| Slide 21–22: Monotonic Writes | Ghi sau mang phụ thuộc các ghi trước của cùng client |
| Slide 23: Read-Your-Writes | Replica trả lời phải có các ghi của chính client |
| Slide 24: Writes-Follow-Reads | Ghi mới phụ thuộc các cập nhật client đã đọc, kể cả của client khác |
| Slide 30: Push/Pull | Đồng bộ A→B, A lấy từ B hoặc trao đổi hai chiều |
| Slide 31–32: Gossip anti-entropy | Mỗi replica online chọn một peer ngẫu nhiên trong một vòng push-pull |
| Slide 33: Tombstone | Xóa bằng một bản ghi mới có dấu deleted; bản cũ không làm dữ liệu hồi sinh |
| Slide 37–38: Gifford quorum, N=5 | Tùy chọn R/W, kiểm tra R+W>5 và W>2,5; ví dụ đúng 3/3 và không giao nhau 2/2 |

## 4. Kiến trúc và nguyên lý hoạt động

### Mô hình và dữ liệu

- **S1–S5:** năm đối tượng replica độc lập trong RAM, cùng lưu một khóa `x`.
- **C1, C2:** hai phiên client được chọn trên giao diện; mỗi phiên có tập phiên bản đã đọc và tập phiên bản đã ghi.
- **v0:** trạng thái chưa có dữ liệu; v1, v2… là các ghi thành công được bộ điều khiển cấp số tăng dần.
- **R:** số replica phải trả phiếu cho một lần đọc.
- **W:** số replica phải nhận bản ghi cho một lần ghi.
- **Replica bắt đầu:** địa chỉ ưu tiên; bộ mô phỏng xét lần lượt từ replica đó, vòng lại S1 và bỏ qua replica tắt để lấy đủ R/W phiếu.

Ví dụ bắt đầu S4 với R=3 và cả năm node đang bật thì nhóm đọc là **S4, S5, S1**. Ghi bắt đầu S1 với W=3 dùng **S1, S2, S3**; hai nhóm giao nhau tại S1.

```text
Trình duyệt HTML/CSS/JavaScript
             |
             | HTTP: thao tác từng bước
             v
         server.py
             |
             v
       replication.Lab
       /  /  |  \  \
     S1  S2  S3  S4  S5     kho write set riêng

     C1: read set / write set
     C2: read set / write set
```

Đây là **mô phỏng theo bước**, không khởi động 5 server socket hoặc thread nền. Các thao tác đọc/ghi/sao chép diễn ra trong backend Python và phản ánh lên giao diện. “Tắt” đánh dấu một replica không được tham gia; bật lại giữ dữ liệu cũ để quan sát việc bắt kịp.

## 5. Cấu trúc mã nguồn

<details>
<summary>Xem cây thư mục của repository</summary>

```text
.
├── screenshots/
│   ├── 01-read_heavy.png
│   ├── 02-quorum.png
│   ├── 03-write_heavy.png
│   ├── 04-unsafe.png
│   ├── 05-crash.png
│   ├── 06-quorum-validator.png
│   ├── terminal-1.png
│   └── terminal-2.png
├── static/
│   ├── app.js
│   └── style.css
├── .gitignore
├── index.html
├── quorum_trace.log
├── quorum_validator.py
├── README.md
├── replication.py
├── server.py
└── test_replication.py
```

</details>

[quorum_validator.py](quorum_validator.py) kiểm định riêng từng cặp R/W hoặc chạy các kịch bản theo đề.

### Cách đọc code

| File | Vai trò |
| --- | --- |
| `server.py` | Phục vụ giao diện ở cổng 8006 và chuyển lệnh HTTP vào mô hình |
| `replication.py` | Replica, write set, phụ thuộc phiên, quorum, gossip và tombstone |
| `test_replication.py` | Kiểm thử quy tắc và API |
| `index.html` | Thẻ replica, form đọc/ghi và ba tab |
| `static/style.css` | Bố cục hai cột, màn hình nhỏ chuyển một cột |
| `static/app.js` | Gọi API và hiển thị trạng thái; không tự quyết định kết quả đọc/ghi |

Đọc theo thứ tự:

1. **Write:** bản ghi bất biến gồm version, value, client, dependencies, deleted.
2. **Replica.merge():** khử trùng lặp, đệm bản ghi thiếu phụ thuộc và áp dụng khi đủ điều kiện.
3. **Lab.participants():** chọn đủ R/W replica online trước khi bắt đầu.
4. **Lab.ensure():** lấy write set thực từ nguồn online để đáp ứng lịch sử phiên.
5. **Lab.read()/write():** chọn phiên bản mới nhất trong nhóm trả lời hoặc tạo ghi mới trên W replica.
6. **Lab.sync()/gossip():** truyền write set và hợp nhất.

Các phụ thuộc được chọn theo chính sách:

| Chính sách | Trước đọc | Trước ghi |
| --- | --- | --- |
| Không bật | Không bắt buộc đồng bộ phiên | Không gắn thêm phụ thuộc |
| Read-Your-Writes | Có đủ tập client đã ghi | Không thêm |
| Monotonic Reads | Có đủ tập client đã đọc | Không thêm |
| Monotonic Writes | Không thêm | Có đủ tập client đã ghi |
| Writes-Follow-Reads | Không thêm | Có đủ tập client đã đọc |
| Cả bốn | Có đủ cả hai tập | Phụ thuộc cả hai tập |

Khi gửi bản ghi có dependencies, replica khác cũng phải chờ các phụ thuộc trước khi áp dụng nó. `applied` lưu thứ tự áp dụng thực, không chỉ danh sách version đã sắp xếp. Giá trị hiện tại của x được chọn theo version lớn nhất trong các ghi đã áp dụng.

## 6. Cài đặt và chạy chương trình

Dùng Python 3.10 trở lên và trình duyệt hiện đại. Sau khi clone hoặc giải nén repository, mở terminal tại thư mục gốc chứa `README.md` và `server.py`. Chương trình chỉ dùng thư viện chuẩn của Python.

```powershell
python server.py
```

Mở **http://127.0.0.1:8006**. Dừng bằng `Ctrl+C`. Đổi cổng nếu cần:

```powershell
python server.py --port 8016
```

Chọn **Đọc dữ liệu cũ → Chạy ví dụ**, sau đó chọn **Sửa bằng Read-Your-Writes → Chạy ví dụ** để thấy ngay vấn đề và cách khắc phục.

Terminal chạy `python server.py` in từng sự kiện ngay khi xảy ra, cùng định dạng với **Tải log**. Khi đặt lại hoặc chạy ví dụ mới, nhật ký bắt đầu lại từ `#1 [RESET]`. Các dòng cũ vẫn còn trên terminal.

### Bài chuyên cần chương 6 · Quorum-Based Key-Value Store

Với N = 5 bản sao của khóa x, kiểm tra đồng thời hai điều kiện Gifford. R + W > N bảo đảm mỗi nhóm đọc giao với mọi nhóm ghi. W > N/2 bảo đảm hai nhóm ghi luôn giao nhau. Hai dấu so sánh đều nghiêm ngặt. Bài đánh giá điều kiện giao (45%), các cấu hình đọc, ghi và chịu lỗi (35%), tài liệu và log (20%).

Chạy [trình kiểm định](quorum_validator.py) trong thư mục gốc của repo với Python 3.10 trở lên. Không cần khởi động server.

```powershell
python -X utf8 quorum_validator.py
python quorum_validator.py --check 3 3
python quorum_validator.py --check 2 3
python quorum_validator.py --check 4 2
```

Lệnh đầu chạy bốn kịch bản và ba phản ví dụ. Xem [log thực tế](quorum_trace.log). Với `--check R W`, mã thoát 0 là chấp nhận, 1 là từ chối, 2 là đầu vào không hợp lệ. R2/W3 bị từ chối do tổng chỉ bằng 5. R4/W2 có tổng 6 nhưng hai nhóm ghi có thể rời nhau. Chế độ kiểm định từ chối cấu hình sai trước khi áp dụng. Giao diện thủ công vẫn cho phép thử phản ví dụ và hiển thị từng điều kiện trong tab **Quorum & phiên**.

R1/W5 giảm số phiếu đọc xuống một, nhưng chỉ một replica dừng cũng khiến ghi bị chặn. W3 là số phiếu ghi nhỏ nhất thỏa đa số. R4/W3 minh họa năm lần ghi liên tiếp với một lần đọc cần bốn phiếu. R3/W3 cũng chỉ cần ba phiếu ghi và chịu được hai lỗi cho cả đọc lẫn ghi. Các ví dụ về bảo đảm phiên, gossip và tombstone mở rộng phần mô phỏng.

## 7. Kịch bản kiểm thử và kết quả

### 11 ví dụ dựng sẵn

Mỗi lần bấm **Chạy ví dụ** sẽ đặt lại mô hình, chạy một chuỗi thao tác và để lại log đầy đủ. Các ô Client/Replica tự chuyển tới thao tác cuối của ví dụ.

| Ví dụ | Kết quả mong đợi |
| --- | --- |
| Đọc dữ liệu cũ | C1 ghi v1 trên S1 rồi đọc S2 với R1/W1; S2 trả v0, hiện cảnh báo chưa thấy ghi của chính client |
| Sửa bằng Read-Your-Writes | S2 fetch write set từ S1 trước khi đọc; trả v1, không còn cảnh báo phiên |
| Monotonic Reads | C2 đã đọc v1 ở S1; khi sang S2, S2 lấy đủ lịch sử rồi trả v1 |
| Monotonic Writes | C1 ghi v1 ở S1 rồi v2 ở S2; S2 áp dụng v1 trước v2; v2 mang phụ thuộc v1 |
| Writes-Follow-Reads | C2 đọc cập nhật v1 của C1 rồi ghi v2 ở S2; S2 phải áp dụng v1 trước |
| Quorum đúng R3/W3 | Ghi tại S1/S2/S3; đọc S4/S5/S1 vẫn lấy được v1 nhờ giao tại S1 |
| Nhiều lần đọc R1/W5 | Ghi Alice lên cả năm bản sao. Năm lượt đọc độc lập cùng trả v1 |
| Nhiều lần ghi R4/W3 | Ghi x1 đến x5 với nhóm ghi luân phiên. Đọc từ S2 lấy được x5 ở v5 |
| Tắt 2 rồi 3 replica R3/W3 | Tắt S4 và S5 vẫn đọc ghi được. Tắt thêm S3 chặn ghi Bob và giữ nguyên v1 |
| Quorum không giao R2/W2 | Ghi S1/S2, đọc S3/S4 trả v0; cả hai điều kiện quorum đều không đạt |
| Xóa bằng tombstone | Xóa tạo v2 deleted; sao chép lại v1 cũ không thay thế được tombstone; đọc trả “Đã xóa” |

#### Vì sao ví dụ quorum 2/2 vẫn được chạy?

Demo cho phép cấu hình này để quan sát phản ví dụ trong slide 38. Nó không được gắn nhãn là quorum an toàn. Tab **Quorum & phiên** hiển thị rõ:

```text
R + W = 4 <= 5       Không đạt
W = 2 <= 2,5         Không đạt
```

Với R=3, W=3, hai kiểm tra đều đạt. Với R=1, W=5, đọc chỉ cần một replica nhưng ghi cần đủ năm replica. Nếu R3/W3 có hai replica tắt thì vẫn đủ phiếu; nếu ba replica tắt thì thao tác bị từ chối, không tạo ghi mới một phần.

### Thao tác thủ công

#### Đọc/ghi và phiên client

1. Bấm **Đặt lại** để xóa dữ liệu và lịch sử hai client; cấu hình trở về R1/W1, không bảo đảm phiên.
2. Chọn C1, S1, nhập giá trị rồi bấm **Ghi**.
3. Chọn S2, bấm **Đọc**: replica có thể chưa biết bản mới.
4. Mở tab **Quorum & phiên**, chọn Read-Your-Writes rồi bấm **Áp dụng**.
5. Đọc lại S2: backend fetch phần ghi còn thiếu từ replica online rồi trả kết quả.

Các bảo đảm có phạm vi riêng: Read-Your-Writes chỉ dùng write set của chính client; nó không tự hứa Monotonic Reads đối với ghi của client khác. Chọn **Cả bốn bảo đảm** nếu muốn kết hợp cả bốn.

Nếu nguồn duy nhất giữ phiên bản phụ thuộc đang tắt, backend **từ chối** thao tác thay vì đọc dữ liệu từ replica offline hoặc giả vờ đã thỏa điều kiện phiên. Bật nguồn đó lại hoặc đồng bộ khi nguồn còn online để tiếp tục.

#### Push, pull và gossip

Trong tab **Đồng bộ**, chọn A/B:

- **Push:** A gửi write set sang B.
- **Pull:** A lấy write set từ B.
- **Push-pull:** hai bên trao đổi dữ liệu còn thiếu, dựa trên trạng thái đầu thao tác.

Nút **Một vòng gossip** cho mỗi replica online chọn một peer khác ngẫu nhiên để push-pull. Bấm tiếp các vòng khi không có ghi mới; huy hiệu sẽ báo **Replica online đã hội tụ** khi chúng có cùng giá trị, tombstone và tập ghi đã áp dụng. Replica offline không được tính trong kiểm tra này.

Không có auto gossip nền: mỗi nút bấm tương ứng một vòng để dễ quan sát. RNG có seed cố định cho các lượt reset, giúp tái hiện ví dụ.

#### Xóa dữ liệu

Nút **Xóa · tombstone** tạo một phiên bản mới, có `deleted=True`. Replica vẫn giữ marker này và truyền nó qua đồng bộ/gossip. Nếu bản ghi cũ tới sau, phiên bản xóa mới hơn vẫn được chọn.

Tombstone được giữ tới khi reset, chưa có garbage collection. Xóa marker quá sớm có thể cho phép replica chậm làm dữ liệu hồi sinh, nên demo không tự loại marker khi chưa biết mọi replica đã nhận xóa.

### API và kiểm thử

API: `GET /api/state`, `GET /api/log`, `POST /api/action`. Replica trong JSON dùng chỉ số **0–4**, tương ứng S1–S5.

```json
{"action": "write", "client": "C1", "replica": 0, "value": "Dữ liệu mới"}
```

Các action: `read`, `write`, `delete`, `configure`, `sync`, `gossip`, `toggle`, `demo`, `reset`. Thiếu quorum hoặc thiếu nguồn cho phụ thuộc trả HTTP 503; đầu vào sai trả 400. Nhật ký hiển thị tối đa 300 dòng gần nhất; nút Tải log lấy toàn bộ log của lượt đang chạy.

Chạy từ thư mục gốc của repo:

```powershell
python -m unittest -v
```

**20 test đạt**, gồm kiểm định 25 cặp R/W, đọc phiên bản mới nhất với mọi cấu hình an toàn, từ chối ghi thiếu phiếu, 11 ví dụ qua HTTP, các bảo đảm phiên, push/pull, gossip, tombstone và nhật ký terminal.

## 8. Minh chứng thực thi

[Kết quả kiểm định quorum](quorum_trace.log) · [Chương trình kiểm định](quorum_validator.py)

### Hình ảnh minh chứng

**Hình 1. Nhiều lần đọc với R1/W5**

![Nhiều lần đọc với R1/W5](screenshots/01-read_heavy.png)

Một lần ghi đưa Alice lên cả năm replica. Mỗi lần đọc sau đó chỉ cần một phiếu để lấy phiên bản 1.

**Hình 2. Quorum cân bằng R3/W3**

![Quorum cân bằng R3/W3](screenshots/02-quorum.png)

Nhóm ghi S1, S2, S3 và nhóm đọc S4, S5, S1 cùng có S1. Nhờ đó lần đọc thấy phiên bản mới nhất.

**Hình 3. Nhiều lần ghi với R4/W3**

![Nhiều lần ghi với R4/W3](screenshots/03-write_heavy.png)

Sau năm lần ghi luân phiên, client đọc từ bốn replica và chọn giá trị x5 ở phiên bản 5.

**Hình 4. Phản ví dụ R2/W2**

![Phản ví dụ R2/W2](screenshots/04-unsafe.png)

Hai nhóm đọc và ghi không giao nhau. S3 và S4 trả phiên bản 0 dù S1 và S2 đã nhận phiên bản 1.

**Hình 5. Mất quorum khi ba replica dừng**

![Mất quorum khi ba replica dừng](screenshots/05-crash.png)

R3/W3 vẫn cho phép ghi Alice khi S4 và S5 dừng. Khi S3 cũng dừng, chỉ còn hai phiếu nên lần ghi Bob bị chặn.

**Hình 6. Kết quả kiểm định Gifford**

![Kết quả kiểm định Gifford](screenshots/06-quorum-validator.png)

Đầu ra của quorum_validator.py cho thấy R2/W3 không đạt điều kiện giao đọc–ghi, còn R4/W2 không đạt điều kiện đa số ghi.

### Nhật ký trên terminal

**Hình 7. Kiểm định các cấu hình đọc và ghi**

![Kiểm định các cấu hình đọc và ghi](screenshots/terminal-1.png)

Trình kiểm định lần lượt chạy R1/W5, R3/W3 và R4/W3. Mỗi kịch bản ghi lại các replica tham gia và phiên bản trả về.

**Hình 8. Giới hạn chịu lỗi và cấu hình bị từ chối**

![Giới hạn chịu lỗi và cấu hình bị từ chối](screenshots/terminal-2.png)

Khi chỉ còn hai replica, lần ghi cần ba phiếu bị chặn. Các dòng REJECT cho thấy cặp R/W nào vi phạm từng điều kiện Gifford.

## 9. Nhận xét và kết luận

R3/W3 cho phép đọc và ghi khi hai bản sao dừng. Nếu bản sao thứ ba dừng, hệ thống chặn lần ghi tiếp theo và giữ nguyên dữ liệu đã xác nhận.

### Phạm vi đảm bảo của mô hình

- Một khóa x, năm replica RAM, hai client; mỗi replica một phiếu như ví dụ N=5 trong slide.
- Dùng **write sets** để mô tả lịch sử phiên theo slide 18–24; chưa triển khai biểu diễn nén bằng dual vector timestamps của slide 26.
- HTTP server xử lý tuần tự. Version là số thứ tự toàn cục của bộ mô phỏng, không phải timestamp vật lý hay bộ cấp ID phân tán.
- Các ghi đã được chọn đủ W phiếu hoàn thành trong một bước mô phỏng; không có crash ở giữa batch hoặc concurrent coordinator. Một fetch có thể áp dụng các ghi cũ trước khi thao tác mới bị từ chối vì còn thiếu phụ thuộc.
- R+W>N và 2W>N minh họa **giao quorum**. Chỉ riêng hai bất đẳng thức không phải một triển khai hoàn chỉnh của linearizability khi có ghi đồng thời, partition, partial write và coordinator lỗi.
- Cấu hình mới áp dụng từ thao tác kế tiếp. Chuyển từ W1 sang W3 không tự biến các ghi W1 trước đó thành ghi đủ W3 phiếu; reset trước khi so sánh các cấu hình hoặc dùng ví dụ dựng sẵn.
- Đọc có bảo đảm phiên có thể fetch thêm từ ngoài nhóm R phản hồi ban đầu. Log FETCH phân biệt việc này với giao quorum của các phiếu chính.
- Chưa triển khai toàn bộ mô hình dữ liệu-centric trong phần đầu bài giảng, primary-backup, Raft/Paxos, cache coherence hay rumor spreading. Các phần này không được trình bày thành một yêu cầu lab cụ thể trong file hiện có.
- Đọc quorum không tự read-repair các replica. Muốn cập nhật bản sao còn thiếu, dùng fetch theo phiên hoặc đồng bộ/gossip.
