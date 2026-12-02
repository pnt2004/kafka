# Kafka Log Lab

Lab mô phỏng đường đi của một dòng log từ file `app.log` đến Kibana Discover. Kafka giữ các bản ghi trong topic `app-logs`. Vector đọc topic này và gửi log hợp lệ sang Elasticsearch. Bạn có thể theo dõi tiến độ đọc trong [Kafka UI](http://localhost:8080) và tìm log đã được lập chỉ mục trong [Kibana Discover](http://localhost:5601/app/discover).

## Sơ đồ luồng

```mermaid
flowchart LR
    G["log-generator"] -->|Ghi từng dòng JSON| F["logs/app.log"]
    F -->|Đọc dòng mới| B["Fluent Bit"]
    B -.->|Lưu vị trí đọc| DB[("flb_tail.db")]
    B -->|Gắn @timestamp| K[("Kafka · app-logs")]
    K --> V["Vector · parse_log"]
    V --> R{"Có trường parse_error?"}
    R -->|Không| E[("Elasticsearch · app-logs-YYYY-MM-DD")]
    R -->|Có| D[("Kafka · app-logs-dlq")]
    E -->|Truy vấn theo thời gian| UI["Kibana Discover"]
    K -.->|Xem bản ghi và consumer lag| KU["Kafka UI"]
```

## Vai trò từng file

| File | Vai trò trong lab |
|---|---|
| [docker-compose.yml](docker-compose.yml) | Khai báo 7 dịch vụ, kết nối mạng, cổng và thư mục dùng chung. `log-generator` và Fluent Bit cùng nhìn thấy thư mục `logs/` của máy tại `/logs` trong container. |
| [fluent-bit/fluent-bit.conf](fluent-bit/fluent-bit.conf) | Input `tail` theo dõi `/logs/app.log`. Output Kafka gửi mỗi dòng tới `app-logs`, với nội dung gốc ở trường `log` và thời điểm Fluent Bit đọc dòng đó ở `@timestamp` theo ISO 8601. |
| [vector/vector.toml](vector/vector.toml) | Khai báo consumer group `vector-es-group-v2`, cách phân tích JSON, điều kiện phân luồng và hai nơi nhận dữ liệu. Cấu hình chờ xác nhận từ Elasticsearch nằm ở `[sinks.elasticsearch_out]`. |
| `logs/app.log` | File đầu vào do `log-generator` ghi. Mỗi dòng là một sự kiện. Khi thử thủ công, có thể dừng riêng generator rồi nối thêm từng dòng có ký tự xuống dòng ở cuối. |
| `logs/flb_tail.db` | Cơ sở dữ liệu SQLite của Fluent Bit. Nó lưu thông tin nhận diện file và vị trí byte đã đọc để Fluent Bit đọc tiếp sau khi khởi động lại. |
| `logs/flb_tail.db-wal` | Nhật ký ghi trước của SQLite. Những lần cập nhật vị trí đọc gần nhất có thể nằm ở đây trước khi được chuyển vào file `.db`. |
| `logs/flb_tail.db-shm` | File bộ nhớ dùng chung của SQLite, chứa chỉ mục giúp tra cứu các thay đổi trong `-wal`. SQLite tự quản lý cả ba file khi Fluent Bit chạy. |

## Theo dấu một dòng log

Ví dụ, một dòng trong `app.log` có nội dung sau.

```json
{"message":"kiem-tra-lag-01","status":200}
```

1. **Fluent Bit → Kafka.** Trong tab **Messages** của topic `app-logs`, trường `log` chứa nguyên dòng trên dưới dạng chuỗi. Dấu ngoặc kép bên trong được escape vì chuỗi nằm trong một đối tượng JSON khác.
2. **Kafka → Vector.** Transform `parse_log` giải mã JSON bên ngoài, rồi giải mã chuỗi `log` bên trong. Với dòng hợp lệ, Vector lấy các trường `message` và `status`, giữ `@timestamp` của Fluent Bit và tạo `event_id`. Nếu một bước phân tích JSON lỗi, Vector đặt `parse_error`, giữ nội dung ở `raw_message` rồi chuyển bản ghi sang `app-logs-dlq`.
3. **Vector → Elasticsearch.** Sink gửi theo lô tối đa 500 sự kiện, với thời gian chờ gom lô 2 giây. Mẫu `app-logs-%F` tạo tên index theo ngày, ví dụ `app-logs-2026-12-02`. Vector dùng `event_id` làm ID tài liệu.
4. **Elasticsearch → Kibana.** Trong Discover, chọn data view khớp `app-logs-*`, dùng `@timestamp` làm trường thời gian rồi tìm `message : "kiem-tra-lag-01"`. Khoảng thời gian tìm kiếm cần bao gồm lúc Fluent Bit đọc dòng đó. Trường `datetime` do generator ghi trong nội dung log có thể mang thời điểm khác.

Compose tắt tính năng tự tạo topic của Kafka. Khi dựng lab với broker trống, cần tạo cả `app-logs` và `app-logs-dlq` trước khi thử hai nhánh.

## Offset, consumer lag và việc tạo lại Vector

**Fluent Bit nhớ vị trí theo byte trong file. Kafka nhớ vị trí theo offset của từng partition cho từng consumer group.** Khi Vector commit offset `102`, lần khởi động tiếp theo của cùng group sẽ đọc từ bản ghi có offset `102`.

Kafka UI tính lag của group bằng tổng `LOG-END-OFFSET − CURRENT-OFFSET` trên các partition. Ví dụ dưới đây xét một partition, ban đầu cả hai offset đều bằng `100`, chỉ có hai dòng JSON hợp lệ mới và Vector đã nạp cấu hình `acknowledgements.enabled = true`.

| Thời điểm | Offset cuối của Kafka | Offset group đã commit | Lag |
|---|---:|---:|---:|
| Vector đã xử lý hết dữ liệu cũ | 100 | 100 | 0 |
| ES đang tắt. Kafka nhận hai bản ghi có offset 100 và 101. Vector đang chờ gửi sang ES | 102 | 100 | 2 |
| ES hoạt động lại, xác nhận ghi thành công và Vector hoàn tất kỳ commit tiếp theo | 102 | 102 | 0 |

Để xem số liệu của từng partition trong lab đang chạy, dùng lệnh sau.

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group vector-es-group-v2
```

`docker compose up -d --force-recreate vector` thay container Vector. Sau đó, `docker logs vector` hiển thị lịch sử của container mới. Kafka vẫn giữ offset đã commit của group. Nếu cấu hình cũ đã cho phép commit trước khi ES ghi thành công, việc bật xác nhận sau này không tự phát lại các bản ghi đó. Có thể đọc lại các offset còn được Kafka lưu, nhưng cần chọn đúng phạm vi vì mỗi lần Vector phân tích lại bản ghi, nó tạo một `event_id` mới và có thể ghi trùng vào ES.
