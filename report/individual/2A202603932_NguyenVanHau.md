# Báo cáo cá nhân — Lab 18

> **Lưu ý trước khi nộp:** Kiểm tra lại toàn bộ phần trình bày bằng lời văn của bạn, điền **Lớp** và cập nhật **Commit được nộp** sau khi `git commit` bài làm.

## 1. Thông tin

- **Họ và tên:** Nguyễn Văn Hậu (`NguyenVanHau`)
- **MSSV:** `2A202603932`
- **Lớp:** `K5-L3/L4-Track2`
- **Repo bài nộp:** `https://github.com/common-maker/K5-L3L4-Track2-Day18-NguyenVanHau-2A202603932-Data-Pipelines`
- **Commit được nộp:** `<Cập nhật mã commit sau khi git commit, base hiện tại: a48b062>`
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Python `3.11.9`
  - Hệ điều hành: `Windows-10-10.0.26200-SP0` (Windows)
  - `pytest` thực tế: `9.2.0` (manifest `lab/config/requirements.txt` khai báo `pytest==8.4.2`)

## 2. Tóm tắt cách làm

Lab 18 mô phỏng luồng dữ liệu **OLTP (`SourceDatabase` / WAL) → Outbox / CDC → Kafka (`LocalKafkaBroker`) → Analytical Sink (`CodSinkTable`)** và kiểm soát vận hành (**Replication Slot Hygiene**, **Schema Evolution BACKWARD**) hoàn toàn cục bộ bằng Python stdlib (`sqlite3`, `json`, `hashlib`) và `pytest`.

Đã hoàn thành đủ 7 hàm TODO cho 5 checkpoint cốt lõi (M1–M5) trong [lab/src/template.py](../../lab/src/template.py):
1. **M1 (Delete Visibility):** Đối chiếu truy vấn batch theo trạng thái hiện tại với luồng log-based CDC từ WAL trên dữ liệu `logix_shipments_seed.json`.
2. **M2 (Transactional Outbox):** Gộp ghi bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong cùng 1 ACID transaction (`with db.transaction():`) và định tuyến sự kiện theo `aggregatetype` / key `aggregateid`.
3. **M3 (Crash-and-Replay Proof):** Cài đặt consumer at-least-once (ghi sink trước khi commit offset) và chạy 4 lượt đối chứng (`Golden Merge`, `Merge Crash & Replay`, `Append Baseline`, `Append Crash & Replay`) trên `logix_cod_events.jsonl`.
4. **M4 (Replication Slot Hygiene):** Mô phỏng connector tạm dừng khiến WAL lag tăng vượt ngưỡng 32.768 byte, sau đó phục hồi bằng heartbeat và drop slot + reclaim WAL.
5. **M5 (Schema Evolution BACKWARD):** Kiểm tra tương thích ngược giữa các phiên bản schema trong `schema_versions.json` trước khi đăng ký vào `LocalSchemaRegistry`.

**Giới hạn mô phỏng:**
- `SourceDatabase` dùng SQLite `:memory:` với bảng `wal_log` và `replication_slots` mô phỏng khái niệm WAL/LSN/publication của PostgreSQL; không phản ánh concurrency lock, MVCC, checkpointing hay I/O đĩa thực tế.
- `LocalKafkaBroker` mô phỏng partition bằng MD5 key và lưu offset trong bộ nhớ; chưa mô phỏng network retry, rebalance hay compaction log nền của Kafka thật.
- `LocalSchemaRegistry` chỉ kiểm tra tập quy tắc `BACKWARD` rút gọn (thêm field required không default và đổi type field), không bao phủ toàn bộ đặc tả Avro/Protobuf/JSON Schema trên production.

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [lab/src/template.py](../../lab/src/template.py)
- **Kiểm tra file khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log chạy thật core (`autograder`):** [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) (`10 passed in 0.04s`)
- **Log chạy thật edge & frozen (`test_edge_cases.py`, `test_frozen.py`):** [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) (`18 passed in 3.06s`)

### M1 — Delete Visibility

- **Hàm triển khai:** `run_delete_visibility_drill` trong [lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` (bao gồm trong [pytest-core.txt](../../lab/results/pytest-core.txt), 2/2 test M1 passed)
- **Kết quả chạy thực tế:**
  - `batch_shipment_ids`: 9 vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), **không còn** `LX-DEL-001`.
  - `batch_saw_delete`: `False`; `batch_saw_intermediate_failed`: `False`.
  - `cdc_delete_events`: 1 sự kiện `op == "d"` (`lsn = 14`, `before.shipment_id == "LX-DEL-001"`, `after is None`).
  - `tombstone_events`: 1 bản ghi tombstone (`{"key": "LX-DEL-001", "value": None}`).
  - `cdc_hop_statuses`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.
- **Giải thích:** Nightly batch chỉ đọc ảnh chụp hiện tại của bảng `cod_shipments`, nên bản ghi bị xóa cứng (`LX-DEL-001`) biến mất hoàn toàn và vận đơn chuyển trạng thái nhanh (`LX-HOP-001`) chỉ còn trạng thái cuối `COD_COLLECTED`. Ngược lại, log-based CDC đọc tuần tự từ `wal_log` theo slot `logix_m1_slot` (khởi tạo từ `start_lsn=0` trước khi insert) nên ghi nhận đầy đủ các trạng thái trung gian, sự kiện xóa `op="d"` và bản ghi tombstone (`value=None`).

### M2 — Transactional Outbox

- **Hàm triển khai:** `write_order_and_outbox_atomic`, `route_outbox_event` trong [lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q` (3/3 test M2 passed trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả chạy thực tế:**
  - Khi commit bình thường (`fail_after_order=False`): trả về `True`, `cod_shipments` có 1 dòng và `outbox_events` có 1 dòng (`aggregateid = "LX-OBX-01"`).
  - Khi tiêm lỗi giữa hai lần ghi (`fail_after_order=True`): ném `RuntimeError("Simulated mid-transaction failure after inserting order")`, cả `cod_shipments` và `outbox_events` đều có `0` dòng nhờ rollback nguyên tử.
  - Khi routing bằng `route_outbox_event`: topic là `logix.outbox.event.Shipment`, key là `aggregateid` (`LX-KEY-99`), các thông điệp cùng `aggregateid` rơi vào cùng 1 partition (ví dụ `partition=4`), payload được parse thành JSON dict và headers chứa `event_id`, `event_type`.
- **Giải thích:** Đặt hai thao tác ghi vào cùng `with db.transaction():` loại bỏ lỗi dual-write (tránh tình trạng bảng đơn hàng có dữ liệu nhưng outbox bị thiếu hoặc ngược lại). Dùng `aggregateid` làm Kafka key đảm bảo mọi sự kiện của cùng một vận đơn đi vào cùng một partition và giữ đúng thứ tự FIFO.

### M3 — Crash-and-Replay Proof

- **Hàm triển khai:** `consume_batch_with_sink`, `run_crash_and_replay_proof` trong [lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q` (2/2 test M3 passed trong [pytest-core.txt](../../lab/results/pytest-core.txt)) và `test_edge_cases.py` ([pytest-edge.txt](../../lab/results/pytest-edge.txt))
- **Bảng đối chứng 4 lượt chạy thực tế (`crash_after_n=4` trên `logix_cod_events.jsonl`):**

| Lượt đối chứng | Chế độ Sink | Crash & Replay | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---|---|---:|---:|---|
| 1. Golden Run | Merge (`upsert`/`delete`) | Không crash | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge Crash & Replay | Merge (`upsert`/`delete`) | Crash sau 4 msg, replay | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline | Append (`INSERT`) | Không crash | 12 | 7,850,000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append Crash & Replay | Append (`INSERT`) | Crash sau 4 msg, replay | 16 | 10,900,000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích và phân tách sai số (Append vs. Replay):**
  - Trong `logix_cod_events.jsonl` có 14 dòng gồm các sự kiện `c`, `u`, 1 sự kiện `d` + 1 tombstone (`LX-2003`, `value=None`) và 1 sự kiện trùng lặp (`LX-2002`, `lsn=109`).
  - Ở **Append Baseline (không crash)**, sink đã phình lên **12 dòng** (`7,850,000 VND`) thay vì 5 dòng như Golden Run vì chế độ append ghi thêm dòng mới cho mỗi lần `c`/`u` (kể cả sự kiện trùng `lsn=109`) và không thể xóa `LX-2003`. Đây là **sai số do bản chất append sink**.
  - Ở **Append Crash & Replay**, consumer xử lý 4 thông điệp đầu rồi ném `SimulatedCrashError` trước khi commit offset; khi replay lại từ offset cũ (`0`), 4 thông điệp đầu được `INSERT` thêm một lần nữa, nâng số dòng từ **12 lên 16** (`replay_extra_rows = 4`, tổng COD tăng từ `7,850,000` lên `10,900,000 VND`, `append_corrupted = True`).
  - Ngược lại, **Merge Sink** dùng `upsert_shipment` với `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` và `delete_shipment` lưu watermark `_delete_lsn`, nên dù replay 4 thông điệp đầu (cũng như ở các test biên `crash_after_n=2` hay `crash_after_n=8`), kết quả cuối cùng vẫn khớp tuyệt đối Golden Run (`5` dòng, `2,650,000 VND`, cùng SHA-256).

### M4 — Replication Slot Hygiene

- **Hàm triển khai:** `run_slot_hygiene_drill` trong [lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q` (1/1 test M4 passed trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả chạy thực tế (`wal_alert_threshold_bytes=32768`, `noise_writes=12`):**
  - `lag_while_paused_bytes`: `50,918` bytes (`> 32,768` bytes → `alert_triggered = True`).
  - `lag_after_heartbeat_bytes`: `0` bytes (sau khi `resume_connector` và `emit_heartbeat`).
  - `retained_wal_after_drop_bytes`: `0` bytes (sau khi `drop_replication_slot` và `reclaim_wal`).
- **Giải thích:** Khi connector tạm dừng (`active=0`) nhưng slot `logix_cod_slot` vẫn tồn tại, các ghi chú từ bảng không nằm trong publication (`audit_noise`) vẫn làm tăng WAL chưa được xác nhận flush (`confirmed_flush_lsn` bị kẹt ở `0`), khiến lag tăng lên `50,918` bytes. Khi connector chạy lại, `emit_heartbeat` tạo bản ghi `debezium_heartbeat` và đẩy `confirmed_flush_lsn` lên LSN mới nhất nên lag về `0`. Nếu ngừng connector dài hạn, cần `drop_replication_slot` rồi `reclaim_wal` để giải phóng toàn bộ WAL bị giữ (`0` bytes).

### M5 — Schema Evolution BACKWARD

- **Hàm triển khai:** `check_schema_evolution_backward` trong [lab/src/template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q` (2/2 test M5 passed trong [pytest-core.txt](../../lab/results/pytest-core.txt))
- **Kết quả chạy thực tế trên `logix.public.cod_shipments-value`:**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`, `breaking_fields = []`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd` kiểu `int`, `required: false`, `default: 0`): `compatible = True`, `registered_version = 2`, `breaking_fields = []`.
  - `v3_breaking_required_no_default` (thêm `customs_clearance_code` kiểu `string`, `required: true`, không có `default`): `compatible = False`, `registered_version = None`, `breaking_fields = ['customs_clearance_code']`, `reasons = ["New required field 'customs_clearance_code' has no default value (breaks BACKWARD compatibility)."]`.
  - `v4_breaking_type_change` (đổi `cod_amount_vnd` từ `int` sang `string`): `compatible = False`, `registered_version = None`, `breaking_fields = ['cod_amount_vnd']`, `reasons = ["Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)."]`.
- **Giải thích:** Với tương thích `BACKWARD`, consumer dùng schema mới phải đọc được dữ liệu do producer dùng schema cũ tạo ra. Nếu thêm cột bắt buộc không có `default` hoặc đổi kiểu cột cũ, consumer mới sẽ không giải mã được bản ghi cũ; do đó các schema vi phạm bị từ chối trước khi gọi `registry.register_raw`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Phần Stretch S1 không bắt buộc và không có điểm cộng riêng theo `docs/RUBRIC.md`; bài làm tập trung hoàn thành và kiểm chứng đầy đủ phần Core M1–M5.

## 4. Quyết định kỹ thuật

- **Quyết định xử lý commit offset trong `consume_batch_with_sink`:** Chỉ gọi `broker.commit_offset(topic, group_id, partition, max_offset + 1)` ở cuối vòng lặp sau khi đã xử lý toàn bộ batch mà không ném `SimulatedCrashError`, tuyệt đối không đặt lệnh commit trong khối `finally`.
  - **Đầu vào / đầu ra:** Đầu vào là danh sách thông điệp trả về từ `poll_ordered_by_lsn`; đầu ra là trạng thái bảng `cod_settlement` và offset đã commit cho từng partition.
  - **Đánh đổi:** Cách này tuân theo ngữ nghĩa **at-least-once** — nếu crash giữa chừng trước lúc commit, hệ thống chấp nhận xử lý lại các bản ghi từ offset cũ khi khởi động lại, đổi lại không bao giờ làm mất dữ liệu (khác với at-most-once commit trước khi ghi sink). Để không hỏng dữ liệu khi replay, sink bắt buộc phải idempotent (như Merge Sink có guard `last_lsn` và watermark xóa `_delete_lsn`).
- **Phân biệt production với mô phỏng:** Trong production (Kafka + Debezium + Postgres/Snowflake/BigQuery), consumer thường commit offset định kỳ hoặc dùng giao dịch exactly-once / staging merge định kỳ; còn ở đây mô phỏng dùng SQLite đơn luồng để tái hiện rõ ràng điều kiện biên crash trước commit và lỗi append trùng lặp.

## 5. Khó khăn và cách xử lý

- **Lỗi PowerShell `NativeCommandError` khi lưu log pytest bằng `2>&1 | Tee-Object`:**
  - **Hiện tượng:** `pytest` phát cảnh báo `PytestDeprecationWarning` (`pytest_asyncio` `asyncio_default_fixture_loop_scope` unset) ra `stderr`. Khi chạy trực tiếp `python ... 2>&1 | Tee-Object ...` trong Windows PowerShell, `2>&1` chuyển `stderr` thành `ErrorRecord` khiến lệnh trả về exit code `1` dù toàn bộ test đều `passed`, và chèn stacktrace `RemoteException` vào đầu file log.
  - **Cách xử lý:** Chạy `cmd /c "python lab/tools/test_lab.py ... 2>&1" | Tee-Object -FilePath ...` để gom `stdout`/`stderr` sạch trước khi đưa qua pipeline PowerShell; xác nhận exit code `0`, `10 passed` ở `pytest-core.txt` và `18 passed` ở `pytest-edge.txt`.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá đối chiếu `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Trạng thái tự kiểm | Ghi chú |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | Đạt (2/2 test M1) | Chờ vấn đáp tại lớp |
| CP2 / M2 — Transactional Outbox | 20 | Đạt (3/3 test M2) | Chờ vấn đáp tại lớp |
| CP3 / M3 — Crash-and-Replay Proof | 35 | Đạt (2/2 test M3 + edge tests) | Đủ 2 tiêu chí bắt buộc Merge & Append |
| CP4 / M4 — Replication Slot Hygiene | 15 | Đạt (1/1 test M4) | Chờ vấn đáp tại lớp |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | Đạt (2/2 test M5) | Chờ vấn đáp tại lớp |
| **Tổng tự đánh giá Core** | **100** | **10/10 autograder, 18/18 edge+frozen** | `FROZEN OK: 17/17` |

### Sử dụng AI

- **Công cụ AI:** Trợ lý AI trong IDE (Antigravity).
- **Mục đích sử dụng:** Hỗ trợ rà soát yêu cầu đề bài, gợi ý triển khai 7 hàm TODO trong `lab/src/template.py`, chạy kiểm thử và tổng hợp khung số liệu thực tế cho báo cáo.
- **Cách tự kiểm chứng:** Đã trực tiếp chạy `python lab/tools/check_frozen.py`, `python lab/src/template.py`, `python lab/tools/test_lab.py lab/tests/autograder -q`, `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`, đối chiếu các giá trị SHA-256, số dòng, tổng COD, lag WAL và đọc lại code từng milestone để đảm bảo hiểu rõ và giải thích được khi vấn đáp.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn nội bộ của Lab 18: [README.md](../../README.md), [docs/student_guide.md](../../docs/student_guide.md), [docs/exercises.md](../../docs/exercises.md), [docs/RUBRIC.md](../../docs/RUBRIC.md), [docs/RULES.md](../../docs/RULES.md), [docs/SUBMISSION.md](../../docs/SUBMISSION.md).
- Mã nguồn engine mô phỏng của bài: [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py).
