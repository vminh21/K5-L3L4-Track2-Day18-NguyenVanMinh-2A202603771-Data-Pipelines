# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Văn Minh
- MSSV: 2A202603771
- Lớp: K5 · L3L4 · Track2 · Day18
- Repo bài nộp: https://github.com/vminh21/K5-L3L4-Track2-Day18-NguyenVanMinh-2A202603771-Data-Pipelines
- Commit được nộp: commit cuối trên nhánh `main` của repo trên (xem `git log -1`)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.15.2 (venv `.venv`), macOS 26.7.3, pytest 8.4.2 (`lab/config/requirements.txt`)

## 2. Tóm tắt cách làm

Toàn bộ code nằm trong `lab/src/template.py`. Engine `pipeline_engine.py`, dữ liệu và test giữ nguyên; `check_frozen.py` báo `FROZEN OK: 17/17`.

Luồng dữ liệu:

1. Bảng nguồn `cod_shipments` ghi vào WAL.
2. Replication slot đọc CDC (envelope Debezium kèm tombstone).
3. Outbox (`outbox_events`) được ghi cùng transaction với đơn hàng.
4. Outbox Event Router đẩy sự kiện vào topic Kafka, key là `aggregateid`.
5. Consumer at-least-once ghi vào sink `cod_settlement` trước, commit offset sau.

M3 chạy bốn lượt đối chứng, mỗi lượt dùng broker và sink mới:

1. merge không crash (golden)
2. merge có crash và replay
3. append không crash (baseline)
4. append có crash và replay

Trong lượt có crash, consumer crash sau `crash_after_n=4` thông điệp, trước khi commit offset. Sau đó nó replay trên cùng broker, consumer group và sink.

Giới hạn mô phỏng: WAL, slot, Kafka và registry đều là SQLite/Python cục bộ, không phải Postgres/Debezium/Kafka thật. Lag tính bằng tổng `payload_bytes` trong `wal_log`, không phải byte WAL thật. Registry chỉ kiểm hai quy tắc BACKWARD giản lược.

## 3. Kết quả và bằng chứng

Bằng chứng:

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) ghi `10 passed`, [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) ghi `18 passed`
- [`../../lab/results/check-frozen.txt`](../../lab/results/check-frozen.txt)
- Số liệu chạy thật: [`../../lab/results/smoke-run.txt`](../../lab/results/smoke-run.txt) (`python lab/src/template.py`)

Ngoài ra, chạy toàn bộ `python lab/tools/test_lab.py lab/tests -q` cho kết quả `33 passed`.

### M1 — Delete Visibility

Lệnh: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q` → `2 passed`.

Cách làm:

1. Nạp 10 vận đơn seed và tạo slot `logix_m1_slot` tại LSN 0.
2. Cập nhật `LX-HOP-001` qua các trạng thái IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED.
3. Hard-delete `LX-DEL-001`.

Kết quả quan sát:

- **Batch** (`extract_nightly_batch`) trả 9 dòng: `batch_saw_delete=False` và `batch_saw_intermediate_failed=False`. Batch chỉ thấy trạng thái cuối: dòng bị xóa đã biến mất, còn `LX-HOP-001` chỉ còn COD_COLLECTED.
- **CDC** (`read_cdc_events`) trả 15 sự kiện, gồm:
  - 1 sự kiện `op='d'` có `before.shipment_id=LX-DEL-001` và `after=None`
  - 1 tombstone `value=None`
  - chuỗi trạng thái của hop: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`

Tombstone được lọc (`value is None`) trước khi đọc `op`/`after`, nên consumer không lỗi `NoneType`.

### M2 — Transactional Outbox

Lệnh: `-k m2` → `3 passed`.

`write_order_and_outbox_atomic` mở `with db.transaction():`. Các hàm `insert_shipment` và `insert_outbox_event` của engine thấy `_in_tx=True` nên dùng lại transaction đó.

- **Ghi thành công:** `orders=1` và `outbox=1`.
- **Tiêm lỗi** (`fail_after_order=True`): RuntimeError được ném sau khi ghi đơn, trước khi ghi outbox. Transaction ROLLBACK, kết quả là `orders=0` và `outbox=0`, nên không xảy ra dual write.

`route_outbox_event` tạo các thông điệp như sau:

| Thành phần | Giá trị |
|---|---|
| Topic | `logix.outbox.event.Shipment` |
| Key | `aggregateid` |
| Value | payload JSON đã parse |
| Headers | `event_id`, `event_type` |

Smoke cho `LX-SMOKE-1` ra partition 2. Trong test, ba sự kiện của `LX-KEY-99` nằm cùng một partition và giữ đúng thứ tự CREATED → IN_TRANSIT → COD_COLLECTED.

### M3 — Crash-and-Replay Proof

Lệnh: `-k m3` → `2 passed`. Edge: `test_append_control_isolates_replayed_rows` và `test_multiple_crashes_still_match_golden_checksum` (crash sau 2 và sau 8 thông điệp) đều pass.

| Lượt | Count | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Merge, không crash (golden) | 5 | 2.650.000 | `f5f29671…610398fa56` |
| 2. Merge, crash@4 + replay | 5 | 2.650.000 | `f5f29671…610398fa56` (trùng golden) |
| 3. Append, không crash (baseline) | 12 | 7.850.000 | `36500a95…d3eb9b17a9` |
| 4. Append, crash@4 + replay | 16 | 10.900.000 | `dee53df5…4e94b65b` |

Kết quả: `merge_matches_golden=True`, `append_corrupted=True`, `replay_extra_rows=4` và `replay_extra_cod_vnd=3.050.000`.

Phân biệt hai loại sai số:

- **Sai số do kiểu sink append** (so lượt 3 với lượt 1): ngay cả khi không crash, append vẫn có 12 dòng / 7.850.000 thay vì 5 dòng / 2.650.000. Có ba nguyên nhân:
  - mỗi update thêm một dòng mới;
  - delete (`LX-2003`) bị bỏ qua;
  - dữ liệu có sẵn một bản ghi trùng `LX-2002` lsn 109.
- **Sai số tăng thêm do replay** (so lượt 4 với lượt 3): crash xảy ra sau 4 thông điệp (lsn 101–104), trước commit offset. Khi replay, 4 thông điệp này được ghi lại, nên có thêm +4 dòng, tức +3.050.000 = 500.000 + 850.000 + 1.200.000 + 500.000.
- **Merge sink** chịu được replay vì `upsert_shipment` là upsert theo `shipment_id` có chặn LSN đơn điệu. Watermark của delete cũng ngăn dòng đã xóa sống lại.

### M4 — Replication Slot Hygiene

Lệnh: `-k m4` → `1 passed`.

1. Tạo slot `logix_cod_slot` tại LSN 0, rồi `pause_connector`.
2. Ghi 12 noise event (~4 KB mỗi event, bảng `audit_noise` không thuộc publication). Lag là `lag_while_paused=50.918` byte, vượt ngưỡng 32.768, nên `alert_triggered=True`.
3. **Phục hồi A:** `resume_connector` rồi `emit_heartbeat`. Ghi vào bảng heartbeat thuộc publication giúp `confirmed_flush_lsn` tiến qua phần WAL noise, đưa `lag_after_heartbeat=0`. WAL vẫn còn giữ 51.087 byte vì chưa reclaim.
4. **Phục hồi B:** `drop_replication_slot` rồi `reclaim_wal`, sau đó `retained_wal_after_drop=0`. Cách này chỉ dùng khi không cần duy trì luồng CDC đó nữa.

### M5 — Schema Evolution BACKWARD

Lệnh: `-k m5` → `2 passed`.

| Schema | compatible | version | breaking_fields | Lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | [] | chưa có schema, đăng ký baseline |
| v2_additive_with_default | True | 2 | [] | chỉ thêm `cod_fee_vnd` có default 0 |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường bắt buộc mới không default, dữ liệu cũ không có |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type int → string |

Version chỉ tăng khi schema được chấp nhận. v3 và v4 không được `register_raw`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua, không thực hiện phần tham khảo Docker/dbt.

## 4. Quyết định kỹ thuật

Có hai quyết định chính.

**Thứ tự "ghi sink → đếm → kiểm crash → (hết batch) commit offset" trong `consume_batch_with_sink`.**

- Offset chỉ được commit một lần sau khi cả batch chạy xong. Vì vậy crash ở bất kỳ đâu cũng khiến toàn bộ batch được đọc lại. Đây chính là at-least-once: không mất dữ liệu nhưng có thể trùng.
- Tombstone vẫn được đếm và vẫn cập nhật offset của partition. Nếu bỏ qua tombstone hoàn toàn, offset của nó không bao giờ được commit và consumer sẽ đọc lại nó mãi.
- Đánh đổi: commit theo từng thông điệp sẽ giảm lượng replay nhưng tốn chi phí commit. Commit theo batch thì cần sink idempotent (merge), vì vậy kết quả đúng phụ thuộc vào kiểu sink chứ không phụ thuộc vào việc tránh crash.

**Mỗi lượt đối chứng dùng broker và sink mới.** Replay trong một lượt dùng lại cùng broker, group và sink. Nhờ vậy chênh lệch giữa lượt 4 và lượt 3 chỉ do replay gây ra.

Production và mô phỏng khác nhau ở chỗ: Kafka thật commit offset theo partition và có thể rebalance; Debezium thật dùng LSN của Postgres. Ở đây thứ tự được tái tạo bằng `poll_ordered_by_lsn`.

## 5. Khó khăn và cách xử lý

- Tombstone không có `lsn`, nên `poll_ordered_by_lsn` xếp nó cuối danh sách. Tôi kiểm tra test edge `test_tombstone_only_batch_does_not_crash_consumer` để chắc chắn tombstone vẫn được commit offset (`poll_all_uncommitted` rỗng).
- Append baseline đã lớn hơn golden ngay cả khi không crash. Nếu chỉ so append-replay với golden thì không tách được ảnh hưởng của replay. Lượt baseline giúp tách được phần +4 dòng do replay.
- Nhiều lần chạy lại `check_frozen.py` và toàn bộ suite sau khi chốt code đều cho kết quả `FROZEN OK` và `33 passed`.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Bằng chứng | Tự đánh giá |
|---|---:|---|---|
| M1 Delete Visibility | 15 | `-k m1` 2 passed, smoke M1 | Đạt |
| M2 Transactional Outbox | 20 | `-k m2` 3 passed, smoke M2 | Đạt |
| M3 Crash-and-Replay | 35 | `-k m3` 2 passed, edge M3 pass, bảng 4 lượt | Đạt cả hai tiêu chí bắt buộc |
| M4 Slot Hygiene | 15 | `-k m4` 1 passed | Đạt |
| M5 Schema BACKWARD | 15 | `-k m5` 2 passed | Đạt |

Không có mục nào chưa đạt.

AI đã dùng: Claude Code (Anthropic), để hỗ trợ đọc đề, gợi ý cài đặt các hàm TODO và soạn nháp báo cáo.

Phần tự kiểm chứng:

- tự chạy autograder, test biên và `check_frozen.py`;
- đối chiếu số liệu trong báo cáo với log thật trong `lab/results`;
- tính tay các giá trị kỳ vọng từ `logix_cod_events.jsonl` (5 dòng / 2.650.000, append 12 dòng / 7.850.000, phần replay +3.050.000).

Log không được sửa tay.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `lab/src/pipeline_engine.py`.
- Khái niệm Debezium Outbox Event Router, replication slot và Schema Registry BACKWARD theo phần tham khảo trong `docs/references/README.md`.
