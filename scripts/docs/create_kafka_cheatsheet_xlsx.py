#!/usr/bin/env python3
from __future__ import annotations

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile
import xml.sax.saxutils as sax


OUTPUT = Path("reports/kafka-command-cheatsheet.xlsx")

HEADERS = ["Nhóm", "Mục đích", "Lệnh", "Khi dùng", "Chú ý / kết quả cần xem"]

ROWS = [
    ["Biến môi trường", "Đặt bootstrap server trong Docker network", "export BOOTSTRAP=kafka-1:9092,kafka-2:9092,kafka-3:9092", "Trước khi chạy Kafka CLI trong lab-cli", "Dùng địa chỉ internal khi chạy trong container"],
    ["Biến môi trường", "Đặt bootstrap server từ host", "export BOOTSTRAP=localhost:19092,localhost:29092,localhost:39092", "Khi chạy Python client từ host", "Dùng port host đã expose"],
    ["Docker", "Vào toolbox lab-cli", "docker compose exec lab-cli bash", "Khi muốn chạy kafka-*.sh trực tiếp", "Trong container nên dùng kafka-1:9092"],
    ["Docker", "Khởi động core lab", "make up", "Bắt đầu lab", "Build container, đợi Kafka sẵn sàng, tạo topics"],
    ["Docker", "Smoke test", "make smoke", "Kiểm tra nhanh cluster", "Cần thấy đủ 3 broker, produce/consume thành công, Kafka UI phản hồi"],
    ["Docker", "Verify core", "make verify-core", "Sau thay đổi lớn hoặc sau sự cố", "Kiểm tra broker, topic, RF, ISR và producer/consumer flow"],
    ["Docker", "Xem container", "docker compose ps", "Khi service không chạy hoặc UI không mở", "Xem state/health/port"],
    ["Docker", "Xem logs Kafka", "docker compose logs -f --tail=200 kafka-1 kafka-2 kafka-3", "Khi broker lỗi hoặc producer timeout", "Tìm ERROR/WARN, controller election, listener, disk"],
    ["Docker", "Dừng lab", "make down", "Dừng container nhưng giữ volume", "Dữ liệu Kafka local vẫn còn trong volume"],
    ["Docker", "Reset sạch lab", "make reset", "Khi muốn làm lại từ đầu", "Xóa container và volume local"],
    ["Broker", "List broker/API versions", "kafka-broker-api-versions.sh --bootstrap-server $BOOTSTRAP", "Xác nhận broker phản hồi metadata", "Xem broker id, host, version"],
    ["Broker", "KRaft quorum status", "kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP describe --status", "Kiểm tra controller quorum", "Xem leader, voters, high watermark"],
    ["Topic", "Tạo topic", "kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic orders.v1 --partitions 6 --replication-factor 3", "Khi cần topic mới", "Trong lab thường dùng ./scripts/topics/create-topics.sh"],
    ["Topic", "List topic", "kafka-topics.sh --bootstrap-server $BOOTSTRAP --list", "Kiểm tra topic đã tồn tại", "Không cần topic internal trừ khi debug sâu"],
    ["Topic", "Describe topic", "kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic orders.v1", "Kiểm tra partition/leader/replica/ISR", "Chú ý Leader, Replicas, Isr"],
    ["Topic", "Delete topic", "kafka-topics.sh --bootstrap-server $BOOTSTRAP --delete --topic test-topic", "Xóa topic demo", "Không xóa topic chính nếu còn cần offset/message"],
    ["Topic config", "Alter retention", "kafka-configs.sh --bootstrap-server $BOOTSTRAP --entity-type topics --entity-name retention-demo.v1 --alter --add-config retention.ms=60000", "Đổi thời gian giữ dữ liệu", "Cleanup không xảy ra ngay lập tức"],
    ["Topic config", "Describe broker config", "kafka-configs.sh --bootstrap-server $BOOTSTRAP --entity-type brokers --entity-name 1 --describe", "Debug cấu hình broker", "Xem default và dynamic config"],
    ["Producer", "Console producer có key", "kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --property parse.key=true --property key.separator=:", "Gửi message thủ công", "Nhập dạng key:value"],
    ["Producer", "Python producer cơ bản", "python3 clients/producer/basic_producer.py --topic orders.v1 --key order-1001 --count 3", "Gửi event mẫu từ host", "Output cần có topic, partition, offset, key, latency_ms"],
    ["Producer", "Keyed producer", "python3 clients/producer/keyed_producer.py --topic orders.v1 --order-id order-42 --count 10", "Test routing theo key", "Cùng key thường vào cùng partition"],
    ["Producer", "Round-robin producer", "python3 clients/producer/round_robin_producer.py --topic orders.v1 --count 30", "Test phân bố không key", "Message trải ra nhiều partition"],
    ["Producer", "Acks producer", "python3 clients/producer/acks_producer.py --acks all --topic orders.v1 --count 20", "Test durability/ISR", "Có thể fail khi ISR thấp hơn min.insync.replicas"],
    ["Producer", "Idempotent producer", "python3 clients/producer/acks_producer.py --acks all --idempotence --count 1000", "Test retry/idempotence", "Giảm duplicate trong producer session"],
    ["Consumer", "Console consumer", "kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --from-beginning --property print.key=true --property print.offset=true --timeout-ms 10000", "Đọc message thủ công", "Xem key, offset, value"],
    ["Consumer", "Python consumer cơ bản", "python3 clients/consumer/basic_consumer.py --topic orders.v1 --group basic-consumer-demo --max-messages 5 --timeout 15", "Đọc bằng consumer group", "Group mới đọc theo auto.offset.reset"],
    ["Consumer", "Group consumer", "python3 clients/consumer/group_consumer.py --topic orders.v1 --group lab-rebalance --client-id c1", "Quan sát assignment/rebalance", "Mở nhiều terminal với client-id khác nhau"],
    ["Consumer", "Slow consumer", "python3 clients/consumer/slow_consumer.py --group slow-demo --sleep-ms 2000", "Tạo consumer lag", "Dùng kèm burst producer"],
    ["Consumer", "Manual commit consumer", "python3 clients/consumer/manual_commit_consumer.py --group manual-commit-demo --max-messages 5", "Test commit sau xử lý", "Giảm rủi ro mất message, vẫn có thể duplicate"],
    ["Consumer", "Crash trước commit", "python3 clients/consumer/crash_before_commit_consumer.py --group crash-demo", "Demo replay/duplicate", "Chạy lại sẽ thấy message bị xử lý lại"],
    ["Consumer group", "Describe lag", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group fulfillment-service", "Theo dõi consumer lag", "Xem CURRENT-OFFSET, LOG-END-OFFSET, LAG"],
    ["Consumer group", "List members", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --members --group fulfillment-service", "Xem consumer instance trong group", "Dùng khi debug rebalance"],
    ["Consumer group", "Group state", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --state --group fulfillment-service", "Kiểm tra trạng thái group", "Stable/PreparingRebalance/CompletingRebalance"],
    ["Offset", "Reset về earliest", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-earliest --execute", "Replay từ đầu dữ liệu còn retention", "Group nên dừng trước khi reset"],
    ["Offset", "Reset về latest", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-latest --execute", "Bỏ qua backlog", "Cẩn thận mất cơ hội xử lý message cũ"],
    ["Offset", "Reset theo thời điểm", "kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --reset-offsets --group fulfillment-service --topic orders.v1 --to-datetime 2026-06-22T00:00:00.000 --execute", "Replay từ mốc thời gian", "Mốc dùng UTC theo format Kafka CLI"],
    ["Replication", "Describe ISR", "kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic orders.v1", "Sau khi stop/start broker", "Isr thiếu broker là dấu hiệu replication chưa bắt kịp"],
    ["Replication", "Stop một broker", "docker compose stop kafka-3", "Demo broker failure", "Sau đó describe topic để xem leader/ISR"],
    ["Replication", "Start lại broker", "docker compose start kafka-3", "Khôi phục broker", "Đợi ISR hồi phục trước khi benchmark"],
    ["Replication", "Restart leader theo topic/partition", "./scripts/chaos/restart-leader-for-topic.sh orders.v1 0", "Demo leader election", "Có thể có lỗi/latency tạm thời"],
    ["Log dirs", "Describe log directories", "kafka-log-dirs.sh --bootstrap-server $BOOTSTRAP --describe", "Xem dữ liệu partition trên broker", "Hữu ích khi debug disk/reassignment"],
    ["Reassignment", "Generate reassignment", "kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --generate --topics-to-move-json-file /workspace/configs/kafka/topics-to-move.json --broker-list \"1,2,3,4\"", "Sau khi thêm broker", "Lưu proposed assignment trước khi execute"],
    ["Reassignment", "Execute reassignment", "kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --execute --reassignment-json-file /workspace/configs/kafka/reassignment.json", "Di chuyển partition", "Theo dõi network/disk/lag"],
    ["Reassignment", "Verify reassignment", "kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --verify --reassignment-json-file /workspace/configs/kafka/reassignment.json", "Kiểm tra di chuyển đã xong", "Chỉ xong khi tất cả partition completed"],
    ["Leader", "Preferred leader election", "kafka-leader-election.sh --bootstrap-server $BOOTSTRAP --election-type preferred --all-topic-partitions", "Đưa leader về replica ưu tiên", "Tùy Kafka version và cluster state"],
    ["Performance", "Producer perf test", "kafka-producer-perf-test.sh --topic orders.v1 --num-records 100000 --record-size 512 --throughput -1 --producer-props bootstrap.servers=$BOOTSTRAP acks=all compression.type=lz4", "Đo throughput producer", "Xem records/sec, MB/sec, avg/p95/p99 latency"],
    ["Performance", "Consumer perf test", "kafka-consumer-perf-test.sh --bootstrap-server $BOOTSTRAP --topic orders.v1 --messages 100000", "Đo tốc độ consume", "Cần topic có đủ message"],
    ["DLQ", "Consume dead-letter topic", "kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic dead-letter.orders.v1 --from-beginning --property print.key=true --property print.offset=true --timeout-ms 10000", "Kiểm tra poison message", "Dùng key/event_id để truy vết message gốc"],
    ["Retention", "Produce retention demo", "python3 clients/producer/basic_producer.py --topic retention-demo.v1 --count 5", "Demo retention ngắn", "Consume ngay rồi đợi cleanup"],
    ["Compaction", "Produce compacted state", "kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic order-state.v1 --property parse.key=true --property key.separator=:", "Demo latest state/tombstone", "Nhập order-1:CREATED, order-1:PAID, order-1:"],
    ["Monitoring", "Bật monitoring", "make monitoring-up", "Cần Prometheus/Grafana", "Grafana: http://localhost:3000 admin/admin"],
    ["Monitoring", "Tắt monitoring", "make monitoring-down", "Dừng monitoring profile", "Core lab có thể vẫn chạy"],
    ["Monitoring", "Kafka UI", "http://localhost:18080", "Quan sát brokers/topics/groups/messages", "Dùng UI để kiểm tra nhanh partition và lag"],
    ["Monitoring", "Prometheus", "http://localhost:9090", "Xem metric thô", "Dùng query metric exporter"],
    ["Monitoring", "Kafka exporter metrics", "curl -fsS http://localhost:9308/metrics", "Kiểm tra exporter sống", "Có metric broker/topic/group"],
    ["Security", "Bật security profile", "make security-up", "Thực hành TLS/SASL/ACL", "Script generate cert trước khi compose up"],
    ["Security", "Bootstrap users/ACL", "./scripts/security/bootstrap-users-acls.sh", "Tạo principal và quyền mẫu", "Không dùng admin cho app thường"],
    ["Security", "List ACL", "kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --list", "Audit quyền", "Xem principal, operation, resource"],
    ["Security", "Add ACL write topic", "kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --add --allow-principal User:order-producer --operation Write --topic orders.v1", "Cấp quyền producer", "Chỉ cấp đúng topic cần thiết"],
    ["Security", "Remove ACL write topic", "kafka-acls.sh --bootstrap-server localhost:19192 --command-config configs/security/generated/client-admin.properties --remove --allow-principal User:order-producer --operation Write --topic orders.v1", "Thu hồi quyền", "Kiểm tra lại bằng --list"],
    ["DR", "Bật DR profile", "make dr-up", "Thực hành MirrorMaker 2", "Cần nhiều RAM hơn core"],
    ["DR", "Verify MM2", "./scripts/dr/verify-mm2.sh", "Kiểm tra replication sang secondary", "Replication có độ trễ, có thể cần đợi"],
    ["DR", "Tắt DR profile", "make dr-down", "Dừng DR", "Core có thể cần reset nếu port/volume xung đột"],
]


def col_name(index: int) -> str:
    name = ""
    while index:
        index, remainder = divmod(index - 1, 26)
        name = chr(65 + remainder) + name
    return name


def cell_ref(row: int, col: int) -> str:
    return f"{col_name(col)}{row}"


def inline_string(value: str) -> str:
    escaped = sax.escape(value)
    return f"<is><t xml:space=\"preserve\">{escaped}</t></is>"


def worksheet_xml() -> str:
    rows = [HEADERS] + ROWS
    col_widths = [18, 28, 95, 30, 42]
    cols = "".join(
        f'<col min="{idx}" max="{idx}" width="{width}" customWidth="1"/>'
        for idx, width in enumerate(col_widths, start=1)
    )
    xml_rows = []
    for r_idx, row in enumerate(rows, start=1):
        style = " s=\"1\"" if r_idx == 1 else " s=\"2\""
        cells = []
        for c_idx, value in enumerate(row, start=1):
            cells.append(f'<c r="{cell_ref(r_idx, c_idx)}" t="inlineStr"{style}>{inline_string(value)}</c>')
        xml_rows.append(f'<row r="{r_idx}" ht="36" customHeight="1">{"".join(cells)}</row>')
    return f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
 xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheetViews>
    <sheetView workbookViewId="0">
      <pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/>
      <selection pane="bottomLeft"/>
    </sheetView>
  </sheetViews>
  <cols>{cols}</cols>
  <sheetData>{"".join(xml_rows)}</sheetData>
  <autoFilter ref="A1:E{len(rows)}"/>
  <pageMargins left="0.7" right="0.7" top="0.75" bottom="0.75" header="0.3" footer="0.3"/>
</worksheet>'''


def styles_xml() -> str:
    return '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <fonts count="3">
    <font><sz val="11"/><name val="Calibri"/></font>
    <font><b/><sz val="11"/><color rgb="FFFFFFFF"/><name val="Calibri"/></font>
    <font><sz val="10"/><name val="Calibri"/></font>
  </fonts>
  <fills count="3">
    <fill><patternFill patternType="none"/></fill>
    <fill><patternFill patternType="gray125"/></fill>
    <fill><patternFill patternType="solid"><fgColor rgb="FF1F4E78"/><bgColor indexed="64"/></patternFill></fill>
  </fills>
  <borders count="2">
    <border><left/><right/><top/><bottom/><diagonal/></border>
    <border>
      <left style="thin"><color rgb="FFD9E2F3"/></left>
      <right style="thin"><color rgb="FFD9E2F3"/></right>
      <top style="thin"><color rgb="FFD9E2F3"/></top>
      <bottom style="thin"><color rgb="FFD9E2F3"/></bottom>
      <diagonal/>
    </border>
  </borders>
  <cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
  <cellXfs count="3">
    <xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
    <xf numFmtId="0" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1">
      <alignment wrapText="1" vertical="center"/>
    </xf>
    <xf numFmtId="0" fontId="2" fillId="0" borderId="1" xfId="0" applyFont="1" applyBorder="1">
      <alignment wrapText="1" vertical="top"/>
    </xf>
  </cellXfs>
  <cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
</styleSheet>'''


FILES = {
    "[Content_Types].xml": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
  <Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
  <Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>
  <Override PartName="/docProps/app.xml" ContentType="application/vnd.openxmlformats-officedocument.extended-properties+xml"/>
</Types>''',
    "_rels/.rels": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>
  <Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/extended-properties" Target="docProps/app.xml"/>
</Relationships>''',
    "xl/workbook.xml": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
 xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Kafka Cheatsheet" sheetId="1" r:id="rId1"/>
  </sheets>
</workbook>''',
    "xl/_rels/workbook.xml.rels": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>''',
    "xl/styles.xml": styles_xml(),
    "xl/worksheets/sheet1.xml": worksheet_xml(),
    "docProps/core.xml": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties"
 xmlns:dc="http://purl.org/dc/elements/1.1/"
 xmlns:dcterms="http://purl.org/dc/terms/"
 xmlns:dcmitype="http://purl.org/dc/dcmitype/"
 xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <dc:title>Kafka Command Cheatsheet</dc:title>
  <dc:creator>Codex</dc:creator>
  <cp:lastModifiedBy>Codex</cp:lastModifiedBy>
  <dcterms:created xsi:type="dcterms:W3CDTF">2026-06-22T00:00:00Z</dcterms:created>
  <dcterms:modified xsi:type="dcterms:W3CDTF">2026-06-22T00:00:00Z</dcterms:modified>
</cp:coreProperties>''',
    "docProps/app.xml": '''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Properties xmlns="http://schemas.openxmlformats.org/officeDocument/2006/extended-properties"
 xmlns:vt="http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes">
  <Application>Codex</Application>
</Properties>''',
}


def main() -> None:
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(OUTPUT, "w", ZIP_DEFLATED) as zf:
        for name, content in FILES.items():
            zf.writestr(name, content)
    print(f"Wrote {OUTPUT} with {len(ROWS)} commands")


if __name__ == "__main__":
    main()
