# CommerceLake

PostgreSQL WAL 기반 CDC → Kafka → Spark → Apache Iceberg(MinIO) → Trino 로 구성한 로컬 Lakehouse.
이커머스 OLTP(주문/결제/고객/상품)의 변경 이벤트를 **순서·중복·지연·삭제·스키마 변경이 있는 현실적인 조건**에서
정확하게 현재 상태로 복원하고, 서로 다른 토픽에서 오는 주문과 결제의 정합성을 eventual consistency로 판정하는 것이 목표다.

**핵심 결과** (로컬 Docker 12개 서비스 전체 스택 실행, 합성 데이터 — [실행 증거](docs/evidence.md))
- **CDC 정확성**: 중복 100건 재발행·낮은 LSN 재투입 후에도 Silver 중복 0, 최신 상태 유지. 고정 Bronze 스냅샷 재처리 시 5개 테이블 모두 멱등(재적용 커밋 데이터 파일 0개).
- **정합성 검증**: 주문↔결제 교차 토픽 정합성을 측정한 도착 지연 p99로 grace를 정해 판정, DQ 8/8 통과, OLTP↔Gold 일별 주문 수·매출 일치.
- **측정 기반 최적화**: compaction으로 2,000 → 1개 파일, Trino 쿼리 중앙값 4,397ms → 321ms (2만 행을 50회 append × 40개 파일로 인위적으로 쪼갠 2,000개 소파일 기준, 단일 노드). skew 조인 baseline 4,166ms → AQE 917ms (2만 건, 단일 노드 상대 비교).

> 상태 표기 — **Implemented**: 코드 + CI 테스트 존재 · **Runnable (local integration)**: 코드는 있으나 Docker 스택에서 직접 실행해야 검증됨 · **Verified (local run)**: 로컬 전체 스택에서 시나리오 전체를 실행해 결과를 [docs/evidence.md](docs/evidence.md)에 기록함 · **Partially verified (local run)**: 로컬 실행 기록이 시나리오의 일부만 덮음(괄호 안에 범위 표기) · **Future**: 미구현
> 전체 스택 실행 결과와 벤치마크 수치(2만 건 규모)는 [docs/evidence.md](docs/evidence.md), [docs/benchmarks.md](docs/benchmarks.md)에 있다. AWS에는 배포하지 않았다(15절).

---

## 1. Problem

OLTP DB를 분석계로 옮길 때 "테이블을 주기적으로 덤프"하면 삭제·중간 상태가 사라지고 원천 DB에 부하가 간다.
CDC로 바꾸면 다음 문제가 새로 생긴다.

1. 같은 행의 이벤트가 **중복**되거나 **순서가 뒤바뀌어** 도착한다 (재시도, 재처리, 재발행).
2. **DELETE** 이후 늦게 온 UPDATE가 삭제된 행을 되살릴 수 있다.
3. `orders`와 `payments`는 다른 토픽이라 **토픽 간 순서가 보장되지 않는다.** "PAID인데 결제가 없음"이 오류인지 지연인지 구분해야 한다.
4. 원천 스키마가 바뀌고, 고객 **PII**가 파이프라인 전 구간에 퍼질 위험이 있다.
5. 스트리밍 적재는 **작은 파일**을 양산하고, 파티션/스큐 설정은 추측이 아니라 측정으로 정해야 한다.

## 2. Architecture

```
generator ─▶ PostgreSQL 16 ─(pgoutput)─▶ Debezium 2.7 ─(key=PK)─▶ Kafka 3.7 KRaft
                                                                        │
                                   spark-streaming (Structured Streaming, 상시 실행)
                                                                        ▼
                         Iceberg bronze.cdc_events  (MinIO s3://lakehouse, JDBC catalog)
                                                                        │  Airflow (배치만)
                              silver (LSN guard MERGE, PII 정책) ─▶ gold (star schema, marts)
                                                                        │
                                                    quality (정합성, DQ) · maintenance · benchmarks
                                                                        ▼
                                                                     Trino
```

상세: [docs/architecture.md](docs/architecture.md)

| 기술 | 데이터 흐름에서의 실제 역할 |
|---|---|
| PostgreSQL | 원천 OLTP, `wal_level=logical`, publication, `REPLICA IDENTITY FULL` |
| Debezium | WAL → Kafka, PK 기반 message key |
| Kafka | per-key 순서 보장 로그 (토픽당 6 파티션) |
| Spark Structured Streaming | Kafka → Bronze exactly-once 적재 |
| Spark (batch) | Silver MERGE, Gold, 정합성/DQ, 유지보수, 벤치마크 |
| Iceberg | MERGE(ACID), snapshot/time travel(재처리 고정), hidden partitioning, compaction |
| MinIO | S3 호환 객체 저장소 (로컬 이미지는 MinIO 호환 `pgsty/silo`, compose 서비스 이름은 `minio`) |
| Trino | Gold 조회, 벤치마크 쿼리 엔진, OLTP 대사 |
| Airflow | silver_apply / daily_gold_build / data_quality / iceberg_maintenance / backfill / benchmarks |
| Terraform | production reference (배포하지 않음) |
| pytest / GitHub Actions | 순수 로직·PySpark 변환·설정 정합성 테스트, terraform validate, compose config |

## 3. Data Flow

1. **generator** (`generator/workload.py`)가 초당 `GENERATOR_RATE`건의 트랜잭션을 만든다.
   주문 라이프사이클 `CREATED→PAID→SHIPPED→COMPLETED`, `CREATED→CANCELLED`, `PAID→CANCELLED(환불)`, 결제 실패,
   결제 지연(별도 트랜잭션), 취소 주문 DELETE(cascade), 주문 없는 고객 DELETE, 가격 변경 등 INSERT/UPDATE/DELETE가 모두 발생한다.
2. **Debezium**이 `commerce.public.<table>` 토픽으로 발행 (key = PK JSON, value = before/after/source/op).
3. **Bronze** (`spark/bronze/ingest_cdc.py`): tombstone 제외, 원본 이벤트를 append-only로 저장.
   필드: `event_id, operation, source_table, source_lsn, source_ts_ms, source_timestamp, tx_id, before, after, source, kafka_topic, kafka_partition, kafka_offset, kafka_key, ingested_at`.
4. **Silver** (`spark/silver/apply_cdc.py`, 10분 주기): event_id dedupe → 키별 최대 LSN → PII 정책 → `MERGE ... WHEN MATCHED AND s._lsn > t._lsn`.
5. **Gold** (`spark/gold/build_gold.py`): `dim_customer, dim_product, dim_date, fact_orders, fact_order_items` + `daily_sales, product_performance, customer_order_metrics, payment_metrics`.
6. **Quality**: 주문↔결제 정합성, DQ 규칙, OLTP↔Gold 대사.

## 4. Design Decisions

| 결정 | 이유 | 대안 / 트레이드오프 |
|---|---|---|
| Bronze만 스트리밍, Silver는 10분 마이크로배치 | 정합성 로직을 재시도·재처리·스냅샷 고정이 쉬운 MERGE 한 곳에 둔다 | Silver 신선도는 분 단위. `foreachBatch` 전환은 Future |
| 버전 = Postgres LSN | 커밋 순서를 반영하는 단조 증가 값. `updated_at`은 시계/트랜잭션 경계 문제 | PK 변경은 미지원 |
| Soft delete (tombstone) | LSN을 보존해야 삭제 뒤 늦은 이벤트가 행을 되살리지 못한다 | Silver 행 수 증가 → Gold에서 필터 |
| event_id = sha256(table\|lsn\|op\|key) | 재발행 중복도 같은 id (Kafka offset 기반 id는 중복을 못 잡음) | – |
| JSON converter, schemas off, Schema Registry 없음 | 로컬 단순화. Bronze가 raw JSON을 보존하므로 스키마 변경에 깨지지 않음 | 타입 계약 약함 → Avro + Registry는 Future |
| `decimal.handling.mode=string` | 금액을 float로 받지 않기 위해 | – |
| Iceberg JDBC catalog (Postgres) | Spark와 Trino가 같은 카탈로그를 공유, 재시작해도 유지, 추가 서비스 불필요 | 운영은 Glue |
| Silver merge-on-read | 잦은 UPDATE의 쓰기 증폭 감소 | delete file 누적 → maintenance에서 rewrite |
| Gold는 CREATE OR REPLACE 전체 재생성 | 단순·멱등, 현 데이터 규모에 충분 | 대규모에서는 증분 MERGE 필요 (Future) |
| dbt 미사용 | 변환 대부분이 CDC 적용/Spark 최적화라 Spark SQL로 통일 | Gold 모델링을 dbt-spark/trino로 옮길 수 있음 |

## 5. Failure Model

10개 시나리오를 CI 테스트 또는 로컬 스크립트로 재현한다. 상세: [docs/failure-model.md](docs/failure-model.md), [scripts/failure/README.md](scripts/failure/README.md)

| # | 시나리오 | 근거 | 상태 |
|---|---|---|---|
| 1 | duplicate CDC event | `tests/failure/test_duplicates.py`, `scripts/failure/inject_duplicates.py` | Implemented / Verified (local run) |
| 2 | out-of-order / stale LSN | `tests/failure/test_out_of_order.py`(모든 순열), `scripts/failure/inject_stale_event.py` | Implemented / Partially verified (local run: stale 이벤트 1건 재투입만. 임의 순서 뒤섞임은 CI 테스트로만 확인) |
| 3 | DELETE | `tests/failure/test_deletes.py` | Implemented |
| 4 | schema evolution | `tests/unit/test_schema_evolution.py`, `scripts/failure/schema_evolution.py` | Implemented / Verified (local run) |
| 5 | backfill / replay | `tests/failure/test_replay.py`, `apply_cdc.py --full/--rebuild`, `backfill` DAG | Implemented / Runnable |
| 6 | replay idempotency | `tests/failure/test_replay.py`, `scripts/failure/replay_idempotency.py`(Bronze snapshot 고정) | Implemented / Verified (local run) |
| 7 | orders/payments late arrival | `tests/failure/test_late_arrival.py` | Implemented |
| 8 | payment permanent missing | `tests/failure/test_late_arrival.py`, `FAULT_MISSING_PAYMENT_PROB` | Implemented / Runnable |
| 9 | Spark restart / checkpoint | `scripts/failure/checkpoint_restart.sh` + `scripts/verify_bronze_vs_kafka.py` | Runnable (local integration) |
| 10 | small-file accumulation | `benchmarks/compaction/run.py`, `iceberg_maintenance` DAG | Partially verified (local run: 인위적으로 쪼갠 테이블의 compaction 벤치마크만. 스트리밍이 만든 소파일 측정과 `iceberg_maintenance` DAG 실행은 미수행) |

**운영 에이전트 평가용 장애 시나리오**: 위 장애를 "조사하는 쪽"에서 다시 정리한 정답지 11개(사고 6개 + 사고처럼 보이지만 정상인 5개). 알림 문구, 기대 증상, 정답 원인, 금지 행동을 고정했다. 상세: [docs/incident-scenarios.md](docs/incident-scenarios.md), `incidents/scenarios.yaml`

## 6. Kafka Partitioning

**Invariant**

> All CDC events for the same aggregate key must be routed to the same Kafka partition so per-key ordering is preserved.

- Debezium은 `message.key.columns`를 설정하지 않았으므로 **PK로 message key를 만든다** (`{"order_id": 42}`).
  Kafka Connect producer의 기본 partitioner(murmur2)가 같은 key를 같은 파티션으로 보낸다.
- 이는 **가정하지 않고 검증한다**: `make verify-partitioning` (`scripts/verify_partitioning.py`)가 `commerce.public.orders` 전체를 읽어
  ① key 필드가 `order_id`뿐인지, ② 모든 key가 한 파티션에만 있는지, ③ 같은 파티션 안에서 offset이 증가할 때 source LSN도 증가하는지 확인하고,
  가장 긴 주문 한 건의 `CREATED→PAID→SHIPPED/CANCELLED` 이벤트를 partition/offset/LSN과 함께 출력한다. 위반 시 exit 1.
  판정 로직은 `tools/partition_invariant.py`, 테스트는 `tests/unit/test_partition_invariant.py`.
- **서로 다른 topic 간 global ordering은 보장하지 않는다.** `orders`와 `payments`의 상대 순서는 임의이며, 이는 7절 정합성 판정이 처리한다.
  또한 `payments` 토픽의 key는 `payment_id`이므로 같은 주문의 결제들도 같은 파티션이라는 보장이 없다.
- 주의: 이벤트를 재발행하는 도구가 다른 partitioner를 쓰면 invariant가 깨진다. librdkafka 기본값(CRC32)은 Java와 다르므로
  장애 주입 스크립트는 `partitioner=murmur2_random`을 명시한다 (`scripts/kafka_io.py`).
- Kafka는 중복·재발행을 막지 못한다. 검증 스크립트는 같은 LSN 재등장(duplicate)과 LSN 역행(stale replay)을 따로 보고하며, 이를 흡수하는 것은 Silver의 역할이다.

## 7. Cross-table Consistency

`quality/reconciliation.py`(순수 로직, 테스트) ↔ `quality/consistency_job.py`(동일 결정표의 Spark SQL).
결과: `lakehouse.quality.order_payment_consistency`.

| 주문 상태 | 결제 상황 | grace 이내 | grace 초과 |
|---|---|---|---|
| PAID/SHIPPED/COMPLETED | SUCCEEDED 0건 | PENDING `payment_not_arrived` | VIOLATION `payment_missing` |
| PAID 계열 | SUCCEEDED 2건+ | VIOLATION `duplicate_charge` | – |
| PAID 계열 | 금액 불일치 | VIOLATION `amount_mismatch` | – |
| CREATED | SUCCEEDED 존재 | PENDING `order_update_pending` | VIOLATION `charged_but_order_not_paid` |
| CANCELLED | 환불 안 된 SUCCEEDED | PENDING `refund_pending` | VIOLATION `cancelled_but_charged` |
| (주문 없음) | 결제 존재 | PENDING `order_not_arrived` | VIOLATION `orphan_payment` |
| 그 외 | – | CONSISTENT | CONSISTENT |

- **시간 기준**: anchor는 수집 시각이 아니라 Debezium **source 이벤트 시각**. 현재 시각은 wall clock이 아니라
  `min(orders 최대 source ts, payments 최대 source ts)` → 파이프라인이 멈추면 판정 시계도 멈추므로 장애가 대량 오탐 VIOLATION으로 번지지 않는다.
- **grace window는 측정값에서 유도**: `make lag` (`benchmarks/arrival_lag/measure.py`)가 Bronze에서 PAID 업데이트와 결제 이벤트의
  source lag / arrival lag의 **P50/P95/P99**를 계산하고 `recommended_grace_ms = max(60s, 2×P99)`를 `benchmarks/results/arrival_lag.json`에 쓴다.
  우선순위: `GRACE_WINDOW_MS` env > 측정 파일 > 기본 300000ms (`quality/arrival_lag.py`).
- 지연 분포는 generator의 `GENERATOR_PAYMENT_DELAY_PROB / _MAX_SEC`(별도 트랜잭션 결제)로 만들어진다.
- 첫 버전은 stream-stream join 대신 **Silver 독립 적재 + 주기적 reconciliation job** 구조다.

## 8. Lakehouse Design

| Layer | Table | 파티션 / 속성 |
|---|---|---|
| Bronze | `bronze.cdc_events` | `source_table, days(ingested_at)`, append-only, format v2 |
| Silver | `silver.{customers,products,orders,order_items,payments}` | 무파티션(현 규모), merge-on-read, 메타 컬럼 `_lsn,_source_ts_ms,_op,_is_deleted,_event_id,_applied_at` |
| Gold | `fact_orders`, `fact_order_items` | `order_date` identity partition |
| Gold | dims + marts | 무파티션 |
| Quality | `order_payment_consistency`, `consistency_runs`, `dq_results` | – |

- **Iceberg를 쓰는 이유가 코드에 드러나는 곳**: MERGE(Silver), `snapshot-id` time travel로 재처리 입력 고정(`replay_idempotency.py`),
  `rewrite_data_files` / `rewrite_position_delete_files` / `expire_snapshots`(`spark/maintenance/iceberg_maintenance.py`),
  hidden partitioning 비교(벤치마크 B, 메모리 부족으로 미완주), `.files` 메타데이터 테이블로 파일 통계 측정.
- 스키마 변경: Bronze는 raw JSON이라 깨지지 않고, Silver는 새 컬럼을 STRING으로 추가(PII 테이블은 격리). 컬럼은 삭제하지 않는다.
- Iceberg vs Hudi/Delta: Spark와 Trino가 같은 카탈로그로 읽고 쓸 수 있고 엔진 중립적인 스펙이라 선택. Hudi의 record-level index/MOR 최적화는 사용하지 않았다.

## 9. Security / PII

상세: [docs/security.md](docs/security.md)

| 데이터 | 분류 | Bronze (Restricted) | Silver (Pseudonymized) | Gold (Analytics-safe) |
|---|---|---|---|---|
| email | direct PII | 원문 | HMAC-SHA256 `email_hash` | 없음 |
| phone | direct PII | 원문 | `***-****-1234` | 없음 |
| full_name, street_address | direct PII | 원문 | 제거 | 없음 |
| city, region | quasi-identifier | 원문 | 유지 | 유지 |
| payment_token | 민감 참조값 | 원문 | 제거 | 없음 |
| card_brand, card_last4 | 저민감 | 원문 | 유지 | brand만 |
| 카드 PAN / CVV | – | **생성·수집하지 않음** | – | – |

- 정책 단일 소스: `spark/common/pii_policy.py`. PII 테이블의 DELETE tombstone은 PK만 남긴다.
- 검증: `tests/unit/test_pii.py`(Luhn 기반 PAN 탐지로 generator 출력 검사 포함), `tests/unit/test_gold_sql.py`(Gold SQL에 금지 컬럼 없음).
- 운영 매핑: S3 SSE-KMS, RDS/MSK KMS·TLS, IAM `pipeline`(전 레이어) vs `analyst`(Gold prefix만) — `infra/terraform/production-reference/iam.tf`.
  테이블/컬럼 RBAC(Lake Formation, Trino access control)는 문서 수준. Vault 등은 구현하지 않음.
- 한계: Bronze와 Kafka에는 원문 PII가 남는다(삭제권 대응 미흡). crypto-shredding / Bronze retention은 Future.

## 10. Data Quality

`quality/rules.py`(규칙 메타데이터 + 순수 구현) · `quality/run_quality.py`(Spark SQL, 결과 `quality.dq_results`)

| 규칙 | 심각도 | 비고 |
|---|---|---|
| order total >= 0 | critical | |
| quantity > 0 | critical | |
| 잘못된 상태 전이 | critical | Bronze의 before.status → after.status를 `domain/lifecycle.py` 허용표와 anti-join |
| PAID 주문의 결제 정합성 | critical | 7절 VIOLATION 수 |
| 주문 금액 = 품목 합계 | warning | 서로 다른 토픽 → 일시 불일치 가능 |
| FK-like 무결성 (items→orders, items→products, orders→customers) | warning | 동일 이유 |

- `--fail-on-critical`로 Airflow task를 실패시킨다. 결함 주입: `FAULT_INVALID_TRANSITION_PROB`, `FAULT_AMOUNT_MISMATCH_PROB`, `FAULT_MISSING_PAYMENT_PROB`.
- **OLTP ↔ Gold 대사**: `quality/oltp_gold_reconciliation.py`가 Postgres와 Trino(`gold.daily_sales`)의 일별 주문 수·매출을 비교한다.
  매출 정의(`REVENUE_STATUSES`)는 Gold와 공유. 스트림이 흐르는 동안은 `--exclude-recent-days`로 정산된 날짜만 비교하고,
  정확한 일치 검증은 generator 정지 → Bronze 따라잡기 확인 → Silver/Gold 실행 후 수행한다.

## 11. Semantic Layer (지표 정의)

Gold 테이블의 의미와 비즈니스 지표 계산식을 **사람과 LLM 에이전트가 같은 파일로 읽도록** 코드 옆에 고정했다.
상세: [docs/semantic-layer.md](docs/semantic-layer.md)

- `semantic/tables.yaml`: Gold 9개 테이블의 grain, 컬럼 설명, 매출 인정 상태
- `semantic/metrics.yaml`: 지표 10개(총매출, 객단가, 카테고리 매출, 결제 성공률, 취소율 등)의 Trino SQL, 신뢰도(high/medium/low), 주의사항
- `tests/unit/test_semantic_layer.py`: 문서가 코드와 어긋나면 CI가 실패한다. 컬럼 목록은 `build_gold.py`의 SELECT에서 직접 추출해 비교하고, 매출 정의는 `domain/lifecycle.py`와 대조하며, 지표 SQL이 읽기 전용이고 PII 컬럼을 쓰지 않는지 검사한다.

정의를 정리하다 발견한 함정: 원천 시스템은 취소 주문을 나중에 DELETE하고 Gold는 삭제된 행을 제외하므로,
**Gold의 취소 주문 수·취소율·환불 금액은 과소 추정**이다. 이 지표들은 `reliability: low`로 표시하고 이유를 함께 기록했다.

## 12. Benchmark Method

상세 및 결과 표: [docs/benchmarks.md](docs/benchmarks.md). 결과 파일: `benchmarks/results/*.json`.

## 실행 증거

로컬 Docker(노트북, Docker 한도 약 7.7GiB)에서 전체 스택(12개 서비스)을 설정 변경 없이 띄우고 직접 측정한 결과입니다. 합성 데이터이며, 상세 값과 재현 명령은 [docs/evidence.md](docs/evidence.md)에 있습니다.

| 항목 | 결과 |
|---|---|
| CDC 파이프라인 | Debezium 커넥터 RUNNING, Bronze 스트리밍 지연 0 |
| 데이터 품질 | DQ 규칙 8/8 통과, 위반 0 |
| OLTP ↔ Gold 대조 | 스트리밍이 따라잡은 뒤 일별 주문 수·매출 일치 |
| 중복 주입 | 100건 재발행 후에도 Silver 중복 0 |
| 오래된 이벤트 방어 | 낮은 LSN 이벤트를 재투입해도 최신 상태 유지 |
| 재처리 멱등성 | 5개 테이블 모두 IDEMPOTENT, 재적용 커밋의 데이터 파일 0개 |
| 스키마 진화 | 일반 테이블은 컬럼 자동 추가, PII 테이블은 격리 |
| 파일 압축 | 2,000개 → 1개 파일, Trino 쿼리 중앙값 4,397ms → 321ms (약 13.7배). 조건: 2만 행을 50회 append × 40개 파일로 인위적으로 쪼갠 2,000개 소파일 기준, 단일 노드, 쿼리 5회 중앙값 |
| Skew 조인(2만 건) | baseline 4,166ms, AQE 917ms, salting 2,311ms (결과 동일) |
| Airflow | `silver_apply` 2회 실행 모두 성공, 평균 51초 |

### 화면
- Airflow: [DAG 목록](docs/screenshots/airflow-dag-list.webp), [실행 요약](docs/screenshots/airflow-dag-runs.webp), [태스크 로그](docs/screenshots/airflow-task-log.webp), [PII 컬럼 격리 경고](docs/screenshots/airflow-quarantine-warning.webp)
- [Spark Structured Streaming](docs/screenshots/spark-streaming-ui.webp), [스토리지 콘솔](docs/screenshots/storage-console.webp)
- Trino: [admin 쿼리 이력](docs/screenshots/trino-ui-admin.png), [벤치마크 쿼리 이력](docs/screenshots/trino-ui-bench.webp)
- [컨테이너 상태](docs/screenshots/docker-compose-ps.png)

### 한계
- 데이터는 합성이고, 벤치마크는 기본 규모(100만 건)가 아닌 2만 건으로 돌린 단일 노드 상대 비교입니다.
- 도착 지연 p99 30초와 소스 지연 최대 약 20초는 설정값(트리거 30초, 결제 지연 최대 20초)에서 나온 값입니다.
- OLTP ↔ Gold 대조는 일별 주문 수와 매출만 비교합니다.
- 파티셔닝 벤치마크는 메모리 부족으로 완주하지 못했습니다.
- Airflow는 SQLite + SequentialExecutor 구성의 로컬 데모입니다.

### 재현 시 알아둘 점
- `minio/minio` 이미지가 삭제되어 `docker.io/pgsty/silo` 이미지로 교체했습니다.
- Spark 이미지 빌드를 위해 Dockerfile에 `pip install --upgrade pip`를 추가했습니다.
- `make`가 없는 Windows에서는 `docker compose exec`로 직접 실행합니다.
- Spark 잡은 `bash bin/spark-run <경로>`로 실행합니다(`python3`로는 pyspark가 없음).

| | 스크립트 | 측정 |
|---|---|---|
| A. Small file / Compaction | `benchmarks/compaction/run.py` | 파일 수, 평균 파일 크기, Trino latency(중앙값), processed bytes — compaction 전/후 |
| B. Partition strategy | `benchmarks/partitioning/run.py` | none / day / day+bucket(16) × 쿼리 3종: scan bytes, runtime, file count |
| C. Skew | `benchmarks/skew/run.py` | baseline / AQE skew join / salting: wall time, 스테이지별 max/median task 시간 비율(Spark REST API), 결과 동일성 assert |
| D. Arrival lag | `benchmarks/arrival_lag/measure.py` | P50/P95/P99, 권장 grace |

규모는 `BENCH_EVENTS=100000 / 1000000 / 5000000 / 10000000`로 조절한다. 단일 노드 결과이므로 변형 간 **상대 비교**로만 해석한다.

## 13. Test Strategy

| 구분 | 위치 | 실행 | CI |
|---|---|---|---|
| Unit (CDC 파싱/적용, PII, 정합성, DQ, lag, partition invariant, schema evolution, generator, Gold SQL, semantic layer) | `tests/unit` | `make test` | ✅ `python` job |
| Failure scenarios 1–8 (순수 로직) | `tests/failure` | `make test` | ✅ `python` job |
| 설정 정합성 (compose ↔ .env.example ↔ connector ↔ schema.sql ↔ Trino catalog ↔ DAG) | `tests/unit/test_config_consistency.py` | `make test` | ✅ |
| PySpark 변환 = 순수 로직 동치성 (Bronze 컬럼, event_id, latest-per-key, PII UDF) | `tests/spark` (`-m spark`) | `make test-spark` | ✅ `spark` job (Java 17) |
| Live stack (Kafka partition invariant, Trino Gold 조회, Gold PII 컬럼 부재) | `tests/integration` (`-m integration`) | `make test-integration` | ❌ 로컬 전용 |
| Scenario 9, 10, 벤치마크 | `scripts/`, `benchmarks/` | Makefile target | ❌ 로컬 전용 |
| `docker compose config`, `terraform fmt/validate` | – | – | ✅ |

기본 `pytest`는 `-m 'not integration and not spark'`. CI에 `--exit-zero`나 `|| true`는 없다.

## 14. Local Execution

요구사항: Docker Desktop (메모리 8GB 이상 권장), make, 최초 실행 시 인터넷(이미지 + Maven 패키지 다운로드).

```bash
cp .env.example .env              # change-me 값을 모두 교체 (PII_HMAC_KEY: openssl rand -hex 32)
make up                           # 전체 스택 빌드/기동, connector 자동 등록, generator 시작
make connector-status             # RUNNING 확인
docker compose logs -f spark-streaming   # Bronze 적재 로그 (Spark UI :4040)

make verify-partitioning          # Kafka per-key invariant 검증
make silver && make gold          # 또는 Airflow(:8081)에서 DAG unpause
make consistency && make quality
make trino                        # SELECT * FROM gold.daily_sales ORDER BY order_date DESC LIMIT 10;
```

| UI | 주소 |
|---|---|
| Trino | http://localhost:8080 |
| Airflow | http://localhost:8081 (admin 비밀번호는 `docker compose logs airflow`에 출력, standalone 모드) |
| MinIO console | http://localhost:9001 |
| Spark UI (streaming / batch) | http://localhost:4040 / http://localhost:4041 |
| Kafka Connect REST | http://localhost:8083 |

장애 시나리오: `make inject-duplicates`, `make inject-stale`, `make schema-evolution`, `make replay-idempotency`, `make checkpoint-restart`.
벤치마크: `make lag`, `make bench-compaction`, `make bench-partitioning`, `make bench-skew` (`BENCH_EVENTS` 조절).

## 15. Production Mapping

**AWS에는 아무것도 배포하지 않았다.** `infra/terraform/production-reference/`는 참조 구성이며 apply한 적이 없다 (CI는 fmt/validate만).

| Local | Production reference | Terraform |
|---|---|---|
| PostgreSQL | RDS PostgreSQL (`rds.logical_replication=1`, Secrets Manager 관리 비밀번호) | `rds.tf` |
| Kafka | MSK (TLS, KMS) | `msk.tf` |
| Debezium on Kafka Connect | MSK Connect | 문서만 |
| MinIO | S3 (SSE-KMS, versioning, public access block) | `storage.tf` |
| Iceberg JDBC catalog | Glue Data Catalog (레이어별 DB) | `storage.tf` |
| Spark local[*] | EMR Serverless | `compute.tf` |
| Airflow (docker exec) | MWAA + EMR Serverless operator | 문서만 |
| Trino | Athena(Iceberg) 또는 Trino on EKS/EC2 | 문서만 |
| 레이어 접근 통제 | IAM pipeline / analyst(Gold만) | `iam.tf` |

## 16. Known Limitations / Future Improvements

**로컬 전체 스택 실행으로 확인한 항목** ([docs/evidence.md](docs/evidence.md))

- 이미지 호환성: `minio/minio`·`minio/mc`는 Docker Hub에서 삭제되어 MinIO 호환 `docker.io/pgsty/silo`로 교체. `quay.io/debezium/connect:2.7.3.Final`, `trinodb/trino:451`, `apache/spark:3.5.1-python3`(+ `pip` 업그레이드)는 동작 확인.
- Spark(Iceberg 1.5.2 JdbcCatalog) ↔ Trino 451(JDBC catalog + native S3) 상호 운용: Spark가 쓴 Silver/Gold를 Trino에서 조회.
- Airflow `silver_apply` DAG 2회 실행 성공(docker.sock 방식, 로컬 데모 전용 · root 권한 필요).

**아직 검증하지 않은 항목**

- `remove_orphan_files`(S3FileIO 경로)는 opt-in(`--orphans`)이며 미검증.
- 통제된 Spark checkpoint 재시작 시나리오(9번). 강제 종료 후 재기동에서 중복이 늘지 않은 사례는 있으나 통제된 실험은 아니다.
- 파티셔닝 벤치마크는 로컬 메모리 한도(약 7.7GiB)에서 OOM으로 완주하지 못했다.
- 벤치마크 기본 규모(100만 건 이상) 실행. 현재 수치는 2만 건.
- Terraform은 로컬에서 validate하지 않았다(CI에서 fmt/validate만 수행, apply 없음).

**설계상 한계 / Future**

- Silver 신선도는 분 단위(마이크로배치). `foreachBatch` 스트리밍 Silver, stream-stream join 기반 실시간 정합성.
- 정합성 anchor가 주문의 최신 이벤트 시각이라 SHIPPED 등 후속 이벤트가 grace 시계를 다시 시작한다 → PAID 전이 시각 anchor로 개선.
- Bronze/Kafka의 원문 PII 삭제(erasure) 미지원 → crypto-shredding, Bronze retention.
- JSON(스키마 없음) → Avro + Schema Registry로 타입 계약 강화.
- Gold 전체 재생성 → 증분 MERGE. Replication slot lag, 파이프라인 SLA 모니터링(Prometheus 등) 미구현.
- 벤치마크는 단일 노드 결과. 실제 클러스터 비교는 미수행.
