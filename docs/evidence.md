# CommerceLake 실행 증거 (로컬 Docker, 2026-10-08~09, 단일 환경)

모든 수치는 **같은 노트북에서 한 번 띄운 스택**에서 나왔다. 합성 데이터이고, 아래 설정값이 만든 결과가 섞여 있다. 다른 컴퓨터에서 먼저 한 번 돌려 같은 시나리오를 확인했지만, 이 문서의 숫자는 노트북 실행분만 쓴다.

## 1. 환경
- Windows 노트북(물리 RAM 16GB), Docker Desktop(WSL2) 한도 약 7.7GiB, 설정 변경 없음
- 전체 스택 12개 서비스: Postgres, Kafka(KRaft), Kafka Connect/Debezium, Spark(+streaming), Trino, Airflow, MinIO 호환 스토리지(Silo), catalog-db, generator 등
- Spark 단일 노드 local[*] (CPU 8), 드라이버 메모리 기본 4g
- 합성 데이터(generator), 실제 운영 트래픽 아님

## 2. 재현 중 수정한 항목 (README 반영 완료)
| 문제 | 원인 | 조치 |
|---|---|---|
| `minio/minio`, `minio/mc` pull 거부 | Docker Hub에서 이미지 삭제, quay.io 익명 pull 거부 | `docker.io/pgsty/silo:RELEASE.2026-08-06T00-00-00Z`로 교체, `minio-init`은 `mc` 대신 `mcli` 사용 |
| Spark 이미지 빌드 실패 (`confluent-kafka`, `rdkafka.h` 없음) | apache/spark:3.5.1-python3의 Python 3.8 + 오래된 pip가 wheel을 못 받고 소스 빌드 | Dockerfile에 `pip install --upgrade pip` 추가 |
| Windows에 `make` 없음 | Makefile 타깃 | `docker compose exec spark ...`로 직접 실행 |
| Spark 잡 경로 | `bin/spark-run`의 작업 디렉터리는 `/opt/commercelake`, 잡은 `spark/` 아래 | `spark/silver/apply_cdc.py`처럼 `spark/` 접두사 |
| `quality/*`, `scripts/failure/replay_idempotency.py`, `benchmarks/*` | pyspark를 쓰는 Spark 잡 | `python3`가 아니라 `bash bin/spark-run <path>`로 실행 (`No module named 'pyspark'` 방지) |
| PowerShell에서 `>` 후 `findstr`이 비어 보임 | PowerShell 리다이렉트가 UTF-16 저장 | cmd를 쓰거나 `Select-String` / `Out-File -Encoding utf8` |
| 강제 종료(`wsl --shutdown`) 후 Airflow 웹서버가 안 뜸 | `/opt/airflow/airflow-webserver.pid`가 남아 있어 기동 거부 | pid 파일 삭제 후 `docker compose restart airflow` (2~3분 소요) |

`verify_partitioning.py`, `inject_duplicates.py`, `inject_stale_event.py`, `schema_evolution.py`, `oltp_gold_reconciliation.py`는 `python3`로 직접 실행된다.

## 3. 정합성·품질 결과
| 항목 | 결과 |
|---|---|
| Debezium 커넥터 `commerce-postgres` | RUNNING (task 0 RUNNING) |
| Bronze 스트리밍 | `maxOffsetsBehindLatest` 0 |
| 파티션 불변식 (`verify_partitioning.py`) | OK (키가 2개 이상 파티션에 걸린 경우 0) |
| 일관성 검사 (orders↔payments) | CONSISTENT 425. grace는 측정값 사용(아래 도착 지연 참고) |
| DQ 규칙 | 8/8 PASS, violations 0 |
| OLTP ↔ Gold 일별 주문수·매출 | 스트리밍이 따라잡은 뒤 `--exclude-recent-days 0`에서 일치 |

### 대조(reconciliation)에서 먼저 불일치가 났던 경위
generator를 멈춘 직후 Silver→Gold→대조를 돌리면 21일 중 1~3건씩 어긋났다(예: 38 vs 39). 원인은 Bronze 스트리밍(30초 트리거)이 마지막 변경분을 아직 못 받은 타이밍이었다. 스트리밍이 따라잡은 뒤 Silver→Gold를 다시 만들자 일치했다(orders `bronze_rows` 3542 → 3556). 순서: **generator 정지 → 스트리밍 따라잡기 대기 → Silver → Gold → 대조**.

### Gold 결과 확인 (Trino)
`gold.daily_sales` 컬럼: `order_date, orders, revenue_orders, gross_revenue, cancelled_orders, avg_order_value`. 대조 때의 OLTP 값과 같은 일별 값이 조회됐다.

| order_date | orders | gross_revenue |
|---|---|---|
| 2026-09-14 | 42 | 24,235,794.34 |
| 2026-09-15 | 50 | 17,485,665.74 |
| 2026-09-17 | 41 | 17,124,764.87 |

Gold 테이블 9개: customer_order_metrics, daily_sales, dim_customer, dim_date, dim_product, fact_order_items, fact_orders, payment_metrics, product_performance.

## 4. 장애 시나리오 결과
| 시나리오 | 결과 |
|---|---|
| 중복 주입 (`inject_duplicates.py`) | 100건 재발행, 다른 파티션으로 간 건 0. Bronze orders 이벤트 3694, 고유 `event_id` 3593(차이 101 = 중복 100 + stale 재투입 1). Silver는 `silver_rows` = `distinct_orders` = 1361, 중복 없음 |
| Stale 이벤트 방어 (order_id=1323) | 오래된 `CREATED→PAID`(LSN 32579472) 재투입 후에도 당시 Silver 조회 결과 `SHIPPED / _lsn 32682576` 유지. (이후 generator가 같은 주문을 더 진행시켜 나중 조회에서는 `COMPLETED / _lsn 32766024`. 더 높은 LSN이 정상 적용된 것이며 방어 결과와 모순되지 않는다) |
| 재처리 멱등성 (`replay_idempotency.py`) | 5개 테이블 모두 IDEMPOTENT. 고정 Bronze 스냅샷 1460768368996729971, 재처리 전후 fingerprint 동일. 행 수: customers 778, products 313, orders 1361, order_items 3461, payments 906. 재적용 커밋은 모두 `0 data files and 0 delete files` |
| 스키마 진화: 일반 테이블 | `orders.coupon_code` 추가 → Silver 로그 `schema evolution -> adding column coupon_code STRING`, `added_columns: ['coupon_code']`, Trino `DESCRIBE`에 `coupon_code varchar` |
| 스키마 진화: PII 테이블 | `customers.birth_year`는 `QUARANTINED new upstream columns ['birth_year']`, Silver에 자동 반영되지 않음 |
| 변경 전 기준선 | 변경 전 Silver는 5개 테이블 모두 `added_columns: []`, `quarantined_columns: []` |
| 비정상 종료 후 복구 (의도하지 않은 사례) | `wsl --shutdown`으로 전체 컨테이너를 강제 종료했다가 `docker compose up -d`로 재기동. `silver.orders` 행 수 보존(1361). Bronze orders 이벤트-고유 이벤트 차이는 종료 전후 모두 101(재시작으로 중복이 늘지 않음). 이후 Silver 1382 = 고유 1382 |

주의: 비정상 종료 사례는 통제된 실험이 아니다. 종료 시점에 스트리밍이 처리 중인 배치가 있었는지는 모른다. 파티셔닝 벤치마크가 메모리를 다 쓰던 때에 `spark-streaming`이 강제 종료 후 자동 재시작되는 일도 한 번 더 있었다(`restart: unless-stopped`).

## 5. 벤치마크 결과
### 도착 지연 (`benchmarks/arrival_lag/measure.py`, 쌍 720개)
| 구분 | p50 | p95 | p99 | max |
|---|---|---|---|---|
| 소스 지연 | 0 | 10,716ms | 18,033ms | 20,164ms |
| 도착 지연 | 0 | 0 | 30,005ms | 30,017ms |

권장 grace 60,010ms(p99의 2배). `quality/consistency_job.py`가 이 측정값을 읽어 `grace_source: measured:arrival_lag.json`, `grace_ms: 60010`을 사용했다(측정 전 기본값은 300,000ms).
해석 주의: 도착 지연 p99 30초는 `BRONZE_TRIGGER_SECONDS=30`, 소스 지연 최대 약 20초는 generator `PAYMENT_DELAY_MAX_SEC=20`과 같다. 시스템 성능이 아니라 **설정이 만든 값**이다.

### Compaction (`benchmarks/compaction/run.py`, 20,000행)
| 구분 | 데이터 파일 | 전체 크기 | Trino 쿼리 중앙값 | 최소~최대 |
|---|---|---|---|---|
| 압축 전 | 2,000 | 4,886,770 B | 4,397.3ms | 3,625.4~5,989.2ms |
| 압축 후 | 1 | 320,564 B | 320.7ms | 298.7~383.5ms |

중앙값 기준 약 13.7배 빨라짐(2만 행을 50회 append × 40개 파일로 인위적으로 쪼갠 2,000개 소파일 기준, 단일 노드). 쿼리 5회 측정, 재작성 실패 0. 스트리밍 적재가 실제로 만든 소파일을 측정한 값이 아니다. 크기 감소는 파일마다 붙는 Parquet 메타데이터 제거 효과가 크다.

### Skew (`benchmarks/skew/run.py`, 20,000건, 핫 키 비율 0.4(관측 0.401), salt 버킷 16)
| 변형 | wall time | 최악 스테이지 편차 | 비고 |
|---|---|---|---|
| baseline | 4,165.6ms | 4.6배 (중앙 132ms, 최대 606ms, 태스크 64) | 기준 |
| AQE skew join | 917.1ms | 1.2배 (중앙 88ms, 최대 104ms, 태스크 8) | baseline 대비 약 4.5배 빠름 |
| salting | 2,310.6ms | 4.1배 (중앙 19ms, 최대 78ms, 태스크 64) | baseline 대비 약 1.8배 빠름 |

세 변형의 결과 값은 동일(`results_equal_across_variants: true`).
해석 주의: 변형당 한 번 측정한 값이고 규모가 작다. AQE는 태스크 수 자체가 8로 줄어(파티션 병합) 편차 비율을 baseline과 단순 비교할 수 없다. salting은 wall time은 줄었지만 태스크가 매우 짧아(중앙 19ms) 편차 비율이 노이즈에 가깝다.

### Partitioning (`benchmarks/partitioning/run.py`): **완주하지 못함**
동일한 2만 행이 변형 1에서는 데이터 파일 8개(361,023B), 변형 2에서는 180개(745,172B)로 저장되는 것까지는 확인했다. 이후 변형은 파티션이 많아 Iceberg가 파티션마다 Parquet writer를 열면서(`FanoutDataWriter`) 메모리가 늘어 완주하지 못했다. 2만 건에서는 Java 힙 OOM(`HeapBytesCompressor`), 5천 건에서는 프로세스가 로그 없이 종료됐다. 쿼리 시간 비교는 확보하지 못했다.

## 6. 오케스트레이션·운영 화면 증거
스크린샷은 `docs/screenshots/`에 있다.

### Airflow (:8081)
- DAG 6개가 로드됨. 생성 설정상 모두 일시중지(paused) 상태로 시작. ([목록](screenshots/airflow-dag-list.webp))
- `silver_apply`만 해제 후 수동 트리거. 총 2회 실행 모두 success, 소요 49~53초(평균 약 51초). ([실행 요약](screenshots/airflow-dag-runs.webp))
- 태스크 로그에 `Command exited with return code 0`. ([로그](screenshots/airflow-task-log.webp))
- 로그를 WARNING으로 필터하면 `QUARANTINED new upstream columns ['birth_year']`가 보임 → 스키마 진화 PII 격리가 Airflow 경로에서도 동작. ([경고 로그](screenshots/airflow-quarantine-warning.webp))
- 확인 후 DAG를 다시 일시중지로 되돌림.
- 로그인은 `admin` + 컨테이너 안 `standalone_admin_password.txt`의 비밀번호(문서에 적지 않음).

### Spark UI (:4040, Structured Streaming)
- `bronze_cdc_ingest` RUNNING, 가동 27분 45초 시점 Latest Batch 36. ([화면](screenshots/spark-streaming-ui.webp))
- Avg Input Rate 2.77/s, Avg Process Rate 7.73/s. 쿼리 재시작 이후의 평균이고 generator를 대부분 멈춘 상태라 처리 한계 수치가 아니다. 처리 속도가 입력 속도를 웃돌아 따라잡고 있었다는 정도만 읽을 수 있다.

### 스토리지 콘솔 (Silo/MinIO 호환, :9001)
- 버킷 `lakehouse`: 34.3 MiB, 객체 7,570개. 프리픽스 `bench / bronze / gold / quality / silver`. ([화면](screenshots/storage-console.webp))
- 접속 계정은 `.env.example`의 기본 placeholder. 로컬 데모용이며 `.env`는 커밋하지 않는다.

### Trino (:8080)
- 웹 UI 쿼리 목록에 사용자 `admin`(trino-cli)의 FINISHED 쿼리가 남아 있음(`DESCRIBE gold.daily_sales`, `system.runtime.queries` 조회). ([admin 이력](screenshots/trino-ui-admin.png))
- 벤치마크 사용자 `commercelake-bench`가 `part_day` 테이블에 날린 쿼리도 FINISHED로 남아 있다. 벤치마크 쿼리가 Trino에서 실행된 기록일 뿐이며, 파티셔닝 비교 결과가 아니다(해당 벤치마크는 완주하지 못함). ([bench 이력](screenshots/trino-ui-bench.webp))
- 클러스터 개요의 RUNNING/QUEUED QUERIES, ROWS/SEC 등이 거의 0인 것은 정상이다. 그 순간의 실시간 부하 게이지라 실행 중인 쿼리가 없으면 0이다. 증거는 쿼리 이력이다.
- 인증 없음(로컬 데모).

### 컨테이너 상태
- 상시 서비스 모두 Up(healthcheck가 있는 서비스는 healthy). `debezium-register`, `minio-init`은 일회성 컨테이너라 `Exited (0)`, 정지시킨 `generator`는 `Exited (137)`. `spark-streaming`과 `airflow`의 가동 시간이 짧은 것은 각각 메모리 부족 후 자동 재시작, pid 파일 삭제 후 재시작 때문이다. ([화면](screenshots/docker-compose-ps.png))

## 7. 한계 (면접에서 먼저 말할 것)
- 벤치마크는 기본 규모(100만 건)가 아니라 **2만 건**으로 돌렸다. 비율은 참고할 수 있지만 절대 시간은 아니다. 단일 노드, 로컬 디스크, Docker 한도 약 7.7GiB의 **상대 비교**다.
- 데이터는 합성이다. 실제 트래픽 분포나 장애 패턴을 반영하지 않는다.
- OLTP↔Gold 대조는 일별 주문수와 매출만 비교한다. 행·컬럼 단위 비교가 아니다.
- generator가 주문을 최대 30일 전으로 backdate한다. generator가 도는 동안은 "정산 완료된 날" 가정이 깨져 대조가 어긋날 수 있다.
- 스키마 진화는 컬럼 **추가**만 다룬다. 컬럼 삭제는 Iceberg에 과거 값을 남기고 누락만 보고하며, 타입 변경은 다루지 않는다. 신규 컬럼은 항상 STRING이다.
- Airflow는 SQLite + SequentialExecutor 단일 프로세스(standalone)라 로컬 데모용이다. 운영 구성(Postgres 메타DB, Celery/Kubernetes executor)이 아니다.
- 스토리지·Airflow 계정은 기본 placeholder 값이다. 운영이라면 시크릿 관리가 필요하다.
- 정합성·DQ·대조 결과는 터미널 화면 캡처 없이 이 문서의 수치와 재현 명령이 근거다.
- 전체 파티셔닝 벤치마크는 완주하지 못했다.

## 8. 미완료
- 파티셔닝 벤치마크 완주 (메모리 여유가 있는 환경 또는 이벤트 수 조정)
- 통제된 checkpoint 재시작 시나리오 (스크립트가 bash라 Windows에서는 수동 변환 필요)

## 9. 재현 순서 (명령은 한 줄씩 실행)
`docker compose exec`는 stdin을 먹기 때문에 여러 줄을 한꺼번에 붙여넣으면 뒤 명령이 실행되지 않는다.

```
copy .env.example .env
docker compose up -d --build
docker compose ps -a
curl.exe -s http://localhost:8083/connectors/commerce-postgres/status
docker compose exec trino trino --catalog lakehouse --execute "SELECT source_table, count(*) FROM bronze.cdc_events GROUP BY source_table"
docker compose exec -T spark bash bin/spark-run spark/silver/apply_cdc.py
docker compose exec -T spark bash bin/spark-run spark/gold/build_gold.py
docker compose exec -T spark bash bin/spark-run benchmarks/arrival_lag/measure.py
docker compose exec -T spark bash bin/spark-run quality/consistency_job.py
docker compose exec -T spark bash bin/spark-run quality/run_quality.py
docker compose exec spark python3 scripts/verify_partitioning.py
docker compose exec spark python3 scripts/failure/inject_duplicates.py
docker compose exec spark python3 scripts/failure/inject_stale_event.py
docker compose exec -T spark bash bin/spark-run spark/silver/apply_cdc.py
docker compose exec -T spark bash bin/spark-run scripts/failure/replay_idempotency.py
docker compose exec spark python3 scripts/failure/schema_evolution.py
docker compose exec -T spark bash bin/spark-run spark/silver/apply_cdc.py
docker compose exec trino trino --catalog lakehouse --execute "DESCRIBE silver.orders"
docker compose stop generator
docker compose exec -T spark bash bin/spark-run spark/silver/apply_cdc.py
docker compose exec -T spark bash bin/spark-run spark/gold/build_gold.py
docker compose exec spark python3 quality/oltp_gold_reconciliation.py --exclude-recent-days 0
docker compose exec -T -e BENCH_EVENTS=20000 spark bash bin/spark-run benchmarks/compaction/run.py
docker compose exec -T -e BENCH_EVENTS=20000 spark bash bin/spark-run benchmarks/skew/run.py
```
순서 주의:
- 스키마 변경 전에 Silver를 한 번 돌려 기준선(`added_columns: []`)을 확보하고, `schema_evolution.py` 이후 약 1분 기다린 뒤 Silver를 다시 실행한다.
- `inject_stale_event.py`가 출력하는 `order_id`와 `expected` 값으로 `SELECT order_id, status, _lsn FROM silver.orders WHERE order_id = <출력된 번호>`를 조회한다. generator가 도는 동안은 시간이 지나면 더 높은 LSN으로 상태가 바뀔 수 있으니 주입 직후에 조회한다.
- 대조 전에는 generator를 멈추고 스트리밍이 따라잡을 때까지(트리거 30초) 기다린다.
- 벤치마크는 결과 JSON이 파일이 아니라 화면 끝에 출력되므로, 로그 파일로 저장한 뒤 끝부분을 본다.
- 강제 종료 후 Airflow가 안 뜨면: `docker compose exec airflow bash -c "rm -f /opt/airflow/airflow-webserver.pid /opt/airflow/airflow-webserver-monitor.pid"` → `docker compose restart airflow`.
