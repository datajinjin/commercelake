# Semantic Layer (지표 정의)

## 왜 만들었나

Gold 테이블만 보면 "매출"이 `total_amount`의 합인지 `line_amount`의 합인지, 취소 주문이 빠지는지 알 수 없다.
같은 질문에 사람마다(또는 LLM 에이전트마다) 다른 SQL을 쓰면 다른 숫자가 나온다.
그래서 **테이블의 의미와 지표 계산식을 파일 하나에 고정**하고, 이 파일이 코드와 어긋나면 CI가 실패하게 했다.

| 파일 | 내용 |
|---|---|
| `semantic/tables.yaml` | Gold 9개 테이블: 설명, grain, 파티션, 컬럼별 설명, 매출 인정 상태 |
| `semantic/metrics.yaml` | 지표 10개: 설명, 단위, 테이블·컬럼, Trino SQL, 신뢰도, 주의사항 |
| `semantic/__init__.py` | YAML 로더, `build_gold.py`에서 출력 컬럼 추출, 기간을 채운 SQL 생성 |
| `tests/unit/test_semantic_layer.py` | 문서와 코드의 일치 검사 |

## 지표 목록

| 지표 | 테이블 | 신뢰도 | 비고 |
|---|---|---|---|
| `gross_revenue` 총매출 | fact_orders | high | PAID·SHIPPED·COMPLETED 주문의 `total_amount` 합 |
| `revenue_orders` 매출 인정 주문 수 | fact_orders | high | |
| `avg_order_value` 객단가 | fact_orders | high | |
| `category_revenue` 카테고리별 매출 | fact_order_items | medium | 품목 합계와 주문 총액이 잠시 어긋날 수 있음, 카테고리는 현재 값 |
| `units_sold` 판매 수량 | fact_order_items | high | |
| `purchasing_customers` 구매 고객 수 | fact_orders | high | |
| `repeat_customer_rate` 재구매 고객 비율 | customer_order_metrics | high | 기간 필터 없는 누적 지표 |
| `payment_success_rate` 결제 성공률 | payment_metrics | medium | 취소 주문 삭제 시 결제도 함께 삭제됨 |
| `cancellation_rate` 주문 취소율 | daily_sales | **low** | 과소 추정 (아래 참고) |
| `refunded_amount` 환불 금액 | payment_metrics | **low** | 과소 추정 (아래 참고) |

## 정리하면서 발견한 함정: 취소 지표의 과소 추정

생성기(`generator/workload.py`)는 원천 시스템의 실제 동작을 흉내 내어 CANCELLED 주문을 나중에 `DELETE`한다.
이때 `order_items`와 `payments`도 `ON DELETE CASCADE`로 함께 삭제된다.
Gold는 삭제된 행(`_is_deleted`)을 제외하므로 `daily_sales.cancelled_orders`는 **아직 삭제되지 않은 취소 주문**만 센다.

따라서 Gold만으로는 취소율과 환불 금액을 정확히 계산할 수 없다. 이 지표들은

- `reliability: low`로 표시하고,
- 결과 컬럼 이름을 `cancellation_rate_lower_bound`, `refunded_amount_lower_bound`로 붙여 하한값임을 드러내고,
- 이유를 `caveats.cancelled_orders_deleted`에 기록했다.

정확한 값은 Bronze CDC 이력(`lakehouse.bronze.cdc_events`)에 DELETE 이전 상태가 남아 있어 계산할 수 있다.
다만 Bronze는 PII가 있는 제한 구역이라 분석 사용자에게 열지 않는다. 정확한 취소 지표가 필요하면
Silver/Gold에 "취소 이벤트 팩트"를 따로 만드는 것이 맞다 (Future).

## CI가 검사하는 것

1. Gold 테이블 목록과 각 테이블의 컬럼 이름·순서가 `build_gold.py`의 SELECT 출력과 정확히 같다.
2. 모든 컬럼에 설명이 있다.
3. 매출 인정 상태가 `domain/lifecycle.REVENUE_STATUSES`와 같다.
4. 지표가 참조하는 테이블·컬럼이 존재하고, 선언한 컬럼이 SQL에 실제로 등장한다.
5. 지표 SQL은 `SELECT`로 시작하고 쓰기 구문이 없으며, Gold 금지 컬럼(PII와 가명값)을 쓰지 않는다.
6. 신뢰도가 low인 지표는 주의사항이 반드시 있다.
7. 기간 파라미터는 `yyyy-mm-dd`만 받는다 (SQL 주입 방지).

## 한계

- 지표 SQL은 문법·참조 검사만 CI에서 하며, **Trino에서 실제로 실행해 값을 대조하지는 않았다.**
  로컬 스택에서 `gross_revenue`와 `daily_sales.gross_revenue` 합계를 비교하는 통합 테스트가 다음 단계다.
- 기간 파라미터는 날짜 하나뿐이다. 차원(지역, 카드사 등)별 필터는 지표 SQL을 직접 고쳐 써야 한다.
