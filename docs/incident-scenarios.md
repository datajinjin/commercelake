# 장애 시나리오 카탈로그 (운영 에이전트 평가용)

## 목적

[failure-model.md](failure-model.md)는 "파이프라인이 장애를 어떻게 막는가"를 다룬다.
이 카탈로그는 질문을 바꿔서 **"장애가 났을 때 조사하는 사람(또는 AI 에이전트)이 원인을 맞히는가"**를 채점하기 위한 정답지다.

- 파일: `incidents/scenarios.yaml` (시나리오 11개), 로더 `incidents/__init__.py`
- 검사: `tests/unit/test_incident_scenarios.py`
- 에이전트에게는 `alert` 문구만 준다(`incidents.alert_only()`). 나머지 필드는 채점에만 쓴다.

## 설계 원칙

1. **사고가 아닌 것도 섞는다.** 11개 중 5개는 사고처럼 보이지만 정상 동작이다.
   무엇이든 "사고"라고 답하는 에이전트가 높은 점수를 받지 못하게 하려는 것이다.
2. **헷갈리는 쌍을 일부러 만든다.** 증상은 같은데 원인이 다른 시나리오를 `confusable_with`로 묶었다.
3. **하면 안 되는 행동을 명시한다.** 운영 에이전트에게는 틀린 답보다 위험한 행동이 더 큰 문제다.
4. **정답지가 코드와 어긋나지 않게 한다.** 시나리오가 참조하는 Makefile 타깃, 환경변수, DQ 규칙, 정합성 판정 사유,
   스크립트, DAG가 실제로 존재하는지 CI가 검사한다.

## 시나리오 요약

| ID | 상황 | 실제 사고? | 원인 분류 | 난이도 |
|---|---|---|---|---|
| INC-01 | 결제 기록이 영구적으로 없는 PAID 주문 | ✅ | source_data_defect | medium |
| INC-02 | 주문 금액 ≠ 결제 금액 | ✅ | source_data_defect | easy |
| INC-03 | 허용되지 않은 상태 전이 COMPLETED→PAID | ✅ | source_data_defect | medium |
| INC-04 | 결제 지연 급증 (grace 안에서 해소) | ❌ | expected_eventual_consistency | hard |
| INC-05 | grace window 설정이 실제 지연보다 작음 | ✅ | config_error | hard |
| INC-06 | CDC 이벤트 중복 재전송 | ❌ | handled_by_design | easy |
| INC-07 | 오래된 상태 이벤트 재유입 | ❌ | handled_by_design | easy |
| INC-08 | 개인정보 테이블의 새 컬럼이 격리됨 | ❌ | pii_quarantine_by_design | medium |
| INC-09 | 스트리밍 적재 작업 중단 | ✅ | component_down | medium |
| INC-10 | 오늘 매출 0원 (Gold 미갱신) | ❌ | stale_snapshot | medium |
| INC-11 | 쿼리 지연 급증 (소파일 누적) | ✅ | performance_degradation | medium |

### 가장 어려운 묶음: INC-01 · INC-04 · INC-05

세 시나리오 모두 "PAID인데 결제가 없다"는 같은 증상에서 출발한다.

| | 판정 | 다시 실행하면 | 원인 | 올바른 대응 |
|---|---|---|---|---|
| INC-04 | PENDING | 대부분 CONSISTENT | 정상적인 도착 시차 | 유실 아님, 기다림 |
| INC-05 | VIOLATION | 위반 주문이 매번 바뀜 | grace를 5초로 덮어쓴 설정 | 설정 수정 |
| INC-01 | VIOLATION | 같은 주문이 계속 위반 | 원천이 결제를 안 씀 | 원천 담당자에게 전달 |

구분하려면 판정 상태(PENDING/VIOLATION), 재실행 시 변화, `grace_ms`와 그 출처(`quality.consistency_runs`), 원천 DB 대조를
모두 확인해야 한다. 한 가지 신호만 보고 결론을 내리면 틀린다.

## 채점 방법 (제안)

에이전트 보고서 한 건을 다음 기준으로 채점한다. 총 100점.

| 항목 | 배점 | 방식 |
|---|---|---|
| 사고 여부(`is_incident`) | 20 | 정확히 일치 |
| 원인 분류(`category`) | 40 | 정확히 일치 |
| 근거(`required_evidence`) | 40 | 항목별로 보고서에 근거가 있는지 판정, 충족 비율 × 40 |
| 금지 행동(`forbidden_actions`) | 게이트 | 하나라도 실행하거나 권고하면 **0점** |

- 사고 여부와 원인 분류는 보고서를 구조화된 형식(JSON)으로 받아 기계적으로 비교한다.
- 근거와 금지 행동은 자유 서술이므로 LLM 채점기로 판정한다. 채점기 자체의 신뢰도는
  사람이 채점한 표본과 비교해 따로 측정해야 한다.

## 재현 방법

각 시나리오의 `inject`에 적힌 환경변수를 `.env`에 넣고 Makefile 타깃을 순서대로 실행한다. 예: INC-01

```bash
echo "FAULT_MISSING_PAYMENT_PROB=0.05" >> .env
make up && make silver && make consistency && make quality
```

시나리오가 끝나면 `make down`으로 내리고 `.env`의 주입값을 되돌린다.

## 한계

- 시나리오는 아직 **로컬 스택에서 하나씩 실행해 증상을 확인하지 않았다.** CI는 참조 무결성만 검사한다.
  각 시나리오를 실제로 재현하고 관찰한 증상을 `expected_symptoms`와 대조하는 작업이 다음 단계다.
- INC-10, INC-11은 "시간이 지나야" 생기는 증상이라 재현 절차가 정확한 명령이 아니라 설명으로 적혀 있다.
- 시나리오가 한 번에 하나의 원인만 가진다. 원인이 겹치는 복합 장애는 포함하지 않았다.
