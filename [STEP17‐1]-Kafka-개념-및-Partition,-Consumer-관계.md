# [STEP17‐1] Kafka 개념 및 Partition, Consumer 관계

---

## 1. Kafka란?

Kafka는 고성능의 분산 메시지 큐 시스템으로, 대용량 데이터를 안정적으로 전송하고 처리하는 데 특화된 오픈소스 플랫폼입니다. 본래 LinkedIn에서 개발되었으며 현재는 Apache Software Foundation에서 관리되고 있습니다.

### 📌 핵심 특징

- 높은 처리량 (수십만 TPS)

    ```
    공식 벤치마크 (Linux 기반, 무복제 설정, 단일 Producer 및 Partition 환경 기준)
    최대 처리량: 약 800,000 msg/s
    평균 처리량: 약 50,000 ~ 150,000 msg/s (메시지 크기 1KB 기준)
    ```

- 분산 구조 기반 확장성
- 영속적인 메시지 저장
- Consumer Group 기반의 병렬 처리 구조

---

## 2. Kafka 아키텍처 구성도

> ![Kafka architecture](./images/step17-kafka.png)

---

## 3. 주요 구성 요소

| 구성 요소       | 설명 |
|----------------|------|
| **Topic**     | 메시지를 논리적으로 분류하는 단위 |
| **Partition** | Topic 내 물리적 분할 단위. 순서 보장 및 병렬 처리 가능 |
| **Offset**    | Partition 내 메시지 위치 (0부터 시작하는 Index) |
| **Producer**  | Kafka에 메시지를 발행하는 주체 |
| **Consumer**  | Kafka에서 메시지를 수신하는 주체 |
| **Consumer Group** | 여러 Consumer를 하나의 그룹으로 묶어 Partition을 나눠 처리 |
| **Broker**    | 메시지를 저장하고 클러스터를 구성하는 Kafka 서버 |

---

## 4. Topic & Partition

- **Topic**: 주문, 결제 등 이벤트 단위로 메시지를 구분
- **Partition**: 메시지를 순서대로 저장하고 병렬 처리를 가능하게 하는 단위

> 🧩 Partition = 병렬성 단위  
> 🧩 성능과 확장성을 고려해 Partition 수는 Consumer 수 이상으로 설계 필요

---

## 5. Offset

- Consumer는 Partition 내 메시지를 Offset 기준으로 읽음
- Offset은 일종의 체크포인트 역할
- Commit 전략에 따라 장애 복구 방식이 달라짐

---

## 6. Producer의 Partition 분배 전략

- 메시지를 어떤 Partition에 보낼지 결정하는 전략:
  - Key 기반 해시 (동일 Key는 동일 Partition)
  - Round-Robin (균등 분배)

> 💡 Key를 지정하면 순서 보장이 가능

---

## 7. Consumer & Consumer Group

- 하나의 Consumer는 하나의 Partition만 읽음
- 병렬 처리를 위해서는 Consumer Group 사용
- 같은 Group 내 Consumer가 Partition을 나눠 처리

> 🎯 확장성과 장애 대응에 핵심 역할

---

## 8. Partition : Consumer 관계별 처리 형태

Kafka에서 가장 중요한 구조적 개념 중 하나는 Partition과 Consumer의 관계입니다.
Partition 하나는 동일 Group 내 하나의 Consumer만 읽을 수 있음을 우선은 이해해야합니다. 
다음은 그 조합에 따른 메시지 처리 방식입니다.

| Partition 수 | Consumer 수 | 처리 구조 설명 |
|--------------|--------------|----------------|
| 3            | 1            | 모든 Partition을 한 Consumer가 순차 처리 |
| 3            | 2            | 한 Consumer가 2개 Partition을 처리 |
| 3            | 3            | 1:1 매칭으로 병렬 처리 최대화 |
| 3            | 4            | 1개 Consumer는 유휴 상태로 대기 |

> 🧠 설계 시 `Partition 수 ≥ Consumer 수` 고려

---

## 9. Case별 메시지 소비 구조

### CASE A. Partition 1, Consumer Group A (1개)

``` sql
Consumer 1 -> P0
```

- 단순 대기열, 순차 처리 중요
- 성능 요구가 낮거나 Kafka 구조에 대한 진입이 처음일 때 사용

---

### CASE B. Partition 2, Consumer Group A (1개)
```sql
Consumer 1 -> P0, P1
```

- Producer는 Round-Robin 방식으로 메시지를 발행하더라도, Consumer는 순서 보장을 하지 않음

예:
``` sql
Producer 발행 순서
P0 = 1 = 3 = 5
P1 = 2 = 4 = 6

Consumer 처리 순서 ❌ 보장되지 않음
1,2,3,4,5...
```

- 순서가 중요하지 않은 경우에 고려
- 단일 파티션 대비 약 1.5~2배 성능 개선

---

### CASE C. Partition 3, Consumer Group B (2개)

```sql
Consumer 1 -> P0, P1
Consumer 2 -> P2
```

- Consumer 확장으로 병렬 처리 가능
- 순서 보장은 어려우므로 사전 필터링/검증 로직 필요

---

### CASE D. Partition 3, Consumer Group C (3개)

```sql
Consumer 1 -> P0
Consumer 2 -> P1
Consumer 3 -> P2
```

- 병렬 처리 최대화
- 메시지 분산 및 장애 복구 복잡도 증가

---

### CASE E. Partition 3, Consumer 4명

- Kafka는 하나의 Partition을 여러 Consumer가 읽지 않음
- Consumer 중 1명은 유휴 상태

---

## 10. 우리 시스템에서는 어떤 구성이 적합할까?

### ✅ 결제 정보 → 데이터 플랫폼 전송

| Partition | Consumer |
|-----------|----------|
| 1         | 1        |
| 2         | 1        |

- 트래픽이 많지 않고, 순서 보장이 필요 없음
- 초기 도입 단계에서 구조 단순화가 중요

---

### ✅ 선착순 쿠폰 발급

| Partition | Consumer |
|-----------|----------|
| 2         | 2        |

- 순차 처리가 중요하지만, 앞단의 Redis에서 유효 쿠폰 발급 사용자에 대한 사전 검증으로 병렬화 가능
- 빠른 응답이 필요한 실시간 요청을 병렬 처리

---

## ✅ 결론

- Kafka의 병렬 처리 효율을 최대화하려면 **Partition과 Consumer 수의 관계 설계**가 핵심
- 순서 보장 여부, 처리량 요구, 장애 대응 등을 고려해 구조 선택
- 초기 구조는 단순하게 시작하되, 서비스 요구사항에 맞춰 점진적 확장이 필요