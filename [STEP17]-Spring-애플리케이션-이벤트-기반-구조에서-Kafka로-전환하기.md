# [STEP17] Spring 애플리케이션 이벤트 기반 구조에서 Kafka로 전환하기

지난 8주차 과정에서는 결제 처리 로직에서 부가 기능에 해당하는 **데이터플랫폼 전송 로직**을 분리하기 위해 Spring의 **애플리케이션 이벤트(ApplicationEventPublisher)** 기능을 도입했습니다.

기존에는 결제 생성, 포인트 차감, 외부 연동 등 다양한 처리가 **하나의 트랜잭션에 묶여있는 구조**였습니다.

![스크린샷 2025-05-27 오후 2.40.27.png](Kafka%20%E1%84%83%E1%85%A9%E1%84%8B%E1%85%B5%E1%86%B8%E1%84%80%E1%85%B5%20(1)%20%E2%80%93%20Spring%20%E1%84%8B%E1%85%A2%E1%84%91%E1%85%B3%E1%86%AF%E1%84%85%E1%85%B5%E1%84%8F%E1%85%A6%E1%84%8B%E1%85%B5%E1%84%89%E1%85%A7%E1%86%AB%20%E1%84%8B%E1%85%B5%E1%84%87%E1%85%A6%E1%86%AB%E1%84%90%E1%85%B3%202008fb1f6fe480858389d8ee0ce53203/%E1%84%89%E1%85%B3%E1%84%8F%E1%85%B3%E1%84%85%E1%85%B5%E1%86%AB%E1%84%89%E1%85%A3%E1%86%BA_2025-05-27_%E1%84%8B%E1%85%A9%E1%84%92%E1%85%AE_2.40.27.png)

## 기존 구조의 한계: 과도한 트랜잭션 책임

기존 결제 처리 로직은 **결제 생성, 포인트 차감, 외부 연동 등 다양한 작업이 하나의 트랜잭션 내에서 처리되는 구조**였습니다.

이처럼 단일 파사드에서 여러 도메인을 호출하게 되면 다음과 같은 문제가 발생합니다:

- 트랜잭션 범위가 커져 **롤백 대상이 과도하게 확장**됨
- 핵심 로직 외의 부가 기능까지 포함되어 **코드의 응집도 저하**
- 비즈니스 로직의 **테스트 및 유지보수 어려움**

이러한 문제를 해결하기 위해 결제 완료 시점에 **ApplicationEvent를 발행하고**, 이후 작업은 **별도의 리스너에서 처리**하는 구조로 변경했습니다.

## 이벤트 기반 구조로의 전환

ApplicationEvent 기반 구조는 다음과 같은 장점을 제공합니다:

- 결제 도메인은 **핵심 비즈니스 로직과 이벤트 발행**에 집중
- 부가 기능(예: 외부 연동)은 이벤트 리스너에서 **비동기적으로 처리**
- 트랜잭션과 책임 범위의 명확한 분리로 **응집도 향상**

## 그러나, Spring Event에는 치명적인 제약이 존재합니다

### 1. JVM 내에서만 동작

Spring의 ApplicationEvent는 동일 JVM 내에서만 유효합니다. 즉, **마이크로서비스처럼 물리적으로 분리된 시스템 간 이벤트 전파는 불가능**합니다.

### 2. 휘발성 메시지

ApplicationEvent는 **메모리에만 존재**하며, 애플리케이션 재시작 시 유실됩니다. 재처리나 내결함성(Fault Tolerance)을 고려하지 않는 구조입니다.

---

## Kafka 도입: 이벤트 전파의 신뢰성 확보

이러한 제약을 극복하기 위해 우리는 Kafka를 도입했습니다. Kafka는 **분산 환경에서의 안정적인 메시지 전달을 위한 대표적인 메시지 브로커**입니다.

![스크린샷 2025-05-27 오후 2.52.33.png](Kafka%20%E1%84%83%E1%85%A9%E1%84%8B%E1%85%B5%E1%86%B8%E1%84%80%E1%85%B5%20(1)%20%E2%80%93%20Spring%20%E1%84%8B%E1%85%A2%E1%84%91%E1%85%B3%E1%86%AF%E1%84%85%E1%85%B5%E1%84%8F%E1%85%A6%E1%84%8B%E1%85%B5%E1%84%89%E1%85%A7%E1%86%AB%20%E1%84%8B%E1%85%B5%E1%84%87%E1%85%A6%E1%86%AB%E1%84%90%E1%85%B3%202008fb1f6fe480858389d8ee0ce53203/%E1%84%89%E1%85%B3%E1%84%8F%E1%85%B3%E1%84%85%E1%85%B5%E1%86%AB%E1%84%89%E1%85%A3%E1%86%BA_2025-05-27_%E1%84%8B%E1%85%A9%E1%84%92%E1%85%AE_2.52.33.png)

Kafka의 장점은 다음과 같습니다:

- **서비스 간 물리적 분리를 넘은 메시지 전파**
- **메시지 내구성 보장 (Durability)**
- **비동기 & 대용량 처리 최적화**

### Kafka 구성요소 간단 요약

| 구성요소 | 설명 |
| --- | --- |
| **Producer** | 메시지를 Kafka로 전송하는 클라이언트 |
| **Broker** | Kafka 서버, 메시지 저장 및 전파 담당 |
| **Topic** | 메시지를 구분짓는 논리적 채널 |
| **Partition** | Topic을 나눈 단위, 병렬 처리 가능 |
| **Consumer** | 메시지를 수신해 처리하는 클라이언트 |
| **Offset** | 메시지의 고유 위치, 중복 방지 및 순서 보장 |

---

## Spring ApplicationEvent 기반 구조 예시

```java
@Component
public class SpringPaymentEventListener {

    private final PaymentDataSender paymentDataSender;

    public SpringPaymentEventListener(PaymentDataSender paymentDataSender) {
        this.paymentDataSender = paymentDataSender;
    }

    @Async
    @Order(2)
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void handlePaymentCompleteEvent(PaymentCompleteEvent event) {
        paymentDataSender.sendWithRetry(event);
    }
}
```

Spring에서는 `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)` 를 통해 트랜잭션이 정상 커밋된 이후에 이벤트를 발행하도록 보장할 수 있었습니다. 내부적으로는 다음과 같이 동작합니다:

```java
TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
    @Override
    public void afterCommit() {
        dataPlatformPort.send(event);
    }
});
```

---

## Kafka 도입 후 구조 설계

Kafka는 Spring 트랜잭션과 별도로 동작하는 인프라(`TransactionalEventListener` 이 적용되지 않음)이기 때문에, 트랜잭션이 롤백되어도 **이벤트는 이미 발행되었을 수 있습니다.** 

이미 발행된 이벤트에 대해서 Consumer가 이미 메세지를 읽어 부가 로직 처리가 완료되었다면 데이터의 정합성 문제가 발생합니다.

이 문제를 해결하기 위해 Kafka 발행 로직은 **트랜잭션 커밋 이후 실행되도록 Spring의 이벤트 리스너를 활용**합니다.

### 트랜잭션 이후 Kafka 이벤트 발행 구조

```java
```java
//SpringPaymentEventListener: 트랜잭션 완료 이후 실행을 보장해주는 역할 수행
@Component
public class SpringPaymentEventListener {

    private final PaymentEventPublisher paymentEventPublisher;

    public SpringPaymentEventListener(PaymentEventPublisher paymentEventPublisher) {
        this.paymentEventPublisher = paymentEventPublisher;
    }

    @Async
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void handlePaymentCompleteEvent(PaymentCompleteEvent event) {
        paymentEventPublisher.complete(event);
    }
}

//KafkaPaymentEventPublisher: 결제 완료 이벤트 메세지 발행의 역할 수행
@Component
public class KafkaPaymentEventPublisher implements PaymentEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaPaymentEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void complete(PaymentCompleteEvent event) {
        kafkaTemplate.send(KafkaTopics.PAYMENT_COMPLETE_TOPIC, event);
    }
}

```

이 구조에서는 Spring의 `AFTER_COMMIT` 이벤트 리스너가 Kafka 이벤트 발행 시점을 보장해주고, 실제 발행은 `KafkaPaymentEventPublisher` 가 수행합니다.

만약 `KafkaPaymentEventPublisher` 가 이벤트를 정상적으로 발행했다면 Topic을 구독하고있는 Consumer가 발행된 메세지를 소비하여 부가 로직을 수행하게됩니다.

**발행된 이벤트 메세지에 대한 Consumer**

```java
@Component
public class KafkaPaymentEventConsumer {

    private final PaymentDataSender paymentDataSender;

    public KafkaPaymentEventConsumer(PaymentDataSender paymentDataSender) {
        this.paymentDataSender = paymentDataSender;
    }

    @KafkaListener(
            topics = KafkaTopics.PAYMENT_COMPLETE_TOPIC,
            groupId = KafkaConsumerGroups.PAYMENT_COMPLETE_GROUP)
    public void listen(PaymentCompleteEvent event) {
        paymentDataSender.sendWithRetry(event);
    }
}
```

---

# Kafka 메시지 발행과 소비에서 발생할 수 있는 실패 상황과 대응 전략

이벤트 기반 시스템에서 Kafka는 핵심 메시징 인프라로 자리 잡았습니다. 하지만 Kafka를 도입했다고 해서 곧바로 신뢰할 수 있는 메시징 시스템이 보장되는 것은 아닙니다. 특히 **이벤트 발행 및 처리 과정에서 발생할 수 있는 다양한 실패 케이스**를 제대로 다루지 않으면, 시스템은 쉽게 불안정해지고 데이터 불일치로 이어질 수 있습니다.

이번 글에서는 Kafka를 사용할 때 주의해야 할 **실패 시나리오**와 이에 대한 **대표적인 대응 전략**인 **Transactional Outbox Pattern**, **Dead Letter Queue(DLQ)**, **Retry 처리** 등을 정리해보겠습니다.

## Kafka에서 발생할 수 있는 실패 시나리오

Kafka 기반 시스템에서 흔히 발생할 수 있는 실패 상황은 아래와 같습니다:

1. **Kafka 메시지 발행 실패**
    
    Kafka 브로커가 일시적으로 다운되었거나 네트워크 문제가 발생해 메시지를 전송하지 못하는 경우입니다.
    
2. **Kafka 메시지 중복 발행**
    
    발행 도중 예외가 발생해 재시도하면서 동일한 메시지가 여러 번 Kafka에 전달될 수 있습니다.
    
3. **Consumer 측 역직렬화 실패**
    
    메시지 포맷 변경, 누락된 클래스 등의 이유로 Kafka Consumer가 메시지를 역직렬화하지 못하는 경우입니다.
    
4. **Consumer 비즈니스 로직 처리 실패**
    
    외부 API 호출 실패, DB 제약 조건 위반 등으로 메시지를 처리하지 못하고 예외가 발생하는 경우입니다.
    
5. **오프셋 커밋 실패 또는 중복 커밋**
    
    메시지 처리는 성공했지만 오프셋 커밋 실패로 인해 동일 메시지가 다시 처리되거나, 중복 커밋으로 메시지가 유실될 수 있습니다.
    
6. 핵심 로직은 성공적으로 수행 되었으나 카프카 이벤트 발행에 실패한 경우
    1. Producer ↔ Broker 연결 실패
    2. 데이터 전송 실패
    3. 리트라이 실패
7. 동일한 이벤트가 중복으로 발행된 경우
8. Consumer에서 메세지 처리에 실패한 경우

---

## 대응 전략 1: Transactional Outbox Pattern

Kafka 메시지 발행에서 가장 심각한 문제는 **DB에는 성공적으로 저장되었지만, Kafka 이벤트 발행에는 실패**하는 상황입니다. 이 경우 시스템의 상태와 외부 시스템의 상태가 불일치하게 되어 심각한 장애로 이어질 수 있습니다.

이러한 문제를 해결하는 대표적인 방법이 바로 **Transactional Outbox Pattern**입니다.

### 어떻게 동작할까?

1. **도메인 로직 처리 시**, Kafka로 보낼 메시지를 직접 발행하는 대신, **Outbox 테이블**에 기록합니다. 이 과정은 비즈니스 로직과 함께 하나의 DB 트랜잭션으로 처리됩니다.
2. 트랜잭션이 성공적으로 커밋된 이후, **별도의 프로세스(Scheduler 또는 Polling Worker)**가 Outbox 테이블을 읽어 Kafka로 메시지를 발행합니다.
3. Kafka 발행이 성공하면 해당 메시지는 Outbox 테이블에서 삭제하거나 처리 완료 상태로 갱신됩니다.

이 방식은 **Kafka 발행이 실패하더라도 이벤트는 DB에 남아 있어 추후 재처리가 가능**하며, 무엇보다 **DB와 Kafka 간의 원자성**을 확보할 수 있다는 점에서 매우 신뢰할 수 있는 구조입니다.

실제 발행된 메세지에 대해 Cosumer가 정상적으로 동작하는지의 여부는 Self Consuming과 같은 방식을 사용하여 추가적으로 검증도 가능합니다.

---

## 대응 전략 2: Dead Letter Queue (DLQ)

Kafka 메시지를 소비하는 과정에서 발생하는 오류(예: 역직렬화 실패, 외부 API 실패 등)에 대비하기 위한 전략이 **Dead Letter Queue(DLQ)**입니다.

DLQ는 메시지 처리가 반복적으로 실패했을 때 해당 메시지를 보존하는 **별도의 Kafka Topic**입니다. 메시지를 즉시 폐기하는 대신 DLQ에 저장함으로써, 운영자가 실패 메시지를 분석하고 별도로 재처리할 수 있도록 합니다.

Spring Kafka에서는 `DefaultErrorHandler`를 사용해 **지정된 횟수만큼 재시도 후 DLQ로 메시지를 이동**시키는 설정이 가능합니다. 예를 들어, 3번까지 재시도하고 여전히 실패하면 `order.complete.DLQ`로 메시지를 전송하는 식입니다.

DLQ는 특히 **영구적인 처리 불가능 메시지(예: 포맷 오류, 삭제된 상품 ID 등)**에 유용하며, 서비스 장애 확산을 방지하는 역할도 수행합니다.

---

## 대응 전략 3: Retry 처리

Kafka 발행이나 소비 중 일시적인 네트워크 오류, 외부 API 오류 등이 발생할 수 있습니다. 이런 경우에는 **Retry**를 통해 복구할 수 있습니다.

Kafka Producer는 `retries`, `retry.backoff.ms` 등의 설정을 통해 전송 실패에 대한 자동 재시도 설정이 가능하며,

Spring에서는 `RetryTemplate`이나 `DefaultErrorHandler`를 이용해 **명시적인 재시도 정책**을 적용할 수 있습니다.

Retry는 "회복 가능한 오류"에 매우 효과적이지만, 무제한 재시도는 오히려 시스템 자원을 낭비하거나 장애를 확산시킬 수 있으므로, **횟수 제한 및 지수적 Backoff**와 함께 설계하는 것이 바람직합니다.

---

## PaymentEventConsumer에 Dead Letter Queue (DLQ) + Retry 처리

기존의 Consumer.listen()에는 이전주차에서 구현하였던 RetryExecutor를 활용한 실패시 일정 횟수 재시도가 처리되어있습니다. 만약 최종적으로 재시도에 실패하였을 경우 발행되었던 처리중이었던 메세지에 대한 실패 이력을 저장해야합니다. 

만약 Consumer의 수가 많지 않고 로직의 오류 발생률이 높지 않다면 개발자가 직접 DLQ의 내용을 확인하여 실패한 이벤트에 대한 처리를 진행해 줄 수 있으며, 직접적인 처리가 어려운 경우 **Scheduler 또는 Polling Worker**등을 활용하여 처리하는 방식도 고려할 수 있습니다.

**DLQ가 추가된 Consumer.listen()**

```java
@KafkaListener(
          topics = KafkaTopics.PAYMENT_COMPLETED_TOPIC,
          groupId = KafkaConsumerGroups.PAYMENT_COMPLETE_GROUP)
public void listen(PaymentCompletedEvent event) {
    try {
        paymentDataSender.sendWithRetry(event);
    }catch (Exception e){
        // DLQ 전송
        kafkaTemplate.send(KafkaTopics.PAYMENT_COMPLETED_DLQ, event);
        logger.error("Failed to process payment event. Sent to DLQ. Event: {}, Error: {}", event, e.getMessage(), e);
    }
}
```

## 마무리: 이벤트 기반 아키텍처의 다음 단계

ApplicationEvent에서 Kafka로의 전환은 단순한 기술 교체가 아닌 **아키텍처의 방향성을 결정짓는 선택**입니다.

- Spring Event는 JVM 단일 서비스 내에서 효과적이며 빠르게 구현 가능하지만,
- Kafka는 **다중 서비스 간 신뢰성 있는 이벤트 전파**를 보장합니다.

이벤트 기반 구조로의 전환은 도메인의 책임을 분리하고, 유연한 확장을 위한 필수적인 기반이 됩니다. 하지만 메시지 유실, 중복, 재처리 등의 문제를 고려하여 **Outbox, DLQ, Retry 정책 등 보완 전략을 함께 설계**해야만 실서비스에서도 안전하게 운영할 수 있습니다.

---