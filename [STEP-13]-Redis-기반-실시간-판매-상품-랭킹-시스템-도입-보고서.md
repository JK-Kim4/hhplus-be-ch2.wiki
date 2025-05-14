# Redis 기반 실시간 판매 상품 랭킹 시스템 도입 보고서

## 1. 도입 목적

이커머스 플랫폼에서 실시간 판매 데이터를 기반으로 한 상품 랭킹 기능은 사용자 경험 향상, 빠른 의사결정, 마케팅 전략 수립 등에 있어 핵심적인 역할을 합니다. 본 문서는 실시간성, 확장성, 성능을 동시에 확보하기 위한 대안으로 Redis를 도입하고, 이를 활용한 실시간 판매 랭킹 시스템의 설계 및 기대효과를 기술합니다.

## 2. Redis 도입 배경

### 2.1 빠른 응답 속도

* RDB는 디스크 I/O 기반 구조로 인해 고트래픽 환경에서 응답 지연이 발생할 수 있습니다.
* Redis는 메모리 기반 저장소로, 마이크로초(us) 단위의 빠른 응답을 제공하며, 실시간 처리가 요구되는 랭킹, 카운팅 등에 적합합니다.

### 2.2 부하 분산 및 DB 병목 완화

* 잦은 조회 요청으로 인한 DB 부하는 성능 저하로 이어질 수 있으며, 확장에도 한계가 존재합니다.
* Redis를 통해 빈번한 조회 요청을 캐싱함으로써 DB 부하를 효과적으로 분산할 수 있습니다.

### 2.3 다양한 자료형 지원

* Redis는 Sorted Set, Hash, Set 등 다양한 자료형을 지원합니다.
* 특히 Sorted Set은 판매량(score)을 기준으로 자동 정렬이 가능하여 랭킹 구현에 매우 유리합니다.

### 2.4 확장성 및 장애 대응 용이성

* Redis는 클러스터링 및 Sentinel을 통한 확장성과 고가용성 구성이 가능합니다.

## 3. 문제점 분석

### 3.1 실시간성 부족

* 기존 통계 테이블은 일배치 처리 방식으로, 하루 한 번만 데이터가 영속화됩니다.
* 이에 따라 당일 판매 정보는 실시간으로 제공되지 않으며, 시의성 있는 피드백이 불가능합니다.

### 3.2 DB 성능 저하

* 실시간 판매 랭킹 조회 시 Order, OrderItem, Payment 등 복수 테이블을 조인하는 구조는 성능 저하를 초래할 수 있습니다.

## 4. Redis 기반 설계 방안

### 4.1 실시간 집계 Key 설계 및 데이터 적재

  
![누계 시점 ](https://www.notion.so/image/attachment%3A692ea6f5-5028-4a5d-b85f-6746046544cc%3A%E1%84%89%E1%85%B3%E1%84%8F%E1%85%B3%E1%84%85%E1%85%B5%E1%86%AB%E1%84%89%E1%85%A3%E1%86%BA_2025-05-15_%E1%84%8B%E1%85%A9%E1%84%8C%E1%85%A5%E1%86%AB_1.55.41.png?table=block&id=1f38fb1f-6fe4-802f-8d62-f51e767e7fd5&spaceId=ed336b09-cc6c-4528-9ffa-afe47475df4f&width=2000&userId=2c90e172-c2e4-4562-a50a-e3a3f7ac14da&cache=v2)


* 실시간 판매량을 집계하기 위한 Key 형식:
  `products:dailySalesReport:{yyyyMMdd}`
* Redis Sorted Set을 사용하여 `productId`를 member로, `판매 수량`을 score로 저장
* 데이터 적재 시점은 결제 트랜잭션 종료 이후로 제한 (rollback 방지)



```java
@AfterReturning(pointcut = "@annotation(TrackSales)")
public void trackSales(JoinPoint joinPoint) {
    PaymentCriteria.Pay pay = extractRequiredPaymentCriteria(joinPoint);
    TransactionSynchronizer.runAfterCommit(() -> {
        salesStatProcessor.dailySalesReportProcess(
            pay.getOrderId(),
            SalesStatProcessor.getDailySalesReportKey(LocalDate.now())
        );
    });
}
```

### 4.2 실시간 랭킹 조회 및 캐시 전략

* ZREVRANGE 명령어를 사용하여 판매량 기준 내림차순 정렬된 상품 ID 추출
* 상품 정보를 DB에서 조회 후 캐싱 (TTL: 30분)
* 판매 데이터 미존재 시, 최근 3일 랭킹 정보 기반 대체

![TTL](https://www.notion.so/image/attachment%3A6de33e10-991c-43bd-9691-c7b72945441d%3A%E1%84%89%E1%85%B3%E1%84%8F%E1%85%B3%E1%84%85%E1%85%B5%E1%86%AB%E1%84%89%E1%85%A3%E1%86%BA_2025-05-15_%E1%84%8B%E1%85%A9%E1%84%8C%E1%85%A5%E1%86%AB_2.27.21.png?table=block&id=1f38fb1f-6fe4-808e-95b1-ea936ef69efe&spaceId=ed336b09-cc6c-4528-9ffa-afe47475df4f&width=2000&userId=2c90e172-c2e4-4562-a50a-e3a3f7ac14da&cache=v2)

```java
private ProductInfo.Ranks fetchRankFromRedis(String key) {
    List<TypedScore<String>> scores = redisSalesStatStoreAdapter.reverseRangeWithScoresTopN(key, 0, 2);
    if (scores.isEmpty()) return findRankWithLimit();

    List<Long> ids = extractProductIds(scores);
    List<Product> products = productRepository.findByIdIn(ids);
    productIdsValidation(ids, products);
    return ProductInfo.Ranks.of(scores, products, LocalDate.now());
}
```

### 4.3 영속화 및 TTL 관리 전략

* 매일 00:10에 전일 데이터 RDB로 영속화
* TTL 25시간 설정 (자정 이후 데이터 누락 방지)
* 최초 결제 시점에 Key 생성 및 TTL 부여

## 5. 개선 사항 및 고려 요소

### 5.1 단일 인스턴스 구성에 따른 장애 대응

* 현재 Redis가 단일 인스턴스로 구성되어 있음
* Redis Sentinel 또는 Cluster 기반 고가용성 구성 필요

### 5.2 데이터 다양성 부족

* 판매 상품 수가 적을 경우 집계 정확도 및 랭킹 변동성 낮음
* 장바구니 수, 좋아요 수 등 부가 지표를 랭킹 가중치로 고려 가능

### 5.3 동일 판매량 상품 처리 기준 부재

* 동일 판매량 시 정렬 기준 미비
* 등록일, 누적 판매량 등 추가 기준 도입 필요

## 6. 결론

* Redis의 Sorted Set을 활용하여 실시간 판매 집계를 간단하고 빠르게 구현할 수 있음
* RDB 기반 서비스의 실시간성 한계를 보완하고, 대규모 트래픽에서도 안정적인 성능을 확보 가능
* 실시간 데이터 기반 운영과 마케팅 전략 고도화를 위한 핵심 인프라로 Redis의 도입은 높은 효과를 기대할 수 있음
