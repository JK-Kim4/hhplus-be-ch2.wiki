# 선착순 쿠폰 발급 기능 Redis 기반 전환 보고서

## 1. 도입 목적

이커머스 플랫폼에서 운영 중인 **선착순 쿠폰 발급 기능**은 현재 관계형 데이터베이스(RDB)를 기반으로 동작하고 있습니다. 그러나 프로모션 또는 이벤트 시점에서 사용자 트래픽이 급증하면 다음과 같은 문제가 발생합니다:

* **동시 요청 증가에 따른 DB 병목 현상**
* **트랜잭션 충돌 및 락 대기 시간 증가**

이를 해결하고, 안정적이며 확장 가능한 시스템 구현을 위해 **Redis 기반 아키텍처**로 전환을 제안합니다.

## 2. 문제 상황

현재 선착순 쿠폰 발급 기능은 RDB 트랜잭션 기반 처리이며, Redis 분산락과 DB 비관적 락을 조합하여 동시 요청에 대응하고 있습니다.

하지만 트래픽이 집중되는 상황에서는 다음과 같은 한계가 드러납니다:

### 2.1 데이터베이스 병목

* 모든 요청이 DB로 집중되며 CPU 및 I/O 자원이 급격히 소모됨
* 재고 조회, 발급 처리 등 연산이 단일 DB에 집중되어 SPOF 발생 가능

### 2.2 트랜잭션 경합 및 락 대기

* 동일 쿠폰 접근에 따른 Row Lock 발생
* 락 대기 증가 및 데드락 위험 → 응답 지연 및 실패 증가

### 2.3 확장성 및 탄력성 부족

* RDB는 수직 확장 중심으로, 수평 확장에 한계가 있음
* 인스턴스 단일화로 인해 장애 시 전체 서비스 지연 가능성 존재

### 2.4 실시간 처리의 한계

* 트랜잭션 지연 → 실시간 발급 처리에 부적합
* 이벤트 오픈 시 수천 건 이상의 요청을 초단위로 처리하기 어려움

## 3. 기술 분석 및 도입 과정

### 3.1 도입 배경

기존 구조는 다음과 같은 한계가 있습니다:

![asis](https://github.com/JK-Kim4/hhplus-be-ch2/blob/main/docs/step14-asis)


* 수천 명 이상의 사용자가 동시에 발급 요청
* 쿠폰 재고 감소 및 중복 발급 검증 등 조회 로직과 쿠폰 발급 쓰기 로직이 동일 트랜잭션에서 동작
* 성능 저하 및 응답 지연
* 시스템 확장 한계로 인한 이벤트 실패 위험

이에 따라, **고속 처리**와 **유연한 구조**를 지원하는 **Redis 기반 아키텍처** 도입을 추진합니다.

### 3.2 Redis 기반 설계 개요

Redis는 인메모리 기반으로 빠른 응답이 가능하고 다양한 자료구조를 지원하여 선착순 처리에 적합합니다.

#### Key 전략 및 자료형

* `STRING`: 발급 가능 여부 확인

  * `coupon:issuable:{couponId}`
* `ZSET`: 요청 사용자 목록 저장 (요청 시각 기준 정렬)

  * `coupon:request:{couponId}` → member: userId, score: currentTimeMillis

### 3.3 주요 처리 흐름

![tobe](https://github.com/JK-Kim4/hhplus-be-ch2/blob/main/docs/step14-tobe.png)

#### (1) 유효 쿠폰 여부 검증

```java
redisCommonStore.hasKey("coupon:issuable:{couponId}");
```

#### (2) 중복 요청 여부 검증

```java
redisZSetStore.getScore("coupon:request:{couponId}", userId);
```

#### (3) 쿠폰 발급 요청 등록

```java
redisZSetStore.add("coupon:request:{couponId}", userId, currentTimeMillis);
```

#### (4) 1초 간격 스케줄링 처리

```java
//CouponScheduler.java
@Scheduled(cron = "*/1 * * * * *")
public void issueCouponApplicantFromRedis(){couponFacade.issueCouponsFromRedisApplicants();};

//CouponFacade.java
public void issueCouponsFromRedisApplicants(){
    //발급 가능 쿠폰 Id 조회
    CouponInfo.AvailableCouponIds availableCouponIds = couponService.getIssuableCouponIds();

    //발급 가능 쿠폰이 존재하지 않을 경우 탈출
    if(availableCouponIds.getCouponIds().isEmpty()){return;}

    //Redis Member 조회
    for(Long couponId : availableCouponIds.getCouponIds()){
        Integer availableQuantity = couponService.getAvailableQuantityByCouponId(couponId);
        CouponInfo.FetchFromRedis fetchFromRedis = redisCouponService.fetchApplicantsFromRedis(CouponCommand.FetchFromRedis.of(couponId, availableQuantity));

    couponService.issueCouponsToApplicants(couponId, fetchFromRedis.getApplicants());
  }
}

```

1. **(RDB)** 잔여 쿠폰 수량(int)과 쿠폰 만료일(LocalDate)을 확인하여 현재 시점에서 발급 가능한 쿠폰의 목록을 조회합니다.
2. **(Redis)** 쿠폰 고유 번호에 해당하는 `coupon:request` 등록 member 목록을 쿠폰 잔여 수량 만큼 조회
    1. member 조회 시점에서 ZSET의 값은 score기준 오름차순 정렬하여 발급 요청자의 순서를 보장함
3. **(RDB)** 발급 쿠폰 생성 및 DB 영속화(실제 발급 처리)

#### (5) 매일 1:00 만료 쿠폰 정리

```java
//CouponScheduler.java
@Scheduled(cron = "0 0 1 * * *")
public void deleteExpiredCouponKey(){couponFacade.deleteExpiredRedisCouponKeys();}

//CouponFacade.java
public void deleteExpiredRedisCouponKeys(){
     CouponInfo.ExpiredCouponIds expiredCouponIds = couponService.getExpiredCouponIds();
     for(Long couponId : expiredCouponIds.getCouponIds()){
        redisCouponService.deleteRedisCouponKey(CouponCommand.DeleteKey.of(couponId));
    }
}
```
1. **(RDB)** 발급 불가능(만료된) 쿠폰의 목록을 조회합니다.
2. **(Redis)** 조회된 쿠폰의 고유번호에 해당하는 선착순 쿠폰 Key를 삭제합니다.

## 4. 한계점 및 보완 계획

### 4.1 Redis의 비영속성

* 인메모리 저장소 특성상 장애 발생 시 데이터 유실 가능
* 보완책: Redis Cluster 구성, Key 백업 전략, 이벤트 발행 후 RDB 영속화 구조 도입

### 4.2 스케줄러 기반 처리 한계

* 실시간성 부족 (사용자 응답 지연)
* 보완책: Polling/WebSocket 기반 발급 결과 확인
* 모든 쿠폰을 조회하는 비효율적 구조

  * 보완책: 발급/만료 쿠폰 메타정보를 Redis Map으로 관리

## 5. 결론

Redis 기반 아키텍처 도입은 선착순 쿠폰 발급 처리의 병목 문제를 해결하고, 시스템의 실시간성과 확장성을 대폭 향상시킬 수 있는 방안입니다.   
대규모 이벤트 트래픽을 효과적으로 수용하며, 기존 RDB 방식보다 빠른 응답을 제공할 수 있습니다. 특히, 요청 분산 및 중복 검증을 Redis에 위임함으로써 전체 시스템의 안정성이 높아집니다.  
**다만** Redis의 비영속성과 스케줄러 기반 처리의 한계를 고려하여 보완 전략을 병행해야 합니다. 이를 통해 단기적인 성능 개선은 물론, 중장기적인 이벤트 기반 구조 고도화의 기반을 마련할 수 있습니다.
