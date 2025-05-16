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

* 복합 쿼리 기반 구조 → 성능 저하 및 응답 지연
* 수천 명 동시 발급 요청 → 경합 증가
* 확장성 부족 → 이벤트 실패 위험 증가

이에 따라, **고속 처리**와 **유연한 구조**를 지원하는 **Redis 기반 아키텍처** 도입을 추진합니다.

### 3.2 Redis 기반 설계 개요

Redis는 인메모리 기반으로 빠른 응답이 가능하고 다양한 자료구조를 지원하여 선착순 처리에 적합합니다.

#### Key 전략 및 자료형

* `STRING`: 발급 가능 여부 확인

  * `coupon:issuable:{couponId}`
* `ZSET`: 요청 사용자 목록 저장 (요청 시각 기준 정렬)

  * `coupon:request:{couponId}` → member: userId, score: currentTimeMillis

### 3.3 주요 처리 흐름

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
@Scheduled(cron = "*/1 * * * * *")
public void issueCouponApplicantFromRedis();
```

* 발급 가능 쿠폰 수량, 만료일 DB 조회
* Redis ZSET의 요청자 리스트 조회
* 실제 발급 처리 및 DB 저장

#### (5) 매일 1:00 만료 쿠폰 정리

```java
@Scheduled(cron = "0 0 1 * * *")
public void deleteExpiredCouponKey();
```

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

* **동시성 향상**: 수천 건의 요청 처리 가능
* **DB 부하 감소**: 요청 처리 분산
* **확장성 및 실시간성 확보**: 안정적 이벤트 대응

Redis는 중장기적으로 이벤트 기반 구조 고도화, 분산 처리 확장, 비동기 처리 구조 전환의 기반이 될 수 있습니다.

## 부록: 쿠폰 발급 로직 개요

### Redis 발급 처리

```text
SET coupon:{couponId}:count 100
SADD coupon:{couponId}:issuedUsers {userId} // 중복 여부 확인
DECR coupon:{couponId}:count // 수량 차감
```

### DB 반영 전략

* 수량 0일 때 DB에 발급 대상 일괄 저장 OR
* @Scheduled 등으로 주기적 DB 저장 처리

### TTL 전략

* TTL 미사용
* 일배치를 통해 coupon:{couponId}\:count <= 0 인 키 삭제

### 원자성 보장

* Lua 스크립트를 사용해 원자성 확보 가능
* 기존 분산락으로도 보장 가능하나 처리 복잡도 고려 필요
