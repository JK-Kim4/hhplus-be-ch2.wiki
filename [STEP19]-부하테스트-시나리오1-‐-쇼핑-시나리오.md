# 부하테스트 시나리오1 - 쇼핑 시나리오

> DAU 5,000(MAU 1,500,000)을 기준으로 이커머스 서비스에서 일반적으로 수행되는 일련의
`상품 목록 조회 → 주문 생성 → 결제 처리` 과정을 하나의 시나리오로 작성하여 요청에 대한 처리 능력 및 안정성을 검증하고자 테스트를 진행하였습니다.
> 

---

## 1. 요약 (Executive Summary)

- **테스트 목적**: 쇼핑 과정 전 구간의 동시 접속 300 VU 처리 능력 및 안정성 검증
- **주요 시나리오**: 상품 목록 조회(95 %) → 주문 생성(약 4 %) → 결제(주문 성공 건 대상)
- **핵심 지표 결과**:
    - *p95 응답시간*: **13 ms** (목표 ≤ 250 ms) – ✅ **Pass**
    - *오류율*: **0 %** (목표 < 1 %) – ✅ **Pass**
- **결론**: 현재 스테이징 환경 기준으로 목표 임계값 대비 여유가 크며, 300 VU 부하에서도 안정적인 처리 성능을 확인했습니다. 단, 실제 운영 트래픽·네트워크 특성과 모니터링 지표(리소스 사용률)는 별도 확인이 필요합니다.

---

## 2. 테스트 목표 및 범위

| 항목 | 내용 |
| --- | --- |
| **측정 목표** | 주문/결제 전체 플로우 p95 ≤ 250 ms, 오류율 < 1 % |
| **부하 모델** | 최대 300 VU (동접 사용자), 5 분 내 램프업 후 3 분 steady |
| **비교 대상** | 캐시·DB 튜닝 전후 **비교 없음** (Baseline 측정) |

---

## 3. 테스트 환경

- **애플리케이션 서버**: Spring Boot 3.2 (JDK 17) on Docker / Mac M4 air 16 GB (로컬)
- **DB / 캐시**: MySQL 8.0, Redis 7.2 (Docker compose)
- **테스트 툴**: k6 (CLI) + InfluxDB + Grafana (시각화)
- **네트워크**: Docker 브리지 네트워크 (localhost ↔ container)

> 주의: 로컬 환경의 CPU/메모리 사용률은 컨테이너 제한을 두지 않아 운영과 다를 수 있음.
> 
- 테스트 스크립트 보기
    
    ```jsx
    import http from 'k6/http';
    import { check, sleep } from 'k6';
    import { SharedArray } from 'k6/data';
    import { Counter } from 'k6/metrics';
    
    // 주문 데이터 로드 (파일명 주의: order_create_request.json)
    const orderPayloads = new SharedArray('Order Payloads', () => {
        return JSON.parse(open('./dummy_request/order_create_request.json'));
    });
    
    const BASE_URL = 'http://localhost:8080';  // ✅ 실제 서버 주소로 교체 필요
    const PRODUCT_API = '/api/v1/products';
    const ORDER_API = '/api/v1/orders';
    const PAYMENT_API = '/api/v1/payments';
    
    const LIMIT = 30;
    const MAX_PAGE = 30;  // offset: 0 ~ 29 까지만 사용
    const totalOrders = orderPayloads.length;
    
    const errors = new Counter('errors');  // custom metric 등록
    const orderIndexCounter = new Counter('order_index_usage');
    
    // 주문 데이터 순서대로 소진 (Thread-safe X — 단일 VU 기준에선 충분)
    function getNextOrder() {
        const index = (__VU - 1) * 10000 + __ITER;
        if (index >= totalOrders) {
            return null;
        }
        orderIndexCounter.add(1);
        return orderPayloads[index];
    }
    
    const STEADY_VUS_LOAD = 300;
    
    export let options = {
        stages: [
            { duration: '20s', target: Math.ceil(STEADY_VUS_LOAD * 0.25) },
            { duration: '20s', target: Math.ceil(STEADY_VUS_LOAD * 0.50) },
            { duration: '20s', target: Math.ceil(STEADY_VUS_LOAD * 0.75) },
            { duration: '3m', target: STEADY_VUS_LOAD },
            { duration: '1m',  target: 0 },
        ],
        thresholds: {
            http_req_duration: ['p(95)<250'],
            http_req_failed:   ['rate<0.01'], // 오류률 1% 미만
        }
    };
    
    export default function () {
        // 상품 목록 조회
        const offset = Math.floor(Math.random() * MAX_PAGE) * LIMIT;
        const res = http.get(`${BASE_URL}${PRODUCT_API}?offset=${offset}&limit=${LIMIT}`);
        const isProductSuccess = check(res, { 'product list 200': (r) => r.status === 200 });
    
        if (!isProductSuccess) {
            errors.add(1);
        }
    
        // 구매 전환률 4%
        if (Math.random() < 0.04) {
            const order = getNextOrder();
    
            if (order != null) {
                const resOrder = http.post(`${BASE_URL}${ORDER_API}`, JSON.stringify(order), {
                    headers: { 'Content-Type': 'application/json' }
                });
    
                const isOrderSuccess = check(resOrder, { 'order create 200': (r) => r.status === 200 });
    
                if (!isOrderSuccess) {
                    console.error(`❌ Order Create Failed - Status: ${resOrder.status}, Body: ${resOrder.body}`);
                    errors.add(1);
                    return;
                }
    
                // 주문 생성 성공 시 → 결제 처리 수행
                try {
                    const orderResponse = JSON.parse(resOrder.body);
                    const paymentPayload = {
                        orderId: orderResponse.orderId,
                        userId: order.userId
                    };
    
                    const resPayment = http.post(`${BASE_URL}${PAYMENT_API}`, JSON.stringify(paymentPayload), {
                        headers: { 'Content-Type': 'application/json' }
                    });
    
                    const isPaymentSuccess = check(resPayment, { 'payment 200': (r) => r.status === 200 });
                    if (!isPaymentSuccess) {
                        console.error(`❌ Payment Failed - Status: ${resPayment.status}, Body: ${resPayment.body}, OrderId: ${paymentPayload.orderId}, UserId: ${paymentPayload.userId}}`);
                        errors.add(1);
                    }
                } catch (e) {
                    console.error("Failed to parse order response:", e);
                    errors.add(1);
                }
            }
        }
    
        sleep(1);  // 사용자 대기시간
    }
    
    ```
    

---

## 4. 시나리오 & 워크로드 모델

| 단계 | VU 구간 (단계별) | 지속 시간 |
| --- | --- | --- |
| Ramp‑up 25 % | 0 → 75 VU | 20 s |
| Ramp‑up 50 % | 75 → 150 VU | 20 s |
| Ramp‑up 75 % | 150 → 225 VU | 20 s |
| Steady | 225 → 300 VU | 3 m |
| Ramp‑down | 300 → 0 VU | 1 m |

> 상품 목록 조회 요청 중 실제 구매 전환률 4%로 가정하여 주문 및 결제 처리 수행
> 

---

## 5. 메트릭 & 임계값 (Thresholds)

| 지표 | 임계값 |
| --- | --- |
| `http_req_duration` (p95) | ≤ 250 ms |
| `http_req_failed` (rate) | < 1 % |

---

## 6. 결과 요약 (Test Results Overview)

| 지표 | 목표 | 관측치 | 상태 |
| --- | --- | --- | --- |
| p95 응답시간 | ≤ 250 ms | **13 ms** | ✅ Pass |
| 오류율 | < 1 % | **0 %** | ✅ Pass |
| VU 최대 | 300 VU | 300 VU | – |
| 최대 p95 응답시간  |  | 184 ms |  |

![스크린샷 2025-06-04 오후 4.11.07.png](%E1%84%87%E1%85%AE%E1%84%92%E1%85%A1%E1%84%90%E1%85%A6%E1%84%89%E1%85%B3%E1%84%90%E1%85%B3%20%E1%84%89%E1%85%B5%E1%84%82%E1%85%A1%E1%84%85%E1%85%B5%E1%84%8B%E1%85%A91%20-%20%E1%84%89%E1%85%AD%E1%84%91%E1%85%B5%E1%86%BC%20%E1%84%89%E1%85%B5%E1%84%82%E1%85%A1%E1%84%85%E1%85%B5%E1%84%8B%E1%85%A9%202088fb1f6fe480b2a942f2ed2222839f/%E1%84%89%E1%85%B3%E1%84%8F%E1%85%B3%E1%84%85%E1%85%B5%E1%86%AB%E1%84%89%E1%85%A3%E1%86%BA_2025-06-04_%E1%84%8B%E1%85%A9%E1%84%92%E1%85%AE_4.11.07.png)

> 전체 요청 91 920 건(상품 87 843 / 주문 3 511 / 결제 3 433) 중 실패 0건, 비정상 로그 0건.
> 

---

## 7. 상세 결과 & 분석

### 7.1 응답시간 분포

- p95 13.79ms(p90 10.59ms)로 목표했던 수치인 250ms보다 빠른 응답 결과를 확인
    - 실제 응답 결과에 따라 목표값 재 설정 필요
- 히트맵 분석 시 램프‑업·다운 시점에도 스파이크 없음.

### 7.3 오류 및 예외

- 테스트 기간 동안 `http_req_failed` 0 건.
- 서버 로그에도 5xx / 4xx 공통 오류 미발견.

---

## 8. 리스크 & 한계 (Limitations)

- 테스트 데이터(주문 JSON)와 사용자 플로우가 실제 고객 행동을 1:1로 반영하지 못함.
- MacOS 로컬 도커 실행 환경 → CPU Throttling, 파일시스템 I/O 특성이 운영과 상이.
    - 실제 운영 환경과 같지 않은 구성으로 진행된 테스트기 때문에 결과 지표는 단순 참고용으로 사용

---