# 분산 락과 트랜잭션의 경계

분산 락과 `@Transactional`을 함께 쓰면 "락을 언제 풀고, 트랜잭션은 언제 커밋되는가"가 정합성을 좌우합니다. 이 문서는 이 프로젝트에서 그 경계를 확인한 세 가지를 정리합니다.

1. 락 해제가 커밋보다 먼저 일어나면 어떤 일이 생기는지 (실험)
2. 주문 접수 경로의 락 안에서 Kafka 이벤트를 발행하던 문제와 수정
3. 주문 저장 Consumer의 트랜잭션 범위와, 그 밖에 있던 중복 확인을 안으로 옮긴 이유

## 1. 락 해제는 커밋 뒤에 와야 한다

### 지금 구조

DB 재고를 직접 줄이는 비교용 경로는 `RedissonLockFacade.decreaseStock`이 락을 잡고, 그 안에서 `ProductService.decreaseStock`을 부릅니다. 트랜잭션은 서비스에만 있습니다. 서비스 메서드가 끝날 때 프록시가 커밋하고, 그 뒤 파사드가 락을 풉니다. 다음 스레드는 항상 커밋된 재고를 읽습니다.

```mermaid
sequenceDiagram
    participant F as RedissonLockFacade
    participant P as ProductService 프록시
    participant DB as DB
    F->>F: 락 획득
    F->>P: decreaseStock()
    P->>DB: 트랜잭션 시작, 재고 차감
    P->>DB: 커밋
    P-->>F: 반환
    F->>F: 락 해제
```

### 파사드 바깥에 트랜잭션이 있으면

파사드를 `@Transactional` 메서드 안에서 부르면 순서가 바뀝니다. 서비스는 바깥 트랜잭션에 참여할 뿐 커밋하지 않고, 커밋은 바깥 메서드가 끝날 때 일어납니다. 그 사이에 락이 먼저 풀립니다.

```mermaid
sequenceDiagram
    participant O as 바깥 트랜잭션 프록시
    participant F as RedissonLockFacade
    participant DB as DB
    participant B as 다른 스레드
    O->>DB: 트랜잭션 시작
    O->>F: decreaseStock()
    F->>F: 락 획득
    F->>DB: 재고 차감 (바깥 트랜잭션에 참여, 커밋 안 함)
    F->>F: 락 해제
    B->>F: 락 획득
    B->>DB: 재고 읽기 (커밋 전 값)
    F-->>O: 반환
    O->>DB: 커밋
```

### 재현

이 순서를 실제로 만들어 보기 위해, 파사드를 `@Transactional` 빈으로 한 번 더 감싼 **임시 테스트**를 돌렸습니다. 구조를 일부러 잘못 만든 실험이라 저장소에는 남기지 않았습니다.

- 조건: 재고 10, 요청 100개, 스레드 32개, H2. 각 3회 실행
- 실행 A는 지금 코드 그대로, 실행 B는 `Product`의 `@Version`을 잠시 뺀 상태입니다.

| 실행 | 성공 | 재고 부족 실패 | 버전 충돌 실패 | 남은 재고 |
| --- | --- | --- | --- | --- |
| 바깥 트랜잭션 없음 (기존 테스트) | 10 | 90 | 0 | 0 |
| A: 바깥 트랜잭션, `@Version` 있음 | 10 | 85 / 86 / 87 | **5 / 4 / 3** | 0 |
| B: 바깥 트랜잭션, `@Version` 없음 | **14 / 11 / 12** | 86 / 89 / 88 | - | 0 |

- **A의 버전 충돌 3~5건이 락이 지키지 못한 순간입니다.** 락이 제대로 지켰다면 0건이어야 합니다. `@Version`이 겹친 쓰기를 충돌로 막았지만, 막힌 요청은 재고가 남아 있었는데도 실패했습니다.
- **B는 재고 10개로 11~14건이 성공했습니다.** 겹친 두 스레드가 같은 값을 덮어써서 아무 오류 없이 초과 판매가 났습니다. DB 재고는 0이라 재고만 보는 검증으로는 드러나지 않습니다.
- 겹친 건수가 100건 중 몇 건뿐인 것은 락 해제와 커밋 사이의 틈이 짧기 때문입니다. 평소 테스트에서는 잘 보이지 않고 요청이 몰릴 때 드러나는 종류의 문제입니다.

실행 A의 SQL 로그에서 두 스레드가 겹친 장면입니다.

```mermaid
sequenceDiagram
    participant T6 as thread-6
    participant DB as DB (H2)
    participant T5 as thread-5
    T6->>DB: select (재고 10, version 0)
    Note over T6: 락 해제, 아직 커밋 전
    T5->>DB: select (재고 10, version 0)
    T6->>DB: 커밋: update stock=9 where version=0 (1건)
    T5->>DB: 커밋: update stock=9 where version=0 (0건)
    DB-->>T5: 버전 충돌로 실패
```

### 정리

락을 잡는 파사드는 트랜잭션 밖에 두고, 트랜잭션은 그 안에서 부르는 서비스에서 시작해 서비스가 끝날 때 커밋되게 합니다. 지금 코드는 이 구조를 지키고 있습니다. 운영 주문 경로(`decreaseStockAndCreateOrder`)는 락 안에 DB 트랜잭션이 없어 이 문제와는 관계없습니다. 대신 아래 2절의 문제가 있었습니다.

## 2. 주문 접수 경로: 락 안에서 이벤트를 발행하던 문제

### 문제

주문 API가 부르는 `RedissonLockFacade.decreaseStockAndCreateOrder`는 다음 순서로 동작했습니다.

1. `tryLock(10, 1, TimeUnit.SECONDS)`: 최대 10초 기다리고, 얻은 락은 1초 뒤 자동으로 풀림
2. Redis 재고 차감 (`addAndGet`)
3. Kafka로 주문 이벤트 발행
4. 락 해제

`kafkaTemplate.send()`는 비동기지만, 토픽 메타데이터를 아직 모르거나 프로듀서 버퍼가 가득 차면 호출한 스레드가 최대 `max.block.ms`(기본 60초)까지 막힙니다. 그래서 두 가지 문제가 생길 수 있었습니다.

- **발행이 1초를 넘기면 락이 작업 도중에 풀립니다.** 다른 스레드가 들어와도, 원래 스레드는 `isHeldByCurrentThread()`가 false라 `unlock()`을 건너뛰고 아무 기록 없이 지나갑니다.
- **발행이 느려지면 모든 주문이 발행 시간만큼 줄을 섭니다.** 대기 10초를 넘긴 요청은 실패합니다.

그런데 Redis 재고 차감(`addAndGet`)은 그 자체로 원자적 연산이라, 락이 정합성을 지키는 일은 거의 없었습니다. 락이 하는 일은 적은데 붙잡고 있는 시간은 길었습니다.

### 재현

발행에 0.5초가 걸리도록 `OrderEventProducer`를 가짜 빈으로 바꾸고, 재고 50개에 50명이 동시에 주문하는 테스트를 먼저 썼습니다. ([재현 테스트 커밋](https://github.com/alweiis/time-deal-service/commit/7d253b73d5e2fe88d596fda5024546d2b3afc84c))

- 결과: **20건 성공, 30건 실패.** 실패는 모두 락 대기 10초 초과(`INTERNAL_SERVER_ERROR`)였고, 재고가 30개 남아 있었습니다.
- 성공 20건을 스레드 두 개가 번갈아 모두 가져갔습니다. 방금 락을 푼 스레드가 다음 요청을 바로 들고 와서, 처음부터 기다리던 스레드보다 먼저 락을 잡았습니다(Redisson 기본 락은 공정하지 않습니다). 처음부터 기다린 30개는 한 번도 락을 잡지 못하고 실패했습니다.

### 수정

락 안에는 Redis 재고 차감과 품절 확인만 두고, 이벤트 발행은 락을 푼 뒤에 합니다. 락 안의 일이 Redis 명령 몇 개로 짧아졌으므로, 점유 시간(1초)을 지정하지 않고 Redisson watchdog이 작업이 끝날 때까지 락을 연장하게 했습니다. ([수정 커밋](https://github.com/alweiis/time-deal-service/commit/c8527507b9d0c46c58f486cb90ce973bd282e825))

```mermaid
sequenceDiagram
    participant A as 주문 스레드
    participant L as Redis 락
    participant R as Redis 재고
    participant K as Kafka
    A->>L: tryLock(10초), 점유 시간 지정 없음
    A->>R: addAndGet(-수량), 0 미만이면 되돌리고 품절
    A->>L: 락 해제
    A->>K: 주문 이벤트 발행
```

- 결과: 같은 테스트에서 **50건 모두 성공, 약 1.1초.** 스레드 32개가 동시에 발행했고, 성공이 모든 스레드에 고르게 퍼졌습니다.
- 남은 문제: 발행이 실패하면 이미 차감한 Redis 재고가 돌아오지 않습니다. 수정 전에도 있던 문제이며, [한계와 개선 기록](../../README.md#한계와-개선-기록)의 "Kafka 발행 결과를 확인하지 않음" 항목에서 따로 다룹니다.

## 3. 주문 저장 Consumer의 트랜잭션 범위

`OrderEventConsumer.consumeOrderEvent`에는 `@KafkaListener`, `@Transactional`, `@RetryableTopic`이 함께 붙어 있습니다. `@Transactional`이 되돌리는 것은 DB 작업뿐이고, Redis 명령은 보내는 순간 반영되어 롤백되지 않습니다.

### 문제: 중복 확인이 트랜잭션 밖에 있었다

처음에는 DB 작업 전에 Redis 멱등 키를 저장하고, 키가 있으면 이미 처리한 이벤트로 보고 건너뛰었습니다. DB 처리가 실패해 롤백되면 키만 남아서, 재시도된 이벤트를 건너뛰고 주문이 유실됐습니다.

### 수정: 중복 확인을 트랜잭션 안으로 옮김

Redis 멱등 키를 없애고, 주문을 저장하는 트랜잭션 안에서 주문 번호로 저장된 주문이 있는지 확인합니다.

```mermaid
flowchart TD
    A[Kafka 메시지 수신] --> B[DB 트랜잭션 시작]
    B --> D["주문 번호로 저장된 주문 확인<br/>트랜잭션 안"]
    D -- 있음 --> S[중복으로 보고 건너뜀]
    D -- 없음 --> E["재고 차감 + 주문 저장<br/>트랜잭션 안"]
    E --> CM{커밋}
    CM -- 성공 --> K[오프셋 커밋]
    S --> K
    CM -- 실패 --> RB["롤백: 재고와 주문 모두 되돌림"]
    RB --> R[재시도 토픽: 2초 뒤 다시 소비]
    R --> A
    R -. 3회 실패 .-> DLT[DLT]
```

| 작업 | 트랜잭션 | 실패해서 롤백되면 |
| --- | --- | --- |
| 주문 번호로 중복 확인 | 안 | 저장된 주문이 없으므로 재시도에서 다시 처리 |
| DB 재고 차감, 주문 저장 | 안 | 되돌아감 |
| 재시도 토픽 전송, 오프셋 커밋 | 밖 (리스너 컨테이너) | 트랜잭션 결과에 따라 결정 |

- **DB 처리가 실패한 경우:** 주문이 저장되지 않았으므로 재시도에서 처음처럼 처리합니다.
- **DB 커밋 뒤 오프셋을 커밋하기 전에 서버가 멈춘 경우:** Kafka가 같은 메시지를 다시 보내지만, 저장된 주문이 있어 건너뜁니다.
- **같은 메시지가 동시에 처리된 경우:** 둘 다 저장된 주문이 없다고 볼 수 있습니다. 이때는 `order_number`의 unique 제약이 늦게 저장한 쪽을 막습니다.

재현 테스트와 다른 해결 방법과의 비교는 [재시도된 주문이 사라진 이유](../troubleshooting/idempotency.md)에 정리했습니다.
