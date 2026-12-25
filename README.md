# Time Deal Service

> Redis Lua Script로 재고를 선점하고 Kafka로 주문 저장을 분리해, 주문이 몰릴 때 재고 정합성과 응답 시간을 함께 다루는 타임딜 백엔드

![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F?logo=springboot&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Lua%20%2F%20Redisson-DC382D?logo=redis&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Async%20Orders-231F20?logo=apachekafka&logoColor=white)
[![CI](https://github.com/alweiis/time-deal-service/actions/workflows/ci.yml/badge.svg)](https://github.com/alweiis/time-deal-service/actions/workflows/ci.yml)

## 목차

1. [프로젝트 소개](#프로젝트-소개)
2. [핵심 설계 결정](#핵심-설계-결정)
3. [검증](#검증)
4. [한계와 개선 기록](#한계와-개선-기록)
5. [아키텍처와 기술 스택](#아키텍처와-기술-스택)
6. [실행 방법과 API](#실행-방법과-api)
7. [DB 설계](#db-설계)

## 프로젝트 소개

한정 수량 상품에 주문이 몰릴 때, 재고를 초과해 주문을 받지 않으면서 요청마다 드는 처리 비용을 줄이는 방법을 확인해 본 개인 프로젝트입니다. 범위는 상품 재고와 주문 접수·저장까지로 한정했습니다.

DB 비관적·낙관적 락과 Redisson 분산 락을 차례로 구현한 뒤, 재고 확인과 차감을 Lua Script 하나로 묶는 방식으로 옮겼습니다. 가장 신경 쓴 부분은 **접수 응답과 저장 완료를 구분하는 것**이었습니다. 응답이 빨라도 저장에 실패하면 재고와 주문이 어긋나기 때문에, 비동기 처리가 끝난 뒤 재고와 주문 수를 함께 확인하는 테스트를 작성했습니다.

- **재고 차감 방식 구현:** DB 락 2종, Redisson 분산 락, Lua Script를 구현하고 각 방식의 대기·재시도 특성을 정리했습니다.
- **접수와 저장의 분리:** Redis에서 재고를 선점한 뒤 Kafka로 이벤트를 보내고, 바로 접수 응답(202)과 주문 번호를 반환합니다. 처리 결과는 주문 번호로 조회합니다.
- **최종 상태 검증:** 분산 락과 Lua 두 주문 경로에서 각각 재고 10개에 작업 100개를 제출하고, DB·Redis 재고 0과 주문 10건을 확인하는 테스트를 작성했습니다.

## 핵심 설계 결정

### 1. 재고 차감: 락 방식 4가지를 구현하고 Lua Script를 선택

같은 재고를 동시에 차감할 때 어떻게 막을지를 네 가지 방식으로 구현했습니다.

| 방식 | 구현 | 특징과 한계 |
| --- | --- | --- |
| DB 비관적 락 | `PESSIMISTIC_WRITE` | 같은 상품을 갱신하는 요청이 DB 락을 기다립니다. |
| DB 낙관적 락 | `@Version`, 충돌 시 50~99ms 무작위 대기 후 재시도 (최대 5번 시도) | 충돌이 몰리면 재시도만큼 SQL이 늘고, 먼저 온 요청이 뒤로 밀릴 수 있습니다. 5번 모두 충돌하면 재시도 초과 예외로 끝냅니다. |
| Redisson 분산 락 | 상품별 `RLock`. 락 안에서는 Redis 재고 차감만 하고, 이벤트 발행은 락을 푼 뒤에 합니다. 점유 시간을 정하지 않고 watchdog이 연장합니다. | 락 획득·반납에 통신과 대기가 필요합니다. 락 안에서 발행까지 하던 구조를 고친 과정은 [분산 락과 트랜잭션의 경계](docs/design/lock-and-transaction-boundary.md)에 정리했습니다. |
| Redis Lua Script | 재고 조회와 조건부 차감을 원자적으로 실행 | 별도의 분산 락 획득·반납 없이 재고를 선점합니다. |

이 중 **Lua Script를 주문 경로의 기본으로 선택**했습니다. 락을 잡고 놓는 과정 없이 확인과 차감을 한 번에 처리할 수 있기 때문입니다. HTTP 주문 API는 분산 락과 Lua 두 경로를 제공하며, 둘 다 Redis 선점 후 Kafka로 주문 저장을 넘기므로 재고 선점 방식만 바꿔 비교할 수 있는 구조입니다. 같은 조건에서 측정해 보니 두 경로 모두 초과 판매는 없었고, 분산 락 경로는 초당 약 800건에서 포화된 반면 Lua 경로는 초당 1,000건에서도 p95 0.34ms를 유지했습니다. ([기준 측정](docs/performance/baseline.md))
두 경로 모두 접수 상태를 Redis에 기록하는 기능을 넣기 전의 수치이고, 분산 락 경로는 락 범위를 줄이기 전에 측정한 값입니다.

재고를 조회한 뒤 따로 차감하면 두 작업 사이에 다른 요청이 끼어들 수 있습니다. Lua Script 안에서 조회와 조건부 차감을 원자적으로 실행해 이 틈을 없앴습니다.

```lua
local stock = redis.call('get', KEYS[1])
if not stock then return -1 end

if tonumber(stock) >= tonumber(ARGV[1]) then
    return redis.call('decrby', KEYS[1], ARGV[1])
else
    return -2
end
```

성공하면 남은 재고를 반환하고, 재고 키가 없거나 수량이 부족하면 주문을 거절합니다.

구현: [ProductService](src/main/java/com/example/timedeal/domain/product/service/ProductService.java), [OptimisticLockFacade](src/main/java/com/example/timedeal/domain/product/service/OptimisticLockFacade.java), [RedissonLockFacade](src/main/java/com/example/timedeal/domain/product/service/RedissonLockFacade.java)

### 2. 접수와 저장의 분리: Kafka Consumer로 주문 저장

Redis 재고는 새 주문을 받을 수 있는 수량이고, DB 재고는 저장된 주문을 반영한 수량입니다. 응답을 빠르게 하려고 DB 저장을 Consumer로 넘겼기 때문에, 비동기 처리 중에는 두 값이 잠시 다를 수 있습니다. 그래서 주문 API는 `202 Accepted`와 주문 번호를 응답합니다. 요청을 접수했다는 뜻이며, Kafka Broker의 저장 확인이나 DB 저장 완료까지 뜻하지는 않습니다.

처리 결과는 `GET /api/v1/orders/{orderNumber}`로 확인합니다. 접수할 때 Redis에 `PENDING`을 기록하고, Consumer 쪽에서 최종 결과를 DB에 `COMPLETED` 또는 `FAILED`로 저장합니다. 처리가 끝나도 Redis에는 `PENDING`이 남아 있으므로, 조회할 때는 최종 결과가 있는 DB를 먼저 봅니다. 접수할 때 DB에 `PENDING` 주문을 저장하는 방법도 있었지만, 주문 요청마다 DB 쓰기가 생겨 저장을 분리한 이점이 줄어들기 때문에 택하지 않았습니다.

구현: [OrderStatusService](src/main/java/com/example/timedeal/domain/order/service/OrderStatusService.java), [OrderController](src/main/java/com/example/timedeal/domain/order/controller/OrderController.java)

### 3. 중복 방어와 재시도

중복은 두 곳에서 생기고, 알아볼 수 있는 값이 달라 따로 막습니다.

| 중복이 생기는 경우 | 확인하는 값 | 막는 방법 |
| --- | --- | --- |
| 클라이언트가 같은 주문 요청을 다시 보냄 | 클라이언트가 만든 `Idempotency-Key` 헤더 | Redis 재고를 차감하기 전에 `setIfAbsent`로 키를 저장하고, 성공한 요청만 접수 |
| Kafka가 같은 이벤트를 다시 전달함 | 서버가 만든 주문 번호 | 재고 차감·주문 저장과 같은 DB 트랜잭션에서 저장된 주문이 있는지 확인. 동시에 처리되면 unique 제약이 막음 |

처음에는 Consumer도 Redis 멱등 키로 중복을 확인했습니다. 하지만 DB가 롤백돼도 키가 남아 재시도된 주문이 유실되는 결함이 있어, 확인을 DB 트랜잭션 안으로 옮겼습니다. 재현과 해결 과정은 [재시도된 주문이 사라진 이유](docs/troubleshooting/idempotency.md)에 정리했습니다.

재시도 대상 예외에는 2초 고정 백오프를 적용하고, 최초 처리를 포함해 총 3회 실패하면 DLT로 격리한 뒤 주문을 `FAILED`로 저장합니다.

구현: [OrderIdempotencyService](src/main/java/com/example/timedeal/domain/order/service/OrderIdempotencyService.java), [OrderEventProducer](src/main/java/com/example/timedeal/domain/order/producer/OrderEventProducer.java), [OrderEventConsumer](src/main/java/com/example/timedeal/domain/order/consumer/OrderEventConsumer.java)

### 4. 요청 추적

요청마다 만든 `traceId`를 Kafka Header로 넘기고 Consumer의 MDC에 다시 넣어, 주문 접수부터 이벤트 처리까지 같은 ID로 로그를 따라갈 수 있게 했습니다.

## 검증

### 동시성·비동기 처리 테스트

[ProductServiceTest](src/test/java/com/example/timedeal/domain/product/service/ProductServiceTest.java)의 분산 락·Lua 주문 테스트는 각각 재고 10개에 주문 작업 100개를 제출하고, Awaitility로 Consumer 처리가 끝나길 기다린 뒤 **DB 재고 0 · Redis 재고 0 · 주문 10건**을 함께 확인합니다. DB 재고를 직접 차감하는 방식(버전 검사만, 비관적 락, 낙관적 락, 분산 락)의 테스트도 있습니다. 모든 동시성 테스트는 성공 수와 함께 실패한 작업의 예외 종류까지 확인합니다. 접수한 주문이 `COMPLETED`로 조회되는지, 재시도를 모두 실패한 주문이 `FAILED`로 저장되는지도 같은 클래스에서 확인합니다. [RedissonLockFacadeTest](src/test/java/com/example/timedeal/domain/product/service/RedissonLockFacadeTest.java)는 이벤트 발행이 느려져도 분산 락 주문이 락 대기 시간 초과로 실패하지 않는지 확인합니다.

중복 방어는 두 클래스에서 확인합니다. [OrderEventConsumerTest](src/test/java/com/example/timedeal/domain/order/consumer/OrderEventConsumerTest.java)는 처리에 실패한 이벤트가 다시 전달되면 주문을 저장하고, 이미 처리한 이벤트는 건너뛰는지 확인합니다. [OrderIdempotencyServiceTest](src/test/java/com/example/timedeal/domain/order/service/OrderIdempotencyServiceTest.java)는 같은 `Idempotency-Key`로 100번 동시에 요청해도 한 번만 접수되는지 확인합니다.

[GitHub Actions](.github/workflows/ci.yml)는 `main`의 push와 pull request에서 Redis·Kafka 서비스 컨테이너를 띄우고 `./gradlew clean build`로 전체 테스트를 실행합니다.

```bash
docker compose up -d redis zookeeper kafka
./gradlew test --no-daemon
```

각 테스트가 끝날 때 `FLUSHDB`로 연결된 Redis 논리 DB 전체를 비웁니다. 현재 대상은 기본 DB 0이므로 다른 애플리케이션과 Redis를 공유하지 않는 전용 환경에서 실행해야 합니다.

### HTTP 부하 테스트

k6 시나리오는 측정 목적별로 나눴고, 재고 선점 방식은 실행할 때 `-e TARGET=lock|lua`로 고릅니다. 결과와 측정 조건은 [기준 측정](docs/performance/baseline.md)에 정리했습니다.

| 시나리오 | 확인하는 것 |
|---|---|
| [`order-contention.js`](scripts/k6/scenarios/order-contention.js) | 재고 100에 주문 1,000건을 동시에 보낸 뒤, 접수 수와 Redis·DB 재고, 저장된 주문 수가 맞는지 자동 판정합니다 |
| [`order-throughput.js`](scripts/k6/scenarios/order-throughput.js) | 초당 요청 수를 고정하고(`-e RATE=`), 워밍업 뒤 60초 동안 주문 접수의 응답 시간과 누락된 요청을 잽니다 |
| [`final-stress-test.js`](scripts/k6/scenarios/final-stress-test.js) | Lua 주문 API에 30초 동안 최대 100 VU까지 부하를 올렸다가 줄입니다. 성공 기준은 접수 응답(202)뿐이라 정합성은 확인하지 않습니다 |

<details>
<summary>부하 테스트 실행</summary>

k6를 설치한 뒤 [실행 방법](#실행-방법과-api)대로 애플리케이션을 시작합니다. 경합·처리량 시나리오는 시작할 때 준비 API로 상품 `1`의 DB 재고와 Redis 재고를 같은 값으로 다시 설정합니다.

```bash
k6 run -e TARGET=lua scripts/k6/scenarios/order-contention.js
k6 run -e TARGET=lua -e RATE=500 scripts/k6/scenarios/order-throughput.js
```

</details>

## 한계와 개선 기록

현재 구현에서 확인한 한계와, 이를 하나씩 해결해 가는 기록입니다. 각 항목은 **문제를 테스트로 먼저 재현한 뒤 수정**하는 방식으로 진행합니다.

| # | 한계 | 영향 | 상태 |
| --- | --- | --- | --- |
| 1 | Redis 멱등 키를 DB 저장보다 먼저 선점함 | DB 저장이 실패해 재시도될 때 중복으로 판단되어 처리가 생략되고, 주문이 유실될 수 있음. 이때 주문 상태는 `PENDING`에 머묾 | 완료 ([원인과 해결](docs/troubleshooting/idempotency.md)). 결함을 테스트로 재현하고([커밋](https://github.com/alweiis/time-deal-service/commit/7e160cc37a7a90547f12e653f6ba82bc5dd8e98f)), 중복 확인을 DB 트랜잭션 안으로 옮김([커밋](https://github.com/alweiis/time-deal-service/commit/a7aec8c753b93c8ee5aac12be8f9ae53b0e76ac5)) |
| 2 | Kafka 발행 결과를 확인하지 않음 | Redis 선점 후 발행이 실패하면 재고만 차감되고 주문은 남지 않음. 이때 주문 상태는 `PENDING`에 머묾. 차감 직후 서버가 멈춰도 재고만 줄어듦 | 예정 |
| 3 | 멱등 키가 서버가 만든 `traceId` | Kafka 재전달은 막지만, 사용자가 같은 주문을 다시 보내는 경우는 막지 못함 | 완료. Kafka 재전달은 주문 번호로, 클라이언트의 재요청은 `Idempotency-Key`로 막음([커밋](https://github.com/alweiis/time-deal-service/commit/71a6128a3fa30c1c8639a531e9b3733588ac815f)). 헤더를 보내지 않은 요청은 중복을 확인하지 않음 |
| 4 | 락 없는 동시성 테스트가 통과함 | 락이 필요한 문제 상황을 테스트가 재현하지 못함 | 완료 ([원인 분석](docs/troubleshooting/lock-free-test-passed.md)). 테스트 도우미가 실패를 세지 않았고, 이후 추가된 `@Version`이 충돌을 막고 있었음. 도우미가 예외를 집계하게 하고([커밋](https://github.com/alweiis/time-deal-service/commit/6d5d0f28b7533fad1f14a7b14564390ecf181632)), 버전 충돌과 재고 정합성을 검증하는 테스트로 바꿈([커밋](https://github.com/alweiis/time-deal-service/commit/4f56d55910c95d0f13a72d002da14b14d0cc7032)) |
| 5 | Lua 주문 경로의 최종 상태 테스트 없음 | 기본 주문 경로의 정합성이 테스트로 보장되지 않음 | 완료. `lua_script_no_oversell`이 DB·Redis 재고와 주문 수를 함께 확인 |
| 6 | 같은 조건의 성능 수치 없음 | 락 방식 간 차이를 수치로 설명할 수 없음 | 완료 ([기준 측정](docs/performance/baseline.md)) |
| 7 | H2·단일 Broker·단일 인스턴스에서만 검증 | 실제 DB 락 동작과 다중 인스턴스 환경은 확인하지 않음 | 예정 (MySQL + Testcontainers) |
| 8 | `FAILED`가 된 주문의 Redis 재고를 되돌리지 않음 | DB에는 재고가 남았는데 Redis에서 먼저 품절되어, 실제보다 덜 팔릴 수 있음 | 예정 |

### 시행착오와 배운 점

- **응답이 빨라진 뒤에는 최종 상태를 봐야 했습니다.** 접수 응답만으로는 주문이 저장됐는지 알 수 없어서, 테스트도 시간이 아니라 처리 완료 상태를 기다리도록 바꿨습니다. 처음에는 고정 10초를 기다렸지만, 지금은 Consumer 처리가 끝났는지를 조건으로 확인합니다. ([Awaitility 적용 커밋](https://github.com/alweiis/time-deal-service/commit/aa5824389215b9dfac4b2467f2bd93d9ea822b78))
- **멱등 키는 무엇을 키로 삼느냐에 따라 막는 범위가 달라집니다.** 서버가 요청마다 만드는 값으로는 Kafka의 재전달만 알아볼 수 있었고, 클라이언트의 재요청을 막으려면 클라이언트가 만든 키가 필요했습니다.

## 아키텍처와 기술 스택

### 처리 흐름

```mermaid
sequenceDiagram
    actor Client
    participant API as Order API / Producer
    participant Redis
    participant Kafka
    participant Consumer as Order Consumer
    participant DB

    Client->>API: 주문 요청 (Idempotency-Key)
    API->>Redis: 처음 온 키인지 확인하고 저장
    API->>Redis: Lua로 재고 확인과 차감
    Redis-->>API: 차감 후 남은 재고
    API->>Redis: 주문 번호로 PENDING 기록
    API->>Kafka: 주문 이벤트 send 호출
    API->>Redis: 키에 주문 번호 저장

    par 주문 접수 응답
        API-->>Client: 202 Accepted와 주문 번호, 전송 완료 결과 미대기
    and 비동기 주문 저장
        Kafka->>Consumer: 이벤트 전달
        Consumer->>DB: 트랜잭션 안에서 주문 번호로 중복 확인
        Consumer->>DB: 재고 차감과 주문 저장 (COMPLETED)
        DB-->>Consumer: Commit
    end

    Client->>API: 주문 번호로 상태 조회
    API->>DB: 최종 결과 조회
    alt DB에 결과가 있음
        API-->>Client: COMPLETED 또는 FAILED
    else 아직 결과가 없음
        API->>Redis: 접수 기록 확인
        API-->>Client: PENDING, 접수 기록도 없으면 404
    end
```

Lua 주문 경로의 정상 처리와 상태 조회 흐름입니다. `Idempotency-Key`를 보내지 않으면 키 확인과 저장은 건너뜁니다. HTTP 응답과 Consumer 처리는 독립적으로 진행합니다. 처리에 실패해 재시도까지 모두 실패하면 이벤트를 DLT로 보내고 주문을 `FAILED`로 저장합니다.

### 기술 스택

| 구분 | 기술 | 사용 목적 |
| --- | --- | --- |
| 애플리케이션 | Java 17, Spring Boot 3.5 | 주문 접수·상태 조회 API와 요청 값 검증 |
| 데이터 | Spring Data JPA, H2 | 상품·주문 저장, DB 락 비교. H2는 별도 설치 없이 로컬에서 바로 실행하는 인메모리 DB |
| 재고·락 | Redis, Redisson, Lua Script | 재고 선점(Lua), 분산 락(Redisson), 접수 상태와 `Idempotency-Key` 저장 |
| 메시징 | Apache Kafka, Spring Kafka | 주문 이벤트 전달, 재시도·DLT 처리 |
| 관측 | MDC, Actuator, Micrometer, Prometheus, Grafana | `traceId`로 로그 연결, 요청률·지연·JVM 상태 확인 |
| 테스트·빌드 | JUnit 5, AssertJ, Awaitility, k6, Gradle, GitHub Actions | 동시성·비동기 결과 검증, 부하 테스트, 빌드와 CI |

## 실행 방법과 API

JDK 17과 Docker Compose가 필요합니다. 저장소 루트에서 인프라를 시작하고 Kafka가 준비되면 애플리케이션을 실행합니다.

```bash
docker compose up -d
docker compose ps
```

```bash
./gradlew bootRun
```

상품이 없는 새 DB에서 첫 상품을 만들고, 주문을 접수한 뒤 결과를 조회하는 예시입니다. `{orderNumber}`에는 주문 응답으로 받은 주문 번호를 넣습니다.

```bash
curl -X POST \
  "http://localhost:8080/api/v1/admin/products/prepare?productId=1&stockQuantity=100"

curl -X POST "http://localhost:8080/api/v1/orders/lua/1" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"userId":100,"quantity":1}'

curl "http://localhost:8080/api/v1/orders/{orderNumber}"
```

준비 API는 기존 상품이 있으면 DB 재고와 Redis 재고를 요청한 값으로 다시 설정합니다. 신규 상품의 ID는 DB가 자동 생성하므로, 로그에서 실제 ID를 확인해 주문 URL에 사용합니다. 주문 처리 중에는 재고를 덮어쓰지 않도록 준비 API를 호출하지 않습니다.

| 엔드포인트 | 설명 |
| --- | --- |
| `POST /api/v1/orders/lua/{productId}` | Lua 기반 주문 접수 |
| `POST /api/v1/orders/{productId}` | 분산 락 기반 주문 접수 |
| `GET /api/v1/orders/{orderNumber}` | 주문 상태 조회 (`PENDING`, `COMPLETED`, `FAILED`) |
| `POST /api/v1/admin/products/prepare` | 테스트 상품 생성·재고 재설정 |
| `GET /api/v1/admin/products/{productId}/stock-status` | DB 재고, Redis 재고, 주문 수 조회 (부하 테스트 정합성 확인용) |
| `GET /actuator/health` | 상태 확인 |
| `GET /actuator/prometheus` | 메트릭 조회 |

주문 요청의 `userId`는 필수이며 `quantity`는 1 이상이어야 합니다. `Idempotency-Key` 헤더는 선택입니다. 같은 사용자가 같은 키로 다시 요청하면 새로 접수하지 않고 처음 주문 번호를 응답합니다. 키는 접수한 뒤 1일 동안 유지됩니다.

<details>
<summary>응답 예시와 주요 오류</summary>

주문 접수 (`202 Accepted`)

```json
{
  "timestamp": "2026-12-24T17:00:00.123",
  "traceId": "9d782d14-f73d-480c-b756-20e8d4fd8d12",
  "code": "SUCCESS",
  "message": "요청이 접수되었습니다",
  "data": {
    "orderNumber": "3f0c1f5e-6c0b-4a57-9a55-0f6f7d1b2c84"
  }
}
```

상태 조회 (`200 OK`). `PENDING`이면 `quantity`와 `createdAt`은 `null`이고, `createdAt`은 접수 시각이 아니라 주문이 저장된 시각입니다.

```json
{
  "timestamp": "2026-12-24T17:00:02.456",
  "traceId": "b1a7c0de-2f7b-4a35-8f0e-5d1f3f6f9a10",
  "code": "SUCCESS",
  "message": "요청이 성공적으로 처리되었습니다",
  "data": {
    "orderNumber": "3f0c1f5e-6c0b-4a57-9a55-0f6f7d1b2c84",
    "status": "COMPLETED",
    "quantity": 1,
    "createdAt": "2026-12-24T17:00:00.234"
  }
}
```

| 상황 | HTTP 상태·에러 코드 |
| --- | --- |
| 요청 값 검증 실패, 본문 누락, 잘못된 JSON, 숫자가 아닌 상품 ID | `400 COMMON_001` |
| 재고 부족 | `400 STOCK_001` |
| Lua API의 재고 키 없음 | `404 PRODUCT_001` |
| 없는 주문 번호 조회 | `404 ORDER_001` |
| 없는 주소 | `404 COMMON_404` |
| 지원하지 않는 HTTP 메서드 | `405 COMMON_405` |
| 같은 `Idempotency-Key`의 요청을 아직 접수하는 중 | `409 ORDER_002` |
| 분산 락 획득 실패 | `500 COMMON_500` |

테스트 준비 API는 공통 JSON 응답 대신 완료 문자열을 반환합니다.

</details>

<details>
<summary>로컬 도구 접속 정보</summary>

- H2 Console: `http://localhost:8080/h2-console`, JDBC `jdbc:h2:mem:testdb`, 사용자 `sa`, 비밀번호 공란
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`, 초기 계정 `admin/admin`, Prometheus 데이터 소스 `http://prometheus:9090`

H2 데이터는 애플리케이션 재시작 시 초기화되며 Redis와 Kafka 상태는 따로 남을 수 있습니다. 현재 설정은 인증과 접근 제한이 없는 로컬 실험용입니다. Prometheus의 호스트 연결 주소는 Docker Desktop의 `host.docker.internal`을 사용합니다.

</details>

## DB 설계

```mermaid
erDiagram
    PRODUCT {
        BIGINT id PK
        VARCHAR name
        BIGINT price
        BIGINT stock_quantity
        BIGINT version
    }
    ORDERS {
        BIGINT id PK
        VARCHAR order_number UK
        BIGINT user_id
        BIGINT product_id
        BIGINT quantity
        ENUM status
        TIMESTAMP created_at
    }
    PRODUCT ||--o{ ORDERS : "product_id 논리적 참조"
```

상품은 재고와 낙관적 락용 `version`을, 주문은 주문 번호, 사용자·상품 ID, 수량, 처리 결과(`COMPLETED`, `FAILED`)와 생성 시각을 저장합니다. 주문 번호에는 unique 제약을 걸어 같은 주문 번호가 두 번 저장되지 않게 했습니다. 두 엔티티는 상품 ID로 논리적으로만 연결했고, DB 외래 키나 JPA 연관관계는 선언하지 않았습니다. 엔티티는 [Product](src/main/java/com/example/timedeal/domain/product/entity/Product.java), [Order](src/main/java/com/example/timedeal/domain/order/entity/Order.java)에 있습니다.

Redis에는 네 종류의 키를 사용합니다.

| Redis 키 | 용도 |
| --- | --- |
| `product_stock:{productId}` | 주문 접수 단계의 가용 재고 |
| `product_lock:{productId}` | 분산 락 방식의 상품별 락 |
| `order:status:{orderNumber}` | 접수한 주문의 `PENDING` 기록 (1일 뒤 만료) |
| `order:idempotency:{userId}:{Idempotency-Key}` | 같은 주문 요청의 중복 접수 방지 (접수 중 2분, 접수 후 1일 뒤 만료) |
