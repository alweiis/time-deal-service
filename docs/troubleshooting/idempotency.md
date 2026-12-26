# 재시도된 주문이 사라진 이유

Kafka가 같은 주문 이벤트를 다시 전달해도 한 번만 처리하도록 Redis에 멱등 키를 저장하고 있었습니다. 그런데 DB 처리가 실패해 재시도되면, 이 키 때문에 이벤트를 이미 처리한 것으로 보고 건너뛰어 주문이 사라졌습니다. 테스트로 먼저 재현한 뒤, 중복 확인을 DB 트랜잭션 안으로 옮겨 해결했습니다.

실제 장애로 겪은 것이 아니라, 코드를 점검하며 "키를 저장한 뒤에 실패하면 어떻게 되는가"를 따져 보다가 찾은 결함입니다.

## 증상

`OrderEventConsumer.consumeOrderEvent`는 멱등 키를 저장한 다음에 DB 재고를 차감하고 주문을 저장했습니다.

```java
boolean isNewMessage = bucket.setIfAbsent("PROCESSED", Duration.ofDays(1));
if (!isNewMessage) {
    return; // 이미 처리한 이벤트로 보고 건너뜀
}
processOrder(orderEvent); // DB 재고 차감 + 주문 저장
```

`processOrder`에서 예외가 나면 다음 순서로 주문이 사라집니다.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer
    participant R as Redis
    participant D as DB
    K->>C: 주문 이벤트 (1번째)
    C->>R: 멱등 키 저장
    C->>D: 재고 차감
    D--xC: 실패, 롤백
    Note over R: 키는 그대로 남음
    K->>C: 같은 이벤트 재시도 (2번째)
    C->>R: 멱등 키 확인
    R-->>C: 이미 있음
    C-->>K: 건너뛰고 정상 종료
    Note over D: 주문 없음, 재고 그대로
```

두 번째 전달이 **예외 없이 끝난다**는 점이 문제를 키웠습니다. Kafka는 처리에 성공한 것으로 보기 때문에 더 재시도하지 않고, DLT로도 보내지 않습니다. 주문은 `FAILED`가 되지 못한 채 `PENDING`에 머뭅니다. 로그에는 "이미 처리된 주문 이벤트"라고 남아서, 중복을 잘 막은 것처럼 보입니다.

## 원인

**Redis는 DB 트랜잭션에 참여하지 않습니다.** `setIfAbsent`는 부르는 순간 Redis에 반영되고, `@Transactional`이 DB를 롤백해도 되돌아가지 않습니다. 그래서 키는 "처리를 끝냈다"가 아니라 "처리를 시작했다"는 뜻이었는데, 코드는 이것을 처리가 끝난 것으로 읽고 있었습니다.

### 기존 테스트가 잡지 못한 이유

- **멱등성 테스트는 첫 번째 처리가 성공한 경우만 확인했습니다.** 멱등성은 두 가지를 지켜야 합니다. 성공한 이벤트는 다시 처리하지 않아야 하고, 실패한 이벤트는 다시 처리할 수 있어야 합니다. 뒤의 것을 확인하는 테스트가 없었습니다.
- **그 테스트는 두 번째 메시지가 처리되기를 기다리지도 않았습니다.** 메시지를 보낸 직후에 재고를 확인해서, 중복 처리가 일어나도 통과할 수 있었습니다.
- **DLT 테스트는 멱등 키를 저장하기 전에 실패를 일으켰습니다.** 키가 남지 않으니 재시도가 정상으로 동작했습니다.

## 재현

키를 저장한 뒤에 실패해야 하므로, `ProductService.decreaseStock`이 첫 번째 호출에서만 버전 충돌 예외를 던지게 했습니다([`7e160cc`](https://github.com/alweiis/time-deal-service/commit/7e160cc37a7a90547f12e653f6ba82bc5dd8e98f)).

```java
doThrow(new ObjectOptimisticLockingFailureException(Product.class, productId))
        .doCallRealMethod()
        .when(productService).decreaseStock(productId, 1L);

assertThatThrownBy(() -> orderEventConsumer.consumeOrderEvent(orderEvent, traceId))
        .isInstanceOf(ObjectOptimisticLockingFailureException.class);
orderEventConsumer.consumeOrderEvent(orderEvent, traceId);
```

두 번째 전달 뒤에 주문이 저장되어 있어야 하지만, 테스트는 `Expecting Optional to contain a value but it was empty.`로 실패했습니다. 결함이 있었다는 근거로 남기기 위해, 실패하는 상태 그대로 먼저 커밋했습니다.

Kafka를 거치지 않고 Consumer를 직접 두 번 부른 것은, 테스트마다 떠 있는 다른 Consumer가 이벤트를 먼저 가져가면 결과가 달라질 수 있기 때문입니다.

### 멱등성 테스트를 고치다가 알게 된 것

기존 멱등성 테스트도 Consumer를 직접 두 번 부르도록 바꿨습니다([`0b95d91`](https://github.com/alweiis/time-deal-service/commit/0b95d91b793895460dc53c66cb7d892cb36aa1e5)). 이 테스트가 정말 중복을 잡는지 보려고 멱등성 검사를 잠시 꺼 봤는데(커밋하지 않은 실험), **재고와 주문 수는 그대로 맞았습니다.** 주문 번호의 unique 제약 때문에 두 번째 저장이 실패했고, 같은 트랜잭션의 재고 차감도 함께 롤백됐기 때문입니다. 그래서 수량만으로는 검사가 빠진 것을 알 수 없고, 두 번째 전달이 예외 없이 끝나는지도 함께 확인하도록 했습니다.

정확성은 이미 DB가 지키고 있었고, Redis 키가 하던 일은 중복을 예외 없이 건너뛰는 것이었습니다. 이 결과가 해결 방법을 고르는 근거가 됐습니다.

## 해결 방법 비교

| 방법 | 장점 | 남는 문제 |
| --- | --- | --- |
| A. DB 커밋이 끝난 뒤 Redis 키 저장 | 바꿀 코드가 적음 | 커밋과 키 저장 사이에 서버가 멈추면 이미 처리한 이벤트를 다시 처리함. 이 틈은 결국 unique 제약이 막아야 함 |
| B. 키를 `PROCESSING` → `DONE`으로 관리하고 실패하면 삭제 | 처리 중과 완료를 구분할 수 있음 | 삭제하기 전에 서버가 멈추면 `PROCESSING`이 남음. TTL과 삭제 실패까지 다뤄야 함 |
| **C. 같은 DB 트랜잭션에서 주문 번호로 확인** | 처리 기록이 주문 그 자체라 서로 어긋나지 않음 | 이벤트마다 DB 조회가 한 번 늘어남 |

**C를 골랐습니다.** 재고 차감과 주문 저장이 이미 한 트랜잭션이고, 주문 번호에 unique 제약도 있었습니다. A와 B는 DB와 Redis에 따로 쓰기 때문에, 그 사이에 서버가 멈추면 둘이 어긋나는 틈이 남습니다. 늘어나는 조회는 unique 인덱스를 타므로 감수할 만하다고 봤습니다.

## 수정

Redis 멱등 키를 없애고, 주문을 저장하는 트랜잭션 안에서 주문 번호로 저장 여부를 확인합니다([`a7aec8c`](https://github.com/alweiis/time-deal-service/commit/a7aec8c753b93c8ee5aac12be8f9ae53b0e76ac5)).

```java
// 주문 저장과 같은 DB에서 확인해야 롤백된 이벤트를 처리된 것으로 착각하지 않는다
// 동시에 들어온 중복은 order_number의 unique 제약이 막는다
if (orderRepository.existsByOrderNumber(orderEvent.orderNumber())) {
    log.warn("이미 처리된 주문 이벤트라 건너뜀, 주문번호: {}", orderEvent.orderNumber());
    return;
}
```

조회만으로는 부족합니다. 같은 이벤트가 동시에 처리되면 둘 다 "저장된 주문 없음"을 보고 통과할 수 있습니다. 이때는 unique 제약이 늦게 저장한 쪽을 막고, 재시도에서 조회에 걸려 건너뜁니다.

## 결과

| 상황 | 수정 전 | 수정 후 |
| --- | --- | --- |
| DB 처리가 실패한 뒤 다시 전달됨 | 건너뜀, **주문 유실** | 다시 처리해 주문 1건 저장, 재고 1 차감 |
| 처리에 성공한 뒤 다시 전달됨 | 건너뜀 | 건너뜀 |

실패하던 재현 테스트가 통과했고, 전체 테스트도 모두 통과했습니다.

## 같은 요청이 두 번 오는 경우

위의 수정은 **Kafka가 같은 이벤트를 다시 전달하는 경우**를 막습니다. 사용자가 주문 버튼을 두 번 누르는 경우는 막지 못합니다. 접수할 때마다 주문 번호를 새로 만들어서, Consumer에는 서로 다른 주문으로 보이기 때문입니다.

그래서 클라이언트가 만든 `Idempotency-Key` 헤더를 주문 API에서 확인하도록 했습니다([`71a6128`](https://github.com/alweiis/time-deal-service/commit/71a6128a3fa30c1c8639a531e9b3733588ac815f)). Redis 재고를 차감하기 전에 키를 저장하고, 저장에 성공한 요청만 접수합니다.

| 상황 | 응답 |
| --- | --- |
| 처음 온 키 | 접수하고 202와 주문 번호 |
| 이미 접수한 키 | 재고를 건드리지 않고 202와 처음 주문 번호 |
| 아직 접수 중인 키 | 409 |
| 접수에 실패한 키 | 키를 지워, 같은 키로 다시 시도할 수 있음 |

**Consumer에서 고르지 않은 B와 비슷한 방식을 여기서는 썼습니다.** Consumer는 결과를 DB에 저장하므로 확인과 처리를 한 트랜잭션에 넣을 수 있었습니다. 주문 API는 재고를 Redis에서 차감하고 DB에는 쓰지 않아서, 묶을 DB 트랜잭션이 없습니다. 확인과 저장은 `setIfAbsent` 하나로 처리합니다.

## 남은 한계

- 주문 API가 재고를 차감한 뒤 이벤트를 발행하기 전에 멈추면 재고만 줄어듭니다. 같은 키로 다시 요청해 접수되면 재고가 한 번 더 줄어듭니다. [한계와 개선 기록](../../README.md#한계와-개선-기록)의 "Kafka 발행 결과를 확인하지 않음" 항목에서 재고 보상과 함께 다룹니다.
- `Idempotency-Key`는 선택 사항입니다. 헤더를 보내지 않는 요청은 중복을 확인하지 않습니다.

## 배운 점

- **트랜잭션에 참여하지 않는 저장소에 "처리했다"를 먼저 기록하면 안 됩니다.** 처리 결과가 DB에 남는다면, 처리했다는 기록도 같은 트랜잭션에 두는 것이 가장 단순했습니다.
- **조용히 끝나는 실패가 예외보다 위험합니다.** 예외가 났다면 재시도나 DLT로 복구할 기회가 있었습니다. 정상으로 끝났기 때문에 그 기회가 사라졌습니다.
- **확인과 저장을 나누면 그 사이에 틈이 생깁니다.** Consumer에서는 DB unique 제약이, 주문 API에서는 Redis `setIfAbsent`가 그 틈을 막습니다.
- **막으려는 중복이 무엇인지에 따라 키도 달라집니다.** Kafka의 재전달은 서버가 만든 주문 번호로, 클라이언트의 재요청은 클라이언트가 만든 키로만 알아볼 수 있습니다.
