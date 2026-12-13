# Kafka 처리량 실험을 로컬에서 시작하기

같은 부하에서 Kafka 접수량, PostgreSQL 고유 완료량, 지연과 적체가 어떻게 달라지는지 확인한다. [설계와 장애 경계](ARCHITECTURE.md)를 읽고 [첫 구현 과제](NEXT.md)부터 진행한다.

현재 제공 범위는 Java 21과 Spring Boot 실행 골격, 역할별 설정, 로컬 인프라, 초기 스키마, 설정 검증이다. HTTP 이벤트 API와 소비자 구현은 다음 작업이다. 기존 서비스와 독립된 Maven 프로젝트이며 루트의 기본 빌드에는 포함되지 않는다.

## 실행 준비

저장소 루트에서 JDK 21과 Docker Compose v2 이상을 사용한다. 아래 예시는 macOS용이다. 셸에서 입력한 로컬 전용 비밀번호는 같은 데이터 볼륨을 다시 사용할 때도 동일해야 한다.

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
./mvnw -f throughput-lab/pom.xml verify
cd throughput-lab
```

다음 두 줄은 따로 실행한다. 첫 줄에서 비밀번호를 입력하고 Enter를 누른 뒤 두 번째 줄을 실행한다.

```bash
read -rs LAB_DB_PASSWORD
export LAB_DB_PASSWORD
```

```bash
docker compose -f compose.yaml config --quiet
bash setup.sh
```

초기화는 기동 확인, [스키마](schema.sql) 반영, 토픽 3개 생성과 상태 출력까지 수행한다. 기존 테이블과 토픽은 보존하며 구조 변경은 자동 반영하지 않는다.

```bash
java -jar target/event-lab.jar --spring.profiles.active=api
```

다른 터미널에서 `curl -fsS http://127.0.0.1:38080/actuator/health`와 `curl -fsS http://127.0.0.1:38080/actuator/prometheus`로 확인한다. 상태 응답만으로 Kafka 발행과 소비를 검증할 수 없다. 아래 명령은 전처리와 저장 프로필의 시작 예시다. 각각 비밀번호를 설정한 별도 셸에서 실행한다.

```bash
LAB_INSTANCE=p1 LAB_PORT=38081 java -jar target/event-lab.jar --spring.profiles.active=prepare
LAB_PORT=38082 java -jar target/event-lab.jar --spring.profiles.active=sink
```

동시에 실행하는 Prepare마다 다른 `LAB_INSTANCE`를 사용한다. 종료 시 각 JVM을 먼저 중단하고 이 디렉터리에서 `docker compose -f compose.yaml down`을 실행한다. Kafka와 PostgreSQL의 데이터 볼륨은 남고 Redis 캐시는 사라진다.

## 실험 통제값

[Spring 설정](src/main/resources/application.yaml)과 [Compose](compose.yaml)에 반영한 초기 가설이다. 단일 브로커와 복제 수 1은 로컬 측정용이며 브로커 장애 시 내구성을 검증할 수 없다.

| 대상 | 기본 조건 | 비교 변수와 관찰 기준 |
| --- | --- | --- |
| Kafka · 39092 | 토픽당 6파티션, acks=all, 멱등 발행 | 파티션 고정 후 배치당 건수, 요청 지연, 버퍼 대기 측정 |
| Producer | 32KB, 5ms, LZ4 | LAB_BATCH, LAB_LINGER_MS, LAB_CODEC를 하나씩 변경. 압축률과 CPU 동시 기록 |
| Consumer | 동시성 3, poll당 최대 250건 | LAB_CONCURRENCY, LAB_POLL, LAB_FETCH_MIN 조절. 처리 시간과 lag 추세 비교 |
| PostgreSQL · 35432 | PostgreSQL 17, 프로세스별 풀 상한 8 | LAB_POOL 변경 전 대기 시간, 일괄 저장 건수, 커밋 지연과 WAL 측정 |
| Redis · 36379 | 256MB, noeviction, 영속화 끔 | LAB_REDIS_TIMEOUT, 캐시 적중률, 명령 수, 메모리와 오류 관찰 |

CPU, 메모리 제한, JVM 옵션, 클라이언트 수, 이벤트 크기, 키 분포, 오류율, 재시작 여부를 각 실행에 기록한다. 로컬에서 부하 생성기와 저장소가 자원을 공유한다는 제약을 결과에 명시한다.
