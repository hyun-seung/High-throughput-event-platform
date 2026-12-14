# Kafka 처리량 실험을 로컬에서 시작하기

같은 부하에서 Kafka 접수량, PostgreSQL 고유 완료량, 지연과 적체가 어떻게 달라지는지 확인한다. [설계와 장애 경계](ARCHITECTURE.md)를 읽고 [첫 구현 과제](NEXT.md)부터 진행한다.

Java 21 API·Prepare·Sink, 독립 인프라, 정합성·장애 검증 도구와 고정 도착률 부하 도구를 제공한다. 기존 서비스와 독립된 Maven 프로젝트이며 루트의 기본 빌드에는 포함되지 않는다. 현재 안정 구간 판정은 [기준선과 상위 부하](BASELINE.md), 최초 비교 이력은 [초기 측정](RESULTS.md)에 남긴다. 합성 실험의 단계 목표는 접수·고유 완료 각각 20,000 TPS다.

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

## 이벤트와 재현 검증

`POST /runs/{runId}/events/{eventId}`는 UUID 두 개와 1~65,536바이트 본문을 받는다. 브로커 ACK 뒤 202, 진행 중 발행 슬롯 포화 시 429, 발행 실패·결과 불명 시 503을 반환한다. 503은 미기록을 보장하지 않으므로 같은 ID·같은 본문으로 재시도한다. 빈 본문·잘못된 UUID는 400, 큰 본문은 413이다. 기본 슬롯은 512(`LAB_SLOTS`)이며 본문을 읽기 전에 확보한다. Tomcat 연결 읽기의 유휴 타임아웃은 5초다.

다음 명령은 이 디렉터리에서 실행한다. Python 3 표준 라이브러리와 JDK 21을 사용하며 별도 Python 패키지는 필요 없다. API·Prepare·Sink를 직접 띄운 상태에서는 실행하지 않는다. 인프라 검증은 실험 전용 Compose 프로젝트를 재기동하며 두 데이터 볼륨을 보존한다.

```bash
bash verify-infra.sh
python3 verify.py
python3 verify-cache.py
python3 benchmark.py --runtime docker --setting LAB_HTTP_CLIENT=nio --rates 1000 --seconds 10 --warm 30 --repeat 3
```

`verify.py`는 1,000+100+10 조건, 소비 전 쌓인 중복·충돌, 원본 커밋 직후 강제 종료, 출력 ACK 후 Kafka 트랜잭션 중단, 이력 커밋 직후 강제 종료, 부하 중 소비 그룹 가입·탈퇴를 검증한다. 종료는 `Runtime.halt(91)`이며 종료 훅을 실행하지 않는다. 중단 출력은 `read_uncommitted`와 `read_committed`로 각각 읽어 대조한다. `verify-cache.py`는 Redis 미적재·잘못된 값·장애의 DB 대체 조회와 재시작 후 영속 중복 판정을 확인한다.

검증마다 실행 JAR 사본, 전송 시도·상태, 로그와 결과를 Git에서 제외한 `.test-results/`에 남긴다. 실행 중 재빌드해도 해당 검증은 고정 사본을 사용한다. DB 비밀번호는 환경변수로만 전달한다. 로컬 `.env`를 사용하면 권한을 600으로 두고 `set -a`, `source .env`, `set +a`로 현재 셸에 읽는다. 공개 문서나 로그에 비밀번호를 넣지 않는다.

개별 실행의 원본 바이트·해시·완료 해시·충돌 입력 식별자와 소비 적체는 다음 명령으로 다시 대조한다. ID는 부하 도구가 만드는 결정적 합성 ID이며 `check`의 건수는 0부터 시작하는 고유 이벤트 수다.

```bash
bash driver.sh check <run-UUID> <고유-건수> <충돌-건수>
bash driver.sh lag
bash driver.sh load 1000 5 .test-results/manual-load
```

부하는 1KiB의 결정적 의사 난수 본문과 균등하게 분산되는 UUID 키를 사용한다. 준비 이벤트 200개를 별도 실행 ID로 완료한 후 측정한다. 부하 발생이 100ms보다 늦거나 진행 중 요청 512개를 채우면 해당 예정 요청을 미발생으로 집계한다. 전송 시도는 재시도 없이 기록한다. 응답과 고유 완료 TPS는 같은 도착 구간에서 계산하며, 종료 뒤 완료와 적체 해소는 별도 기록한다. 완료 지연은 최초 전송 시도부터 커밋된 행을 외부 JDBC 연결로 처음 확인할 때까지다. 50ms 폴링·쿼리 시간이 포함된다.

`perf.py`는 6파티션·역할별 한 JVM·소비 동시성 3을 고정하고 짧은 단계 부하를 두 번씩 반복한다. 미발생·오류, 최근 4개 1초 표본의 지속적인 ACK-완료 차이 증가, 또는 1초를 넘는 종료 후 지연이 있으면 부하 상승을 멈춘다. 차이 증가는 완료 관측 지연도 포함하는 보수적인 적체 지표다. 배치 64KB, linger 0ms, fetch 최소 32KB는 각각 기본값에서 하나만 바꾸고, 정책 DB 조회와 Redis 우선 조회를 비교한 뒤 기본값으로 복귀해 시간 경과 영향을 확인한다. `LAB_POLICY=off`는 조회 없음, `db`와 `redis`는 같은 게시된 합성 정책 revision 1을 배치당 한 번 확인한다. 비활성·미등록 정책은 통과시키지 않는다. 토큰 버킷과 입장 제한 비용은 아직 구현하지 않았다.

`lab.processing.batch`는 DB 커밋과 출력 발행 ACK까지의 성공 배치 시간이며 Prepare의 Kafka 트랜잭션 최종 커밋 시간은 제외한다. `lab.db.batch`는 DB 커밋까지 포함한다. 배치 평균 시간·평균 건수·건당 환산을 구분하고 Kafka 클라이언트, Hikari 풀, 정책 조회 메트릭과 자원 표본을 함께 보관한다. AP별 독립 최대 수용량을 측정하는 도구는 아니다.

## 안정 구간과 비용 분리

최신 프로토콜 4의 정의와 실제 LZ4↔무압축 결과는 [계측 분리와 압축 비교](CODEC-COMPARISON.md)를 따른다. Producer 성공 콜백·HTTP 202 수신·JDBC 고유 완료를 같은 단조 시계 창에서 구분한다.

`benchmark.py`는 같은 실행 ID의 흐름을 준비 구간부터 계속 전송한다. 준비 뒤 공통 시간 창에서 Producer 성공 콜백, 클라이언트 HTTP 202 수신과 PostgreSQL 고유 완료를 각각 센다. 준비 중 들어온 이벤트라도 측정 창 안에서 완료되면 해당 창의 처리량에 포함하며, 잔여량 변화도 함께 기록한다. 새 실행을 빈 상태로 시작하는 초기 5초 시험과 단순 개선 비율로 비교하지 않는다.

```bash
# 실제 PostgreSQL 저장·롤백 시험까지 포함한다. 인프라 준비 후 실행한다.
LAB_STORE_TEST=true ../mvnw -f pom.xml verify
python3 benchmark.py --runtime docker --setting LAB_HTTP_CLIENT=nio --rates 1000,3000,5000,10000,20000 --warm 30 --seconds 10 --repeat 3
# 한 변수 대조 예시. 다른 설정은 기본값을 유지한다.
python3 benchmark.py --runtime docker --setting LAB_HTTP_CLIENT=nio --rates 3000 --repeat 2 --warm 30 --setting LAB_DB_WRITE=unnest
python3 benchmark.py --runtime docker --setting LAB_HTTP_CLIENT=nio --rates 1000 --modes off,process-all,process-pending --repeat 2 --warm 30
```

Docker 실행은 고정 JAR을 별도 로컬 이미지에 넣고 AP·Kafka·DB·발생기에 CPU·메모리 상한을 적용한다. API는 3코어·힙 512MiB, Prepare/Sink는 각각 1.5코어·힙 256MiB다. 자세한 조건은 [실행 구성](compose.runtime.yaml)에 있다. 다른 Compose 프로젝트는 변경하지 않는다. 물리 호스트와 Docker VM 자원은 공유하므로 전용 하드웨어 격리라고 해석하지 않는다.

발생기와 관측기는 별도 JVM을 사용한다. 관측기는 실제 전송된 ID를 진행 기록으로 받아 미완료 ID만 조회하며, 이미 본 ID와 미발생 ID는 재조회하지 않는다. 진행 기록은 50ms, 조회는 기본 50ms 주기이므로 완료 지연에 두 주기·쿼리·스케줄링 지연이 포함된다. 커밋 시각의 정밀 측정이나 DB 행 생성 시각의 대체가 아니다. 컨테이너 내부에서 진행 상태를 교환하고 측정 후 결과만 호스트로 복사해 파일 공유 비용을 경로에서 제외한다.

`LAB_HTTP_CLIENT=nio`는 로컬 HTTP 전용 선택지로, 재시도·파이프라이닝 없이 완성된 빈 HTTP 응답만 계수한다. 기본 JDK 클라이언트와 같은 요청·슬롯·정합성 검사를 사용한다. TLS나 실제 외부 서비스 부하 도구로 사용하지 않는다. `--echo --modes off --setting LAB_HTTP_CLIENT=nio`로 발생기와 시험 서버 경로를 확인할 수 있다.

`LAB_OBSERVATION=off`는 관측 비용 대조군으로, 실시간 완료 TPS를 제공하지 않는다. `inline-all`은 발생기 JVM에서 전체 완료 ID를, `process-all`은 별도 JVM에서 전체 ID를 읽는다. `process-pending`이 기본 관측기다. `--echo --modes off`는 Kafka·DB 없는 HTTP 시험 서버로 발생기 경로를 점검한다. 그 ACK를 Kafka 접수 TPS로 계산하지 않는다.

짧은 안정 판정은 측정 구간 미발생·오류 0, Producer 콜백·HTTP 202·관측 완료 각각 목표의 99% 이상, 접수-완료 차이 증가 제한, 콜백 관측률 100%·시계 검증·관측창 유효·실효 codec 확인, 종료 후 lag 0과 원본·완료·해시 대조 통과다. 경계 수집은 예열 뒤 세 AP에서 동시에 시작하며 요청 지연 100ms·응답 250ms를 넘으면 관측창을 무효 처리한다. 실제 TPS·1초별 완료·잔여량을 모두 기록하며, 장시간 안정성이나 AP의 독립 최대 수용량을 뜻하지 않는다. 실패한 단계에서 더 높은 부하로 올리지 않는다.

`LAB_DB_WRITE=unnest`는 배열을 단일 INSERT로 전달하고 기존의 별도 SELECT·키/해시 비교·DB 선커밋을 유지한다. `LAB_HTTP_ENGINE=servlet`은 같은 발행·슬롯 로직을 사용해 빈 비동기 응답의 MVC 재디스패치를 줄이는 비교 경로다. 기본값 `jdbc`·`mvc`와 기능 계약을 공유하며, 효과는 조건을 고정해 비교한다. 본문 최대 크기와 202·429·503 의미는 같다.

`perf.py`와 `driver.sh load`는 최초 cohort 시험을 재현하는 도구다. 최신 기준선에는 `benchmark.py`와 `driver.sh measure`를 사용한다. `.test-results/`에는 고정 JAR·이미지 해시·구간별 메트릭·발생/관측 CPU·호스트 압력·컨테이너 자원·전송 목록이 남는다. 실행 ID가 메트릭 라벨에 들어가면 검증을 실패시킨다. 공개 점검은 [공개 범위 기록](PUBLICATION.md)을 따른다.

## 기존 기록 분석

[병목 우선순위](BOTTLENECKS.md)는 기존 전송 목록·메트릭을 재계산한 결과다. 로컬 원시 기록이 있으면 다음 명령으로 분석 CSV를 재생성한다. 서비스나 컨테이너를 실행하지 않는다.

```bash
python3 analyze-recordings.py --output measurements/2026-12-14-bottlenecks.csv
```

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

## 무압축 반복과 지연 진단

최신 [3,000 TPS 반복·긴 지연 분석](UNCOMPRESSED-REPRO.md)은 압축 대조와 분리한다. 무압축 선택은 이 합성 본문의 낮은 할당 비용에 근거하며 모든 데이터에서 더 빠르다는 뜻은 아니다. 다음 명령은 독립 실험 디렉터리에서 실행한다.

```bash
python3 benchmark.py --runtime docker --setting LAB_HTTP_CLIENT=nio --setting LAB_CODEC=none --rates 3000 --warm 30 --seconds 10 --repeat 5
python3 benchmark.py --runtime docker --diagnostic --setting LAB_HTTP_CLIENT=nio --setting LAB_CODEC=none --rates 3000 --warm 30 --seconds 10 --repeat 3
```

`--diagnostic`는 별도 프로파일이다. API 메트릭·broker JMX·API/broker JFR·cgroup/VM pressure를 수집하고 결과에 `diagnostic=true`, `baseline_candidate=false`를 기록한다. 이때 TPS는 진단 비용이 포함되어 기준선과 합치지 않는다. JMX는 로컬 루프백 39999에만 게시하고, 실험 broker를 재기동해 활성화한다. 종료 시 전용 API/Prepare/Sink를 멈추고 JFR을 복사한 뒤 전용 broker를 기본 설정으로 복원한다. 다른 Compose 프로젝트와 데이터 볼륨은 조작하지 않는다.

실험을 끝낸 뒤 전용 런타임 AP 컨테이너까지 정리할 때는 이 디렉터리에서 `docker compose -f compose.yaml down --remove-orphans`를 실행한다. 이 실험 프로젝트의 컨테이너·네트워크를 정리하며 데이터 볼륨은 보존한다.

JMX는 고정 숫자 속성만 조회한다. JFR의 초기 환경변수·시스템 속성 이벤트는 비활성화하며 원시 기록은 `.test-results/`에만 보관한다. 콜백 앞 지연은 producer 대기·broker·Sender 스케줄링을 포함하므로 JMX의 집계 최대값을 특정 HTTP 요청의 실행 시간으로 치환하지 않는다. JFR의 단순 park나 socket 대기도 병목이라고 단정하지 않는다.

다음 오프라인 명령은 부하와 동시에 실행하지 않는다. 원시 ID 대신 집계값만 CSV로 내보내며 요청 건수·미발생·각 p99를 원시 전송 목록과 대조한다.

```bash
python3 analyze-tail.py .test-results/<기준선> .test-results/<진단> .test-results/<대조> --out measurements/<집계>.csv
java -Xmx128m tools/JfrProbe.java .test-results/<진단>/api.jfr > .test-results/<진단>/api-events.jsonl
java -Xmx128m tools/JfrProbe.java .test-results/<진단>/broker.jfr > .test-results/<진단>/broker-events.jsonl
python3 analyze-diagnostics.py .test-results/<진단> --out measurements/<진단집계>.csv
```

JFR 투영 도구는 스트리밍으로 고정 이벤트의 숫자·스레드·제한된 스택만 읽는다. 대형 전체 JSON 변환은 필요 없다. pressure 집계는 공통 창 안의 첫/마지막 표본 사이를 사용하고 실제 길이를 보존한다. JMX 최대값은 broker 시작 이후의 값이므로 창 이전 값과 함께 남긴다.
