# Architecture Notes

## XCom boundary

- XCom: `batch_id`, counts, status 같은 **작은 제어 정보만 전달**
- Oracle: workorder 목록, 분석 파라미터, 차트 파라미터 같은 **실데이터 저장소**

## Retry / Idempotency

- `batch_id`는 `analysis_code + run_id` 기반으로 deterministic 하게 생성됩니다.
- 동일 DAG run retry 시 같은 `batch_id`를 사용하므로 SQL은 `MERGE`, `UPSERT`, 상태 갱신 위주로 작성하는 것이 안전합니다.

## Parse-time safety

- DAG parse 시에는 JSON config 로딩만 수행합니다.
- Oracle/HTTP hook import는 task runtime 쪽에서만 수행해 scheduler parse 부하를 줄입니다.

## Config-driven DAG generation

- 반복적인 DAG 복붙 대신 JSON + SQL bundle만 추가
- 분석별 차이는 SQL과 endpoint 설정으로 분리

## Repository layer

- `BaseRepository` + `DatabaseSession`으로 DB-API 공통 동작을 추상화
- 분석 파이프라인은 현재 `OracleRepository`를 사용하지만, 동일한 패턴으로 `PostgresRepository`도 제공
- 필요 시 한 task 안에서 `with repo.transaction() as session:`으로 여러 SQL을 같은 트랜잭션으로 묶을 수 있음

## Production package layout

권장 계층은 아래와 같다.

- `core/`
  - AnalysisConfig, BatchContext, bind/runtime helper, SQL renderer
- `integrations/`
  - Oracle/Postgres repository, external API client
- `orchestration/`
  - 공통 pipeline, DagFactory, DAG 조립 로직
- `analyses/<analysis_code>/`
  - 해당 분석만 아는 parameter rule / override / validation 로직
- `sql/<analysis_code>/business/`
  - 해당 분석 business logic이 사용하는 SQL

이렇게 나누면 공통 코드 수정과 분석별 비즈니스 로직 수정을 분리할 수 있다.
