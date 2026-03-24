# Airflow 3 N종 분석 배치 템플릿

Airflow 3 기준 `airflow.sdk` Task API로 작성한 **Oracle 기반 분석 DAG 템플릿 프로젝트**입니다.

핵심 목표는 아래 5단계 파이프라인을 실무형 구조로 재사용 가능하게 만드는 것입니다.

1. workorder(분석 대상) 조회
2. 분석 파라미터 생성 + workorder 플래그 업데이트
3. 분석 파라미터 기반 데이터 가공 후 타겟 테이블 `MERGE INTO`
4. 차트 생성용 파라미터 생성
5. 차트 파라미터 조회 후 외부 API 호출

## 왜 1 -> 2를 XCom으로 넘기지 않았나?

Airflow 공식 Best Practices는 **XCom은 작은 메시지 전달용**으로만 쓰고, 큰 데이터는 원격 저장소/외부 시스템에 두라고 권장합니다. 따라서 이 템플릿은 `workorder 목록` 자체를 XCom으로 넘기지 않습니다.

대신 아래 패턴을 사용합니다.

- **`prepare_workorders_and_params` 단일 Task**에서
  - workorder 선별
  - 분석 파라미터 생성
  - workorder 플래그 업데이트
  를 **하나의 Oracle 트랜잭션 단위**로 처리
- downstream task에는 **작은 메타데이터(`batch_id`, count 등)** 만 XCom으로 전달
- 실제 대용량 데이터는 Oracle 테이블에서 `batch_id` 기준으로 다시 조회

즉, 질문한 내용에 대한 답은:

- **TaskGroup은 해결책이 아님**: TaskGroup은 UI/구조용 그룹핑이지 데이터 전달 방식을 바꾸지 않습니다.
- **실무적으로는 1+2를 한 Task로 묶거나**, 별도 staging/batch table에 적재 후 **`batch_id`만 XCom**으로 넘기는 패턴이 좋습니다.
- 이 템플릿은 **가장 안전한 기본값으로 1+2를 한 Task로 묶는 방식**을 채택했습니다.

## 프로젝트 구조

```text
.
├── dags/
│   └── analysis_batches.py
├── include/
│   └── analysis_definitions/
│       ├── n001.json
│       └── n002.json
├── sql/
│   ├── n001/
│   └── n002/
├── src/airflow_template/
│   ├── analyses/
│   │   ├── n001/business_logic.py
│   │   ├── n002/business_logic.py
│   │   └── custom_biz/business_logic.py
│   ├── core/
│   │   ├── config.py
│   │   ├── contracts.py
│   │   ├── runtime.py
│   │   └── sql.py
│   ├── integrations/
│   │   ├── chart_api.py
│   │   └── repositories/
│   │       ├── base.py
│   │       ├── oracle.py
│   │       └── postgres.py
│   ├── orchestration/
│   │   ├── dag_factory.py
│   │   └── pipeline.py
│   └── analyses scaffolds and package-specific business logic
├── tests/
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── Makefile
```

## DAG 설계

각 분석 정의 JSON마다 DAG가 1개 생성됩니다.

```text
prepare_workorders_and_params
  -> merge_target_table
  -> generate_chart_params
  -> publish_charts
  -> finalize_batch_status
```

### Task별 역할

- `dags/custom_business_logic_example.py`
  - DagFactory를 쓰지 않고 hand-written DAG로 중간 비즈니스 로직 task를 끼워 넣는 예제
  - `batch_id`를 기준으로 `summarize_business_rules -> apply_priority_rules -> apply_special_override_rules -> validate_parameter_quality` 같은 중간 단계를 추가하는 패턴을 보여줌

- `prepare_workorders_and_params`
  - step 1 + 2 통합
  - workorder 선별 / 분석 파라미터 생성 / 완료 플래그 갱신
  - `batch_id`, `workorder_count`, `parameter_count` 반환
- `merge_target_table`
  - 분석 파라미터를 기준으로 집계/가공 후 타겟 테이블 `MERGE`
- `generate_chart_params`
  - 차트 생성용 요청 파라미터 테이블 생성
- `publish_charts`
  - Oracle에서 `batch_id`로 차트 요청 파라미터를 다시 조회
  - 외부 API에 chunk 단위로 호출
- `finalize_batch_status`
  - 배치 종료 정보/건수/status 마감

## DagFactory vs Custom DAG

### 실전 권장 패키지 구조

- `core/`: 설정, 계약, runtime bind, SQL 렌더링 같은 공통 기반
- `integrations/`: Oracle/Postgres/HTTP 같은 외부 연동
- `orchestration/`: 공통 pipeline, DagFactory, DAG 조립 로직
- `analyses/<analysis_code>/business_logic.py`: N종별 파라미터 규칙, override, 품질 검증
- `sql/<analysis_code>/business/*.sql`: 해당 분석 전용 파라미터 비즈니스 SQL

즉, **SQL만 다른 수준**이면 DagFactory로 가고,
**중간 task 수준의 규칙/검증/override가 생기면 `analyses/<analysis_code>/` 패키지로 분리**하는 구조를 권장한다.

- **DagFactory 적합**: 분석별 차이가 주로 SQL/스케줄/커넥션 설정 수준일 때
- **Custom DAG 적합**: 중간에 규칙 요약, 조건별 override, 품질 검증, 승인 게이트 같은 task를 여러 개 끼워 넣어야 할 때
- 예시는 `dags/custom_business_logic_example.py` + `sql/custom_business_example/`를 참고하면 된다.

## 새 분석 DAG 추가 방법

### 분석별 비즈니스 로직 디렉토리 규칙

비즈니스 로직 뼈대 자동 생성:

```bash
make scaffold-analyses CODES="n003 n004 n005"
# 또는 현재 include/analysis_definitions 기준 일괄 생성
make scaffold-from-configs
```

- 단순 분석: `include/analysis_definitions/n00x.json` + `sql/n00x/*.sql`
- 복잡한 분석: 추가로 `src/airflow_template/analyses/n00x/business_logic.py` + `sql/n00x/business/*.sql`
- hand-written DAG가 필요하면 `dags/analysis_n00x_custom.py`로 분리

추천 흐름:
1. 공통 prepare/merge/chart/finalize는 최대한 재사용
2. 중간 규칙 task만 `analyses/n00x/business_logic.py`로 분리
3. 규칙이 너무 많아 DagFactory가 불편해지면 hand-written DAG로 승격

1. `include/analysis_definitions/n00x.json` 추가
2. `sql/n00x/` 아래 SQL 5~6개 작성
3. Airflow 재기동 또는 DAG refresh

Python DAG 파일을 복붙하지 않고, **config + SQL만 추가**하면 DAG가 늘어나도록 설계했습니다.

## 설정 파일 예시

`include/analysis_definitions/n001.json`

- DAG 메타데이터
- Oracle connection id
- Chart API connection id / endpoint
- SQL 파일 경로
- schema/table 렌더링용 `sql_context`

## SQL 작성 규칙

런타임 bind 변수는 아래 키를 기본 제공받습니다.

- `:analysis_code`
- `:batch_id`
- `:run_id`
- `:logical_date`
- `:data_interval_start`
- `:data_interval_end`
- `:workorder_limit`
- `:target_affected_rows`
- `:chart_request_count`
- `:api_batch_count`

SQL 파일에서는 Jinja 템플릿으로 schema/table prefix를 주입할 수 있습니다.

예:

```sql
SELECT *
FROM {{ source_schema }}.workorder
WHERE analysis_code = :analysis_code
```

## 로컬 실행

```bash
cp .env.example .env
make build
make init
make up
```

Airflow UI/API: <http://localhost:8080>

기본 계정은 `.env`에서 설정합니다.

## Airflow Connections

`.env.example`에 예시를 넣어 두었습니다.

- `AIRFLOW_CONN_ORACLE_ANALYTICS`
- `AIRFLOW_CONN_CHART_API`
- `AIRFLOW_CONN_POSTGRES_ANALYTICS`

실무에서는 `.env` 대신 Secret Backend / Vault / Kubernetes Secret 사용을 권장합니다.

## 테스트

```bash
make test
make compile
```

Airflow가 로컬 Python 환경에 없으면 DAG import 테스트는 자동 skip 됩니다.

## Repository 레이어

- `OracleRepository`: 공통 CRUD/조회/iteration + `call_procedure`, `insert_rows`, `bulk_insert_rows` 지원
- `PostgresRepository`: 공통 CRUD/조회/iteration + `insert_rows`, `copy_expert`, `get_table_primary_key` 지원
- 공통 BaseRepository 기능:
  - `execute`, `execute_many`, `execute_statements`
  - `fetch_one`, `fetch_all`, `fetch_value`, `exists`
  - `iter_rows`, `iter_records`
  - `with repo.transaction() as session:` 형태의 다중 SQL 트랜잭션

## 운영 팁

- `prepare_workorders_and_params`는 **idempotent MERGE / UPDATE** 위주로 작성하세요.
- 재처리가 필요하면 `batch_id` 기준으로 결과를 추적하세요.
- 외부 차트 API는 chunk 호출 + idempotency key(`batch_id`, `chart_request_id`)를 사용하세요.
- 대규모 N종 분석에서는 DAG 수가 많아질 수 있으므로, parsing 속도를 보면서 config 파일을 여러 DAG 파일로 분산하세요.

## 참고 문서

- Airflow 3 public interface: <https://airflow.apache.org/docs/apache-airflow/stable/public-airflow-interface.html>
- Airflow Task SDK API: <https://airflow.apache.org/docs/task-sdk/1.0.6/api.html>
- Airflow best practices: <https://airflow.apache.org/docs/apache-airflow/3.0.2/best-practices.html>
- Airflow Docker compose example: <https://airflow.apache.org/docs/apache-airflow/3.1.8/docker-compose.yaml>
