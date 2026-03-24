"""분석 코드별 비즈니스 로직 모듈을 위한 공통 베이스.

실전에서는 N001/N002/... 마다 파라미터 생성 규칙이 달라질 수 있다.
이때 공통 pipeline은 유지하되, 분석별 business logic은 `analyses/<analysis_code>/`에 모은다.

이 베이스 클래스는 다음을 공통화한다.
- batch_id / run_id bind 생성
- SQL 템플릿 렌더링
- OracleRepository 호출
- business SQL 경로 해석
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from airflow_template.core.config import build_sql_template_context
from airflow_template.core.contracts import AnalysisConfig, BatchContext
from airflow_template.core.runtime import build_bind_variables
from airflow_template.core.sql import render_sql
from airflow_template.integrations.repositories.oracle import OracleRepository

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class SqlBackedAnalysisBusinessLogic:
    """SQL + Repository 중심 business logic 구현을 돕는 베이스 클래스.

    매개변수:
    - analysis_code: 실제 분석 코드
    - sql_directory_name: business SQL이 저장된 디렉토리명. 생략 시 analysis_code 사용
    """

    analysis_code: str
    sql_directory_name: str

    def __init__(
        self,
        analysis_code: str,
        *,
        sql_directory_name: str | None = None,
    ):
        self.analysis_code = analysis_code
        self.sql_directory_name = sql_directory_name or analysis_code

    def sql_path(self, *parts: str) -> Path:
        """`sql/<directory>/...` 하위 파일 경로를 만든다."""
        return PROJECT_ROOT.joinpath("sql", self.sql_directory_name, *parts)

    def repo(self, config: AnalysisConfig) -> OracleRepository:
        """분석 설정에 연결된 Oracle connection id로 repository를 생성한다."""
        return OracleRepository(config.oracle_conn_id)

    def binds(self, config: AnalysisConfig, context: Mapping[str, Any], batch: BatchContext) -> dict[str, Any]:
        """현재 분석 실행에 필요한 공통 bind 변수를 만든다."""
        return build_bind_variables(config, context, batch)

    def sql_context(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
    ) -> dict[str, Any]:
        """Jinja SQL 렌더링용 context를 구성한다."""
        return build_sql_template_context(config, self.binds(config, context, batch))

    def fetch_one(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
        sql_path: Path,
    ) -> dict[str, Any]:
        """현재 batch 기준으로 SQL 한 건 조회를 수행한다."""
        binds = self.binds(config, context, batch)
        return self.repo(config).fetch_one(render_sql(sql_path, build_sql_template_context(config, binds)), binds)

    def execute(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
        sql_path: Path,
    ) -> int:
        """현재 batch 기준으로 SQL 실행을 수행한다."""
        binds = self.binds(config, context, batch)
        return self.repo(config).execute(render_sql(sql_path, build_sql_template_context(config, binds)), binds)



def coerce_int(value: Any) -> int:
    """mypy/런타임 모두 안전하게 int 값으로 정규화한다."""
    if value is None:
        return 0
    return int(value)



def normalize_analysis_code(analysis_code: str) -> str:
    """분석 코드를 Python package 이름으로 안전하게 변환한다."""
    return analysis_code.strip().lower().replace("-", "_").replace(" ", "_")
