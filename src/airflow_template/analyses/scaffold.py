"""분석 코드별 business logic 패키지/SQL 뼈대를 생성하는 scaffold 도구.

사용 예:
- 특정 코드 직접 지정
  - `python3 -m airflow_template.analyses.scaffold n003 n004`
- 현재 include/analysis_definitions 아래 config를 기준으로 일괄 생성
  - `python3 -m airflow_template.analyses.scaffold --from-configs`
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path

from airflow_template.analyses.base import PROJECT_ROOT, normalize_analysis_code

ANALYSES_ROOT = PROJECT_ROOT / "src" / "airflow_template" / "analyses"
INCLUDE_ROOT = PROJECT_ROOT / "include" / "analysis_definitions"
SQL_ROOT = PROJECT_ROOT / "sql"


@dataclass(frozen=True)
class ScaffoldResult:
    analysis_code: str
    created_files: tuple[Path, ...]
    skipped_files: tuple[Path, ...]


BUSINESS_LOGIC_TEMPLATE = '''"""{analysis_code} 분석 전용 파라미터 비즈니스 로직 뼈대.

이 파일은 scaffold로 생성된 시작점이다.
실전에서는 아래 3단계를 분석 요구사항에 맞게 구체화하면 된다.
- summarize_rules: 어떤 추가 규칙이 필요한 대상이 몇 건인지 집계
- apply_parameter_rules: 실제 aggregation window/method/flag를 수정
- validate_parameter_quality: merge 전 품질 검증
"""

from __future__ import annotations

from collections.abc import Mapping

from airflow_template.analyses.base import SqlBackedAnalysisBusinessLogic, coerce_int
from airflow_template.core.contracts import AnalysisConfig, BatchContext


class {class_name}BatchContext(BatchContext, total=False):
    primary_rule_count: int
    secondary_rule_count: int
    parameter_strategy: str
    rule_applied_rows: int
    quality_gate_passed: bool


class {class_name}(SqlBackedAnalysisBusinessLogic):
    def __init__(self) -> None:
        super().__init__(analysis_code="{analysis_code}")
        self.summarize_rules_sql = self.sql_path("business", "summarize_rules.sql")
        self.apply_rules_sql = self.sql_path("business", "apply_rules.sql")
        self.validate_rules_sql = self.sql_path("business", "validate_rules.sql")

    def summarize_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, object],
        batch: BatchContext,
    ) -> {class_name}BatchContext:
        summary = self.fetch_one(config, context, batch, self.summarize_rules_sql)
        primary_rule_count = coerce_int(summary.get("primary_rule_count"))
        secondary_rule_count = coerce_int(summary.get("secondary_rule_count"))

        if primary_rule_count and secondary_rule_count:
            strategy = "primary-and-secondary"
        elif primary_rule_count:
            strategy = "primary-only"
        elif secondary_rule_count:
            strategy = "secondary-only"
        else:
            strategy = "default"

        return {{
            **batch,
            "primary_rule_count": primary_rule_count,
            "secondary_rule_count": secondary_rule_count,
            "parameter_strategy": strategy,
            "rule_applied_rows": coerce_int(batch.get("rule_applied_rows", 0)),
            "quality_gate_passed": bool(batch.get("quality_gate_passed", False)),
        }}

    def apply_parameter_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, object],
        batch: {class_name}BatchContext,
    ) -> {class_name}BatchContext:
        if coerce_int(batch.get("primary_rule_count", 0)) == 0 and coerce_int(batch.get("secondary_rule_count", 0)) == 0:
            return {{**batch, "rule_applied_rows": 0}}

        applied_rows = self.execute(config, context, batch, self.apply_rules_sql)
        return {{**batch, "rule_applied_rows": applied_rows}}

    def validate_parameter_quality(
        self,
        config: AnalysisConfig,
        context: Mapping[str, object],
        batch: {class_name}BatchContext,
    ) -> {class_name}BatchContext:
        summary = self.fetch_one(config, context, batch, self.validate_rules_sql)
        invalid_parameter_count = coerce_int(summary.get("invalid_parameter_count"))
        missing_required_count = coerce_int(summary.get("missing_required_count"))

        if invalid_parameter_count or missing_required_count:
            raise ValueError(
                "{analysis_code} parameter quality gate failed: "
                f"invalid_parameter_count={{invalid_parameter_count}}, "
                f"missing_required_count={{missing_required_count}}"
            )
        return {{**batch, "quality_gate_passed": True}}


BUSINESS_LOGIC = {class_name}()
'''

SUMMARIZE_RULES_TEMPLATE = '''/*
[용도]
- {analysis_code} batch 내에서 추가 규칙이 필요한 대상 건수를 집계한다.
- 아래 컬럼명(primary_rule_count, secondary_rule_count)은 business_logic.py와 맞춰서 유지한다.

[실무 수정 포인트]
- 어떤 대상이 primary_rule / secondary_rule 대상인지 판별하는 JOIN/CASE 조건
*/
SELECT
  0 AS primary_rule_count,
  0 AS secondary_rule_count
FROM dual
'''

APPLY_RULES_TEMPLATE = '''/*
[용도]
- {analysis_code} 분석 전용 파라미터 규칙을 실제로 적용한다.
- scaffold 직후에는 안전한 no-op 형태로 생성된다.

[실무 수정 포인트]
- aggregation_window / aggregation_method / 기타 파라미터 컬럼 update 로직
- 대상 필터 조건
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.updated_at = p.updated_at
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
   AND 1 = 0
'''

VALIDATE_RULES_TEMPLATE = '''/*
[용도]
- {analysis_code} 파라미터 규칙 적용 후 품질 검증을 수행한다.
- 아래 컬럼명(invalid_parameter_count, missing_required_count)은 business_logic.py와 맞춘다.

[실무 수정 포인트]
- 필수 컬럼 누락 조건
- 허용되지 않는 method/window 값 검증 조건
*/
SELECT
  0 AS invalid_parameter_count,
  0 AS missing_required_count
FROM dual
'''



def scaffold_analysis(analysis_code: str, *, force: bool = False) -> ScaffoldResult:
    """분석 코드 하나에 대한 business logic 패키지와 SQL 뼈대를 생성한다."""
    package_name = normalize_analysis_code(analysis_code)
    class_name = "".join(part.upper() if len(part) <= 3 else part.title() for part in package_name.split("_")) + "ParameterBusinessLogic"

    package_dir = ANALYSES_ROOT / package_name
    sql_dir = SQL_ROOT / analysis_code / "business"

    files_to_create: dict[Path, str] = {
        package_dir / "__init__.py": f'"""{analysis_code} analysis package."""\n',
        package_dir / "business_logic.py": BUSINESS_LOGIC_TEMPLATE.format(
            analysis_code=analysis_code,
            class_name=class_name,
        ),
        sql_dir / "summarize_rules.sql": SUMMARIZE_RULES_TEMPLATE.format(analysis_code=analysis_code),
        sql_dir / "apply_rules.sql": APPLY_RULES_TEMPLATE.format(analysis_code=analysis_code),
        sql_dir / "validate_rules.sql": VALIDATE_RULES_TEMPLATE.format(analysis_code=analysis_code),
    }

    created: list[Path] = []
    skipped: list[Path] = []

    for path, content in files_to_create.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and not force:
            skipped.append(path)
            continue
        path.write_text(content, encoding="utf-8")
        created.append(path)

    return ScaffoldResult(analysis_code=analysis_code, created_files=tuple(created), skipped_files=tuple(skipped))



def load_analysis_codes_from_configs(config_dir: Path = INCLUDE_ROOT) -> list[str]:
    """analysis_definitions JSON에서 analysis_code를 읽어 온다."""
    codes: list[str] = []
    for path in sorted(config_dir.glob("*.json")):
        raw = json.loads(path.read_text(encoding="utf-8"))
        if "analysis_code" in raw:
            codes.append(str(raw["analysis_code"]))
    return codes



def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Scaffold analysis business-logic packages and SQL stubs")
    parser.add_argument("codes", nargs="*", help="analysis codes to scaffold, e.g. n003 n004")
    parser.add_argument(
        "--from-configs",
        action="store_true",
        help="read analysis_code values from include/analysis_definitions/*.json",
    )
    parser.add_argument("--force", action="store_true", help="overwrite existing files")
    return parser



def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    codes = list(args.codes)
    if args.from_configs:
        codes.extend(load_analysis_codes_from_configs())

    normalized_codes: list[str] = []
    for code in codes:
        if code not in normalized_codes:
            normalized_codes.append(code)

    if not normalized_codes:
        parser.error("Provide analysis codes or use --from-configs")

    for code in normalized_codes:
        result = scaffold_analysis(code, force=args.force)
        print(f"[analysis={result.analysis_code}]")
        for path in result.created_files:
            print(f"  created: {path.relative_to(PROJECT_ROOT)}")
        for path in result.skipped_files:
            print(f"  skipped: {path.relative_to(PROJECT_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
