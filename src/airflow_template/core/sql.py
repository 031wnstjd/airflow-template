from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from jinja2 import Environment, StrictUndefined


def render_sql(path: Path, context: Mapping[str, Any] | None = None) -> str:
    template = path.read_text(encoding="utf-8")
    if not context:
        return template

    environment = Environment(undefined=StrictUndefined, autoescape=False, trim_blocks=True, lstrip_blocks=True)
    return environment.from_string(template).render(**context)
