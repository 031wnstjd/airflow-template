from __future__ import annotations

import json
from typing import Any

from airflow_template.core.contracts import ChartApiConfig


class ChartApiClient:
    def __init__(self, config: ChartApiConfig):
        self.config = config

    def send(self, payload: dict[str, Any]) -> dict[str, Any]:
        from airflow.providers.http.hooks.http import HttpHook

        hook = HttpHook(method=self.config.method, http_conn_id=self.config.http_conn_id)
        headers = {"Content-Type": "application/json", **self.config.headers}
        response = hook.run(
            endpoint=self.config.endpoint,
            data=json.dumps(payload),
            headers=headers,
            extra_options={"timeout": self.config.timeout_seconds},
        )
        response.raise_for_status()
        try:
            return response.json()
        except ValueError:
            return {"status_code": response.status_code, "text": response.text}
