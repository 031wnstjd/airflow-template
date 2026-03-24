FROM apache/airflow:3.1.8

COPY requirements.txt /tmp/requirements.txt
RUN PYTHON_MAJOR_MINOR="$(python - <<'PY'
import sys
print(f'{sys.version_info.major}.{sys.version_info.minor}')
PY
)" \
    && pip install --no-cache-dir \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-${PYTHON_MAJOR_MINOR}.txt" \
        -r /tmp/requirements.txt

ENV PYTHONPATH=/opt/airflow/src
