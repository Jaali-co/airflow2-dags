"""DAG scaffold audit-test-vigie — Variable.get + vault refs."""
from datetime import datetime
from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "_shared"))
from vigie_vars import resolve_vault_refs, flatten_env

cfg = resolve_vault_refs(Variable.get("audit_test_vigie_cfg", default_var={}, deserialize_json=True))

with DAG(
    dag_id="audit_test_vigie_main",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["audit-test-vigie", "vigie"],
) as dag:
    BashOperator(task_id="hello", bash_command="echo ok", env=flatten_env(cfg))
