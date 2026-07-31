from __future__ import annotations
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException

from operator360.utils.pipeline_status import (
    LAYER1_DAG_IDS,
    LAYER2_DAG_ID,
    LAYER3_DAG_ID,
    DAG_ID_TO_CATEGORY,
    read_layer_status,
    compute_category_verdicts,
)

logger = logging.getLogger(__name__)


def _log_category_diagnostics(layer_name: str, category: str, dag_id: str, entries: list) -> None:
    """Logs exactly which task(s) caused `category` to be marked invalid in
    this layer, with the error, its type, and a direct link to that task
    instance's Airflow log - so a failure can be diagnosed from judge_layer1/
    judge_layer2's own log without hunting through the child DAG."""
    failed = [e for e in entries if e.get("status") == "failed"]
    if failed:
        for e in failed:
            logger.error(
                "%s FAILURE - category=%s dag=%s task=%s try=%s error_type=%s error=%s | log: %s",
                layer_name, category, dag_id, e.get("task_key"), e.get("try_number"),
                e.get("error_type"), e.get("error"), e.get("log_url"),
            )
    else:
        logger.error(
            "%s - category=%s (dag=%s) marked INVALID with no reported failures (%d status entries seen). "
            "Likely a task that never reported status at all - crashed, OOM-killed, or timed out before it "
            "could write its result (or an S3 outage during the write itself).",
            layer_name, category, dag_id, len(entries),
        )


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "execution_timeout": timedelta(minutes=20),
    "email": ["techexe16.yp25@uidai.net.in"],
    "email_on_failure": True,
    "retries": 0,
}

# At most this many Layer-1 DAGs are ever in flight at once, to cap Trino
# load - the rest queue up in batches instead of firing all together.
LAYER1_MAX_PARALLEL = 2

# The 20-minute default_args timeout above is for this DAG's own lightweight
# judge/gate tasks. The trigger tasks below wait on an *entire* child dag_run
# (which can itself contain many sequential feature/score tasks, each
# individually capped at 20 min) so they get a longer explicit ceiling
# instead of inheriting the 20-minute default - tune this once you've seen
# real run durations.
LAYER_WAIT_TIMEOUT = timedelta(minutes=90)

# The manager runs every hour (so hourly-cadence features, e.g. inside
# work_category_feature, actually run every hour) but only promotes results
# to Layer 2/3 once a day, at this IST hour.
LAYER1_PROMOTION_HOUR = 6


def _batched(seq, size):
    return [seq[i:i + size] for i in range(0, len(seq), size)]


# The manager is the sole trigger for every Layer 1/2/3 DAG - each of those
# has schedule=None and only ever runs when triggered from here.
with DAG(
    dag_id="controller_pipeline",
    default_args=default_args,
    description="Layered orchestrator: Layer 1 feature DAGs (hourly) -> Layer 2 instance scoring -> Layer 3 category scoring (both once/day)",
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["controller", "orchestration"],
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule="all_done")

    # Fires on genuine trigger/infra failures (e.g. can't reach the
    # scheduler). Partial feature/category failure is NOT routed here - that
    # is handled by the judge_* steps and simply narrows valid_categories.
    fail_handler = EmptyOperator(task_id="fail_handler", trigger_rule="one_failed")

    pipeline_run_id_tpl = "{{ run_id }}"

    def _compute_run_mode(**context):
        """Decides whether this hourly tick is the once-a-day 'promotion'
        run. Layer 1 fires every tick regardless (for hourly-cadence
        features); only a promotion tick proceeds past Layer 1 into
        judgement + Layer 2/3."""
        logical_dt = context["data_interval_start"]
        ist_hour = logical_dt.astimezone(ZoneInfo("Asia/Kolkata")).hour
        is_daily_run = ist_hour == LAYER1_PROMOTION_HOUR
        context["ti"].xcom_push(key="is_daily_run", value=is_daily_run)
        return is_daily_run

    compute_run_mode = PythonOperator(task_id="compute_run_mode", python_callable=_compute_run_mode)

    # ---------------- Layer 1: feature DAGs (batched, max LAYER1_MAX_PARALLEL at once) ----------------
    layer1_triggers = []
    for child_dag_id in LAYER1_DAG_IDS:
        t = TriggerDagRunOperator(
            task_id=f"trigger_layer1_{child_dag_id}",
            trigger_dag_id=child_dag_id,
            conf={
                "pipeline_run_id": pipeline_run_id_tpl,
                "is_daily_run": (
                    "{{ 'true' if ti.xcom_pull(task_ids='compute_run_mode', key='is_daily_run') else 'false' }}"
                ),
            },
            execution_timeout=LAYER_WAIT_TIMEOUT,
            wait_for_completion=True,
            deferrable=True,
            poke_interval=30,
            reset_dag_run=True,
            # A Layer-1 dag_run ending in Airflow "failed" state (because one
            # feature among many failed) must NOT hard-fail this trigger task
            # - the judge_layer1 step below makes that call itself, at
            # category granularity, from the S3 status records.
            allowed_states=["success", "failed"],
            failed_states=[],
        )
        layer1_triggers.append(t)
        t >> fail_handler

    layer1_batches = _batched(layer1_triggers, LAYER1_MAX_PARALLEL)
    compute_run_mode >> layer1_batches[0]
    for i in range(len(layer1_batches) - 1):
        layer1_batches[i] >> layer1_batches[i + 1]

    def _gate_promotion(**context):
        is_daily_run = context["ti"].xcom_pull(task_ids="compute_run_mode", key="is_daily_run")
        if not is_daily_run:
            raise AirflowSkipException(
                "Not the daily promotion hour - Layer 1 ran for hourly-cadence features only, "
                "skipping judgement and Layer 2/3 this tick"
            )

    gate_promotion = PythonOperator(task_id="gate_promotion", python_callable=_gate_promotion)
    layer1_batches[-1] >> gate_promotion

    def _judge_layer1(**context):
        ti = context["ti"]
        run_id = context["run_id"]
        valid_categories = []
        layer1_results = {}
        for child_dag_id in LAYER1_DAG_IDS:
            entries = read_layer_status(run_id, child_dag_id)
            verdicts = compute_category_verdicts(entries)
            category = DAG_ID_TO_CATEGORY[child_dag_id]
            is_valid = bool(verdicts.get(category))
            layer1_results[category] = {"valid": is_valid, "reported_features": len(entries)}
            if is_valid:
                valid_categories.append(category)
            else:
                _log_category_diagnostics("Layer1", category, child_dag_id, entries)
        logger.info("Layer1 judgement complete - valid categories: %s", valid_categories or "NONE")
        ti.xcom_push(key="valid_categories", value=valid_categories)
        ti.xcom_push(key="layer1_results", value=layer1_results)
        return valid_categories

    judge_layer1 = PythonOperator(
        task_id="judge_layer1",
        python_callable=_judge_layer1,
    )
    gate_promotion >> judge_layer1

    def _gate_after_layer1(**context):
        valid_categories = context["ti"].xcom_pull(task_ids="judge_layer1", key="valid_categories") or []
        if not valid_categories:
            raise AirflowSkipException("No categories passed Layer 1 - skipping Layer 2 and Layer 3")

    gate_after_layer1 = PythonOperator(task_id="gate_after_layer1", python_callable=_gate_after_layer1)

    # ---------------- Layer 2: instance scoring ----------------
    trigger_layer2 = TriggerDagRunOperator(
        task_id="trigger_layer2",
        trigger_dag_id=LAYER2_DAG_ID,
        conf={
            "pipeline_run_id": pipeline_run_id_tpl,
            "valid_categories": "{{ ti.xcom_pull(task_ids='judge_layer1', key='valid_categories') | tojson }}",
        },
        execution_timeout=LAYER_WAIT_TIMEOUT,
        wait_for_completion=True,
        deferrable=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success", "failed"],
        failed_states=[],
    )
    trigger_layer2 >> fail_handler

    def _judge_layer2(**context):
        ti = context["ti"]
        run_id = context["run_id"]
        layer1_valid = ti.xcom_pull(task_ids="judge_layer1", key="valid_categories") or []
        entries = read_layer_status(run_id, LAYER2_DAG_ID)
        verdicts = compute_category_verdicts(entries)
        entries_by_category = {}
        for e in entries:
            entries_by_category.setdefault(e.get("category"), []).append(e)
        # A category must have been valid coming out of Layer 1 AND succeed
        # in Layer 2 to survive to Layer 3.
        valid_categories = []
        for category in layer1_valid:
            if verdicts.get(category):
                valid_categories.append(category)
            else:
                _log_category_diagnostics("Layer2", category, LAYER2_DAG_ID, entries_by_category.get(category, []))
        logger.info("Layer2 judgement complete - valid categories: %s", valid_categories or "NONE")
        ti.xcom_push(key="valid_categories", value=valid_categories)
        ti.xcom_push(key="layer2_results", value=verdicts)
        return valid_categories

    judge_layer2 = PythonOperator(
        task_id="judge_layer2",
        python_callable=_judge_layer2,
        trigger_rule="all_done",
    )

    def _gate_after_layer2(**context):
        valid_categories = context["ti"].xcom_pull(task_ids="judge_layer2", key="valid_categories") or []
        if not valid_categories:
            raise AirflowSkipException("No categories passed Layer 2 - skipping Layer 3")

    gate_after_layer2 = PythonOperator(task_id="gate_after_layer2", python_callable=_gate_after_layer2)

    # ---------------- Layer 3: category scoring ----------------
    trigger_layer3 = TriggerDagRunOperator(
        task_id="trigger_layer3",
        trigger_dag_id=LAYER3_DAG_ID,
        conf={
            "pipeline_run_id": pipeline_run_id_tpl,
            "valid_categories": "{{ ti.xcom_pull(task_ids='judge_layer2', key='valid_categories') | tojson }}",
        },
        execution_timeout=LAYER_WAIT_TIMEOUT,
        wait_for_completion=True,
        deferrable=True,
        poke_interval=30,
        reset_dag_run=True,
        allowed_states=["success", "failed"],
        failed_states=[],
    )
    trigger_layer3 >> fail_handler

    # ---------------- Wiring ----------------
    start >> compute_run_mode
    judge_layer1 >> gate_after_layer1 >> trigger_layer2
    trigger_layer2 >> judge_layer2 >> gate_after_layer2 >> trigger_layer3
    trigger_layer3 >> end
    fail_handler >> end
