from dataclasses import dataclass
from typing import List, Optional, Tuple, Callable


@dataclass
class MutedProblematicTaskInstance:
    dag_id: str
    task_id: str
    run_id: str
    alert_muted: bool

@dataclass
class BaseProblematicTaskInstance:
    dag_id: str
    task_id: str
    run_id: str
    ignorable_run_ids_in_last_60_days: List[str]
    last_acknowledged_problematic_run_id: Optional[str]


@dataclass
class ProblematicTaskInstanceWithDurations(BaseProblematicTaskInstance):
    current_duration: float
    average_duration: float
    median_duration: float


@dataclass
class ProblematicTaskInstanceMuteRule:
    dag_id: str
    task_id: str
    should_mute: Callable[[float, float, float, List[ProblematicTaskInstanceWithDurations]], bool]


def get_muted_alert_tis(
        dag_id: str,
        task_id: str,
        problematic_task_ti_dict: dict
) -> List[MutedProblematicTaskInstance]:
    alert_muted_tasks: List[MutedProblematicTaskInstance] = []
    for iri60d in problematic_task_ti_dict["ignorable_run_id_and_date_in_last_60_days"]:
        if iri60d.get("alert_muted") is not None and iri60d.get("alert_muted"):
            alert_muted_tasks.append(
                MutedProblematicTaskInstance(
                    dag_id=dag_id,
                    task_id=task_id,
                    run_id=iri60d["run_id"],
                    alert_muted=True
                )
            )
    return alert_muted_tasks


def get_previous_problematic_tasks(
        old_raw_storage: dict
) -> Tuple[
    List[BaseProblematicTaskInstance],
    List[BaseProblematicTaskInstance],
    List[MutedProblematicTaskInstance]
]:
    """
    Fetches previously saved too slow, too fast and muted tasks from xcom. Returns them

    :param old_raw_storage: dict
        The state we stored in Airflow's Variable storage
    :return: Tuple[
        List[BaseProblematicTaskInstance],
        List[BaseProblematicTaskInstance],
        List[MutedProblematicTaskInstance]
    ]
        too slow, too fast and all muted tasks
    """
    previous_too_slow_tasks: List[BaseProblematicTaskInstance] = []
    previous_too_fast_tasks: List[BaseProblematicTaskInstance] = []

    slow_muted_tis = []
    fast_muted_tis = []

    if old_raw_storage is not None:
        for task_key in old_raw_storage["too_slow"].keys():
            dag_id = task_key.split("#")[0]
            task_id = task_key.split("#")[1]
            slow_muted_tis: List[MutedProblematicTaskInstance] = get_muted_alert_tis(
                dag_id=dag_id,
                task_id=task_key,
                problematic_task_ti_dict=old_raw_storage["too_slow"][task_key]
            )

            previous_too_slow_tasks.append(BaseProblematicTaskInstance(
                dag_id=dag_id,
                task_id=task_id,
                run_id=old_raw_storage["too_slow"][task_key]["last_alerted_run_id"],
                ignorable_run_ids_in_last_60_days=list(map(lambda a: a["run_id"],
                                                           old_raw_storage["too_slow"][task_key][
                                                               "ignorable_run_id_and_date_in_last_60_days"])),
                last_acknowledged_problematic_run_id=old_raw_storage["too_slow"][task_key][
                    "last_acknowledged_problematic_run_id"]
            ))
        for task_key in old_raw_storage["too_fast"].keys():
            dag_id = task_key.split("#")[0]
            task_id = task_key.split("#")[1]
            fast_muted_tis: List[MutedProblematicTaskInstance] = get_muted_alert_tis(
                dag_id=dag_id,
                task_id=task_key,
                problematic_task_ti_dict=old_raw_storage["too_fast"][task_key]
            )
            previous_too_fast_tasks.append(BaseProblematicTaskInstance(
                dag_id=dag_id,
                task_id=task_id,
                run_id=old_raw_storage["too_fast"][task_key]["last_alerted_run_id"],
                ignorable_run_ids_in_last_60_days=list(map(lambda a: a["run_id"],
                                                           old_raw_storage["too_fast"][task_key][
                                                               "ignorable_run_id_and_date_in_last_60_days"])),
                last_acknowledged_problematic_run_id=old_raw_storage["too_fast"][task_key][
                    "last_acknowledged_problematic_run_id"]
            ))

    return previous_too_slow_tasks, previous_too_fast_tasks, slow_muted_tis + fast_muted_tis
