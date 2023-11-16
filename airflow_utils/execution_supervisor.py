import json
from dataclasses import dataclass
from typing import List, Optional, Tuple


@dataclass
class BaseProblematicTaskInstance:
    dag_id: str
    task_id: str
    run_id: str
    ignorable_run_ids_in_last_60_days: List[str]
    last_acknowledged_problematic_run_id: Optional[str]


def get_previous_problematic_tasks(
        old_raw_storage: dict
) -> Tuple[List[BaseProblematicTaskInstance], List[BaseProblematicTaskInstance]]:
    previous_too_slow_tasks: List[BaseProblematicTaskInstance] = []
    previous_too_fast_tasks: List[BaseProblematicTaskInstance] = []
    print("Old raw storage:")
    print(json.dumps(old_raw_storage))
    if old_raw_storage is not None:
        for task_key in old_raw_storage["too_slow"].keys():
            previous_too_slow_tasks.append(BaseProblematicTaskInstance(
                dag_id=task_key.split("#")[0],
                task_id=task_key.split("#")[1],
                run_id=old_raw_storage["too_slow"][task_key]["last_alerted_run_id"],
                ignorable_run_ids_in_last_60_days=list(map(lambda a: a["run_id"],
                                                           old_raw_storage["too_slow"][task_key][
                                                               "ignorable_run_id_and_date_in_last_60_days"])),
                last_acknowledged_problematic_run_id=old_raw_storage["too_slow"][task_key][
                    "last_acknowledged_problematic_run_id"]
            ))
        for task_key in old_raw_storage["too_fast"].keys():
            previous_too_fast_tasks.append(BaseProblematicTaskInstance(
                dag_id=task_key.split("#")[0],
                task_id=task_key.split("#")[1],
                run_id=old_raw_storage["too_fast"][task_key]["last_alerted_run_id"],
                ignorable_run_ids_in_last_60_days=list(map(lambda a: a["run_id"],
                                                           old_raw_storage["too_fast"][task_key][
                                                               "ignorable_run_id_and_date_in_last_60_days"])),
                last_acknowledged_problematic_run_id=old_raw_storage["too_fast"][task_key][
                    "last_acknowledged_problematic_run_id"]
            ))

    return previous_too_slow_tasks, previous_too_fast_tasks