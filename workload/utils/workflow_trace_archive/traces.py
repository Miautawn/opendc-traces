from pathlib import Path

import numpy as np
import pandas as pd

from .classes import MockHardwareSpecs, WTAPaths
from .graph import calculate_latest_start_times, create_graph
from .io import extract_wta_zip, remove_wta_trace


def calculate_workflow_task_deadlines(df: pd.DataFrame) -> pd.Series:
    graph = create_graph(df)
    lst = calculate_latest_start_times(graph)

    df["lst"] = df["id"].map(lst)
    df["deadline"] = (df["lst"] + df["submission_time"]).astype(int)

    return df["deadline"]


def generate_opendc_tasks(trace_paths: WTAPaths) -> pd.DataFrame:
    start_time = int(pd.to_datetime("2021-01-02", utc=True).timestamp() * 1000)

    tasks_df = pd.read_parquet(trace_paths.TASKS).reset_index(drop=True)
    workflows_df = pd.read_parquet(trace_paths.WORKFLOWS).reset_index(drop=True)

    # STEP 1: set submission time that of the parent workflow
    tasks_df["submission_time"] = (
        tasks_df["workflow_id"].map(workflows_df.set_index("id")["ts_submit"])
        + start_time
    )

    # STEP 2: add duration
    tasks_df["duration"] = tasks_df["runtime"]  # already in ms

    # STEP 3: add mem_capacity
    # NOTE: memory requests only exist in some traces - we'll use a sensible random imputation for others
    nan_mem_mask = tasks_df["memory_requested"] == -1
    tasks_df.loc[~nan_mem_mask, "mem_capacity"] = (
        tasks_df.loc[~nan_mem_mask, "memory_requested"] / 1000 / 1000
    )  # convert B to MB

    random_mem_values_mb = np.random.randint(
        10, 10000, size=nan_mem_mask.sum()
    )  # in MB
    tasks_df.loc[nan_mem_mask, "mem_capacity"] = random_mem_values_mb
    tasks_df["mem_capacity"] = tasks_df["mem_capacity"].astype(int)

    # STEP 4: add cpu_count & cpu_capacity
    # this is pretty difficult as different traces use different "resources"
    # e.g. some use cores, some use cpus, others use "cpu-time".
    # We'll use 3 cases: CPU (i.e. utilization), core (i.e. count) and cpu-time (i.e. time * average cpu utilization)
    # We'll be using a mock machine specs to base the task cpu_count and cpu_capacity off of

    # NOTE: we assume that every task has the same requested resource type (which is true for a large case of traces in WTA)
    # I haven't observed any traces with mixed resource types per task, but this would need to be handled if that were the case

    task_resource = str(tasks_df.iloc[0]["resource_type"]).lower()

    if task_resource in "thread":
        should_randomize = False
    else:
        should_randomize = bool(tasks_df["resource_used"].max() < 0)

    if not should_randomize:
        if task_resource == "cpu-time":
            # cpu-time is in ms of cpu usage, so we can estimate core count by dividing by duration
            # the avg_cpu_usage should be anything from 0% to 1600% (16 cores fully used)
            avg_cpu_usage = (
                tasks_df["resource_used"] * 1000 / tasks_df["runtime"]
            ).clip(lower=0, upper=MockHardwareSpecs.CPU_CORES)

            tasks_df["cpu_count"] = np.ceil(avg_cpu_usage)
            tasks_df["cpu_capacity"] = MockHardwareSpecs.CPU_CAPACITY * avg_cpu_usage

        if task_resource == "core":
            # core is in number of cores requested
            tasks_df["cpu_count"] = np.ceil(
                tasks_df["resource_used"].clip(
                    lower=1, upper=MockHardwareSpecs.CPU_CORES
                )
            )
            tasks_df["cpu_capacity"] = (
                tasks_df["cpu_count"] * MockHardwareSpecs.CPU_CAPACITY
            )

        if task_resource == "cpu":
            # we assume this is the % of total cpu utilization
            avg_cpu_usage = tasks_df["resource_used"].clip(lower=1, upper=100) / 100
            tasks_df["cpu_count"] = np.ceil(avg_cpu_usage * MockHardwareSpecs.CPU_CORES)
            tasks_df["cpu_capacity"] = (
                avg_cpu_usage
                * MockHardwareSpecs.CPU_CORES
                * MockHardwareSpecs.CPU_CAPACITY
            )

        if task_resource == "thread":
            tasks_df["cpu_count"] = 1
            tasks_df["cpu_capacity"] = int(
                MockHardwareSpecs.CPU_CAPACITY / MockHardwareSpecs.CPU_CORES
            )

    if should_randomize:
        tasks_df["cpu_count"] = np.random.randint(1, 5, size=len(tasks_df))
        tasks_df["cpu_capacity"] = (
            tasks_df["cpu_count"] * MockHardwareSpecs.CPU_CAPACITY
        )

    tasks_df["cpu_count"] = tasks_df["cpu_count"].astype(int)
    tasks_df["cpu_capacity"] = tasks_df["cpu_capacity"].astype(int)

    # STEP 5: add parents & children
    # already exist as arrays in the dataframe

    # STEP 6: add deferrable
    tasks_df["deferrable"] = True

    # STEP 7: add deadline
    tasks_df["deadline"] = (
        tasks_df.groupby("workflow_id")
        .apply(calculate_workflow_task_deadlines, include_groups=False)
        .reset_index(drop=True, level=0)
    )

    return tasks_df[
        [
            "id",
            "submission_time",
            "duration",
            "cpu_count",
            "cpu_capacity",
            "mem_capacity",
            "parents",
            "children",
            "deferrable",
            "deadline",
        ]
    ]


def generate_opendc_fragments(
    trace_paths: WTAPaths, tasks_df: pd.DataFrame
) -> pd.DataFrame:
    fragments_df = tasks_df.copy()
    fragments_df["cpu_usage"] = fragments_df["cpu_capacity"]

    return fragments_df[["id", "duration", "cpu_usage"]]


def fix_trace_ids(meta_df, tasks_df, fragments_df):
    workflow_id_mapping = {
        old_id: new_id for new_id, old_id in enumerate(meta_df["workflow_id"].unique())
    }
    task_id_mapping = {
        old_id: new_id for new_id, old_id in enumerate(tasks_df["id"].unique())
    }

    meta_df["id"] = meta_df["id"].map(task_id_mapping)
    meta_df["workflow_id"] = meta_df["workflow_id"].map(workflow_id_mapping)

    tasks_df["id"] = tasks_df["id"].map(task_id_mapping)
    tasks_df["children"] = tasks_df["children"].apply(
        lambda x: [task_id_mapping[child] for child in x]
    )
    tasks_df["parents"] = tasks_df["parents"].apply(
        lambda x: [task_id_mapping[parent] for parent in x]
    )
    fragments_df["id"] = fragments_df["id"].map(task_id_mapping)

    return meta_df, tasks_df, fragments_df


def generate_wta_to_opendc_trace(path: Path):
    trace_dir = extract_wta_zip(path)

    trace_paths = WTAPaths(trace_dir)

    assert trace_paths.WORKFLOWS.exists() and trace_paths.TASKS.exists(), (
        "Invalid WTA trace structure! Must contain WORKFLOWS and TASKS files."
    )

    meta_df = pd.read_parquet(trace_paths.TASKS)[["id", "workflow_id"]].reset_index(
        drop=True
    )
    tasks_df = generate_opendc_tasks(trace_paths)
    fragments_df = generate_opendc_fragments(trace_paths, tasks_df)

    # sometimes the integers are soo large that they are negative when converted to int32
    if tasks_df["id"].min() < 0 or meta_df["workflow_id"].min() < 0:
        meta_df, tasks_df, fragments_df = fix_trace_ids(meta_df, tasks_df, fragments_df)

    remove_wta_trace(trace_dir)

    return meta_df, tasks_df, fragments_df
