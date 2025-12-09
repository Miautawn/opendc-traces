from enum import IntEnum
from pathlib import Path


class MockHardwareSpecs(IntEnum):
    CPU_CORES = 16
    CPU_CAPACITY = 2100  # Mhz
    MEMORY = 140457600000  # Bytes


class WTAPaths:
    def __init__(self, path: Path, schema: str = "schema-1.0"):
        self.WORKLOAD = path / "workload" / schema
        self.WORKFLOWS = path / "workflows" / schema
        self.TASKS = path / "tasks" / schema
        self.TASK_STATES = path / "task-states" / schema
        self.RESOURCES = path / "resources" / schema
        self.RESOURCE_STATES = path / "resource-states" / schema
