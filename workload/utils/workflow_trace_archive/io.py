import os
import shutil
import zipfile
from pathlib import Path


def extract_wta_zip(path: Path) -> str:
    with zipfile.ZipFile(path, "r") as zip_ref:
        zip_ref.extractall(path.parent)

    zip_name = path.stem
    zip_parent_dir = path.parent

    old_trace_name = zip_parent_dir / zip_name
    new_trace_name = zip_parent_dir / zip_name.lower()

    os.rename(old_trace_name, new_trace_name)

    return new_trace_name


def remove_wta_trace(path: Path) -> None:
    shutil.rmtree(path)
