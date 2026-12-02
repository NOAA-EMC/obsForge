from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
import shutil

import pytest

from pyobsforge.task import atmos_bufr_prepobs


@pytest.mark.parametrize("observations", [{}, {"missing": {"input_file": "missing.bufr"}}])
def test_initialize_without_available_observations(tmp_path, monkeypatch, observations):
    task = atmos_bufr_prepobs.AtmosBufrObsPrep.__new__(atmos_bufr_prepobs.AtmosBufrObsPrep)
    task.task_config = SimpleNamespace(
        observations=observations, COMIN_OBSPROC=str(tmp_path), OPREFIX="gdas.t00z.",
        DATA=str(tmp_path), HOMEobsforge=str(tmp_path)
    )
    monkeypatch.setattr(atmos_bufr_prepobs, "FileHandler", lambda operations: SimpleNamespace(sync=lambda: None))

    task.initialize()

    assert task.script2netcdf_obs == {}


def test_initialize_updates_all_staged_mappings(tmp_path, monkeypatch):
    input_dir = tmp_path / "input"
    data_dir = tmp_path / "data"
    mapping_dir = tmp_path / "sorc" / "spoc" / "dump" / "config" / "atmosphere"
    for directory in (input_dir, data_dir, mapping_dir):
        directory.mkdir(parents=True)

    observations = {}
    for name in ("first", "second"):
        (input_dir / f"gdas.t00z.{name}.bufr").write_text("input")
        (mapping_dir / f"{name}.yaml").write_text("mapping")
        observations[name] = {
            "input_file": f"{name}.bufr",
            "mapping_file": f"{name}.yaml",
            "output_file": f"{name}.nc",
        }
    observations["missing"] = {"input_file": "missing.bufr"}

    task = atmos_bufr_prepobs.AtmosBufrObsPrep.__new__(atmos_bufr_prepobs.AtmosBufrObsPrep)
    task.task_config = SimpleNamespace(
        observations=observations, COMIN_OBSPROC=str(input_dir), OPREFIX="gdas.t00z.",
        DATA=str(data_dir), HOMEobsforge=str(tmp_path), current_cycle=datetime(2026, 12, 2)
    )

    def file_handler(operations):
        def sync():
            for directory in operations.get("mkdir", []):
                Path(directory).mkdir(parents=True, exist_ok=True)
            for src, dest in operations.get("copy_opt", []):
                shutil.copyfile(src, dest)
        return SimpleNamespace(sync=sync)

    class MappingFile(dict):
        def __init__(self, path):
            super().__init__({"bufr": {"variables": {"timestamp": {"timeoffset": {}}}}})

        def save(self, path):
            with open(path, "w") as stream:
                stream.write(self["bufr"]["variables"]["timestamp"]["timeoffset"]["referenceTime"])

    monkeypatch.setattr(atmos_bufr_prepobs, "FileHandler", file_handler)
    monkeypatch.setattr(atmos_bufr_prepobs, "YAMLFile", MappingFile)

    task.initialize()

    assert set(task.script2netcdf_obs) == {"first", "second"}
    for name in ("first", "second"):
        assert (data_dir / "spoc" / "dump" / "config" / "atmosphere" / f"{name}.yaml").read_text() == "2026-12-02T00:00:00Z"
