"""Record current Windows hardware/tools without running benchmarks.

Usage: python experiments/inspect_environment.py
Only the Python standard library is needed. No packages are installed.
"""
import argparse
from datetime import datetime, timezone
from importlib import metadata
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]

def capture_command(arguments):
    try:
        result = subprocess.run(arguments, capture_output=True, text=True,
                                timeout=30, check=False)
        return {"returncode": result.returncode, "stdout": result.stdout.strip(),
                "stderr": result.stderr.strip()}
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"error": str(error)}

def inspect_packages():
    packages = {}
    for name in ("dask", "distributed", "numpy", "psutil", "matplotlib"):
        try:
            packages[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            packages[name] = None
    return packages

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path,
                        default=ROOT / "results/environment/initial_environment.json")
    options = parser.parse_args()
    if platform.system() != "Windows":
        raise SystemExit("This initial environment inspector targets Windows.")
    script = """$ErrorActionPreference = 'Stop'
    @{
        cpu = @(Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors)
        computer = Get-CimInstance Win32_ComputerSystem | Select-Object TotalPhysicalMemory
        os = Get-CimInstance Win32_OperatingSystem | Select-Object Caption,Version
    } | ConvertTo-Json -Depth 4"""
    hardware_result = capture_command(["powershell.exe", "-NoProfile", "-Command", script])
    if hardware_result.get("returncode") != 0:
        raise SystemExit("Hardware inspection failed: " + json.dumps(hardware_result))
    data = {
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "Initial environment inventory, not benchmark results",
        "physical_machine_count": 1,
        "python": sys.version,
        "python_executable": sys.executable,
        "platform": platform.platform(),
        "hardware": json.loads(hardware_result["stdout"]),
        "packages": inspect_packages(),
        "gcc_path": shutil.which("gcc"),
        "gcc_version": capture_command(["gcc", "--version"]),
        "local_execution_instructor_permission": "pending",
    }
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(f"Saved environment inventory to {options.output}")
    print(json.dumps({"hardware": data["hardware"], "packages": data["packages"]}, indent=2))

if __name__ == "__main__":
    main()
