"""Build the shared explicit-loop C kernels with GCC/OpenMP on Windows."""
import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]

def main():
    build = ROOT / "build"
    build.mkdir(exist_ok=True)
    command = ["gcc", "-O2", "-Wall", "-Wextra", "-Werror", "-fopenmp", "-shared",
               "c/matrix_kernels.c", "-o", "build/matrix_kernels.dll"]
    subprocess.run(command, cwd=ROOT, check=True, timeout=60)
    metadata = {"command": command,
                "compiler": subprocess.check_output(["gcc", "--version"], text=True),
                "source_sha256": hashlib.sha256((ROOT/"c/matrix_kernels.c").read_bytes()).hexdigest()}
    (build / "build_metadata.json").write_text(json.dumps(metadata, indent=2)+"\n")
    print("Built build/matrix_kernels.dll without compiler warnings")

if __name__ == "__main__":
    main()
