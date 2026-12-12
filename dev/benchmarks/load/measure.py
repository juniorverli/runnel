"""Ten fresh offline CLI and in-process loads per manifest, using BSD time."""
import argparse
import json
import os
import pathlib
import platform
import shutil
import sys
import statistics
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--label", required=True)
parser.add_argument("--bin-dir", type=pathlib.Path, default=pathlib.Path("target/release"))
parser.add_argument("--compare-cli", type=pathlib.Path,
                    help="alternate CLI samples with a saved earlier executable")
args = parser.parse_args()
root = pathlib.Path.cwd()
print("label,manifest,bytes,wall_median_ms,rss_median_mib,rss_max_mib,load_median_ms", flush=True)
with tempfile.TemporaryDirectory(prefix="runnel-load-") as directory:
    directory = pathlib.Path(directory)
    manifest = root / "sources" / "pokeapi" / "manifest.yaml"
    shutil.copyfile(manifest, directory / "manifest.yaml")
    source = directory / "source.yaml"
    source.write_text(json.dumps({
        "api_version": "runnel/v1", "kind": "source", "id": "pokeapi",
        "type": "api", "manifest": "manifest.yaml", "config": {"page_size": 200},
    }))
    destination = directory / "destination.yaml"
    destination.write_text(json.dumps({
        "api_version": "runnel/v1", "kind": "destination", "id": "load-bucket",
        "type": "gcs", "bucket": "example-bucket",
        "format": "parquet",
    }))
    connection = directory / "connection.yaml"
    connection.write_text(json.dumps({
        "api_version": "runnel/v1", "kind": "connection", "id": "load-example",
        "source": source.name, "destination": destination.name,
        "output": {
            "write_mode": "append", "prefix": "load/",
            "schema": {"type": "object", "additionalProperties": True},
        },
        "streams": [{"name": "pokemon", "sync_mode": "full_refresh"}],
    }))
    probe = subprocess.run(["/usr/bin/time", "-l", "true"], capture_output=True, text=True)
    bsd_time = probe.returncode == 0
    if not bsd_time:
        print("BSD time unavailable; RSS uses wait4 ru_maxrss.",
              file=sys.stderr)
    rss_per_mib = 1024**2 if platform.system() == "Darwin" else 1024
    variants = [(args.label, args.bin_dir / "runnel")]
    if args.compare_cli:
        variants.append((args.compare_cli.stem, args.compare_cli))
    samples = {label: ([], []) for label, _ in variants}
    loads = []
    for iteration in range(10):
        # Alternate order to limit drift from CPU frequency and other host work.
        order = variants if iteration % 2 == 0 else list(reversed(variants))
        for label, binary in order:
            walls, rss = samples[label]
            report = directory / "time.txt"
            command = [str(binary), "validate", "--connection", str(connection), "--json"]
            if bsd_time:
                command = ["/usr/bin/time", "-l", "-o", str(report), *command]
            with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as error:
                start = time.perf_counter()
                child = subprocess.Popen(command, stdout=output, stderr=error)
                _, status, usage = os.wait4(child.pid, 0)
                walls.append((time.perf_counter() - start) * 1000)
                child.returncode = os.waitstatus_to_exitcode(status)
                if child.returncode:
                    error.seek(0)
                    raise RuntimeError(error.read().decode())
            if bsd_time:
                rss.append(next(int(line.split()[0]) / 1024**2
                                for line in report.read_text().splitlines()
                                if "maximum resident set size" in line))
            else:
                rss.append(usage.ru_maxrss / rss_per_mib)
        result = subprocess.run([str(args.bin_dir / "examples" / "measure_load"), str(connection)],
                                capture_output=True, text=True, check=True)
        loads.append(float(result.stdout))
    for label, _ in variants:
        walls, rss = samples[label]
        load = f"{statistics.median(loads):.3f}" if label == args.label else ""
        print(f"{label},pokeapi,{manifest.stat().st_size},"
              f"{statistics.median(walls):.3f},{statistics.median(rss):.3f},"
              f"{max(rss):.3f},{load}", flush=True)
