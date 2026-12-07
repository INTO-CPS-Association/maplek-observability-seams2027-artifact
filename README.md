# A runtime observability and monitoring architecture for the MAPLE-K self-adaptive loop (Artifact)

Companion artifact for the SEAMS 2027 main-track paper:
**"A runtime observability and monitoring architecture for the MAPLE-K self-adaptive loop"**.

This repository packages both a **reusable runtime verification framework** for
MAPLE-K self-adaptive loops (combining the RPIO-integrated MAPLE-K loop
observation layer with the Trustworthiness Checker's built-in `rpio::*`
specification library) and the **executable evaluation benchmark** from our
robotic laptop-refurbishment case study (70-class SHARD fault catalogue,
verdict-latency suite over Redis 7, and 11-view consistency ablation).

---

## Self-Contained Repository Structure

The three directories `framework/rpio`, `framework/trustworthiness-checker`, and
`case-study` (along with the nested `framework/rpio/rpclpy/rpio_observation`
package) are included directly in this repository; this means the repository is fully self-contained, and can be verified offline using either the associated Docker container or the github release bundle.

---

## Getting Started (< 5 minutes)

### Requirements

#### Docker (recommended)
- **Docker** or **Podman** on Linux, macOS, or Windows (≥ 4 GiB RAM, ≥ 6 GiB free disk space for the ~3.8 GB image and quick evaluation).
  - Allow additional disk space for full, multi-hour RQ3, which retains evidence for 19,555 cases.
  - Apple Silicon (`arm64`) users can pass `--platform linux/amd64` when running the `amd64` image.
  - With Podman, substitute `podman` for `docker` in all commands below.

#### Native (without containers)
- **Paper-metric recomputation only (`./artifact analyse`):** Python 3 (standard library only); runs quickly on any mainstream OS and recomputes all paper results from archived data.
- **Full native build and execution (Linux):**
  - Rust 1.95+ toolchain (`cargo`, `rustc`) plus C build tools (`build-essential`, `cmake`, `pkg-config`, OpenSSL headers) to build the Trustworthiness Checker (`./artifact build-tc`).
  - After building, add the checkout’s `framework/trustworthiness-checker/target/bench-fast` directory to `PATH` for direct checker commands.
  - Python 3.11+ with `numpy`, `opencv-python-headless`, `PyYAML`, `redis`, `dash`, `pytest`, `fakeredis`, and editable install `pip install --no-deps -e framework/rpio`.
  - **Redis 7** (`redis-server` on `PATH`) for live Redis tests, RQ2, and Redis-backed RQ3 transports.

After loading the prebuilt image, all evaluation commands work offline. A cold Docker or native build downloads system, Python, and Rust dependencies. Docker is used below; compatible container tools such as Podman also work.

### Self-check

Pull the self-contained container image from GitHub Container Registry (includes
prebuilt Trustworthiness Checker binaries, Python environment with RPIO, Redis 7,
and all experiment fixtures):

```sh
docker pull ghcr.io/into-cps-association/maplek-observability-seams2027-artifact:seams2027
docker run --rm -it ghcr.io/into-cps-association/maplek-observability-seams2027-artifact:seams2027 \
  ./artifact self-check
```

*(Offline backup: the same image is also attached as `maplek-observability-artifact-seams2027.tar.gz` on the GitHub Release; load it with `docker load -i maplek-observability-artifact-seams2027.tar.gz` and run `docker run --rm -it maplek-observability-artifact:seams2027 ./artifact self-check`. With Podman, substitute `podman` for `docker`.)*

`./artifact self-check` completes in roughly 2–4 minutes and verifies:
1. Prebuilt `trustworthiness_checker`, `tc-expand`, and `generate_rpio_declarations` binaries, plus strict type-checking/expansion (`tc-expand --check`) of `case_study.dsrv` and `consistency.dsrv`.
2. Upstream RPIO observation-layer unit tests (`framework/rpio/tests/test_observation.py`, including live Redis 7 Lua-script tests).
3. ScrewDetection MAPLE-K & observation-contract tests (`case-study/tests`, including live Redis 7 trial tests).
4. Live replay of a nominal journal vs. an injected-uncertainty fault journal through `case_study.dsrv`.
5. Exact recomputation of all **52 paper metrics** from the frozen paper CSVs via `python3 analyse.py`.

---

## Architecture & Repository Inventory

![Framework overview: RPIO records MAPLE-K loop activity and exact Knowledge accesses in a live journal for the external Trustworthiness Checker to verify against executable specifications](docs/framework-overview.png)

| Path | Description | Main-Paper Role |
|---|---|---|
| `framework/trustworthiness-checker` | Trustworthiness Checker (Rust) providing three CLI tools — `trustworthiness_checker` (runs DSRV monitors online over Redis or offline over JSONL journals), `tc-expand` (expands modular/generic DSRV specs and strictly type-checks them with `--check`), and `generate_rpio_declarations` (generates typed `declarations.dsrv` bindings from `observation_schema.json`) — plus the unified journal decoder, built-in `rpio::*` & `std::*` libraries, and worked `examples/turtlebot-maplek` & `examples/screw-detection` | §IV–§V (Checker & reusable library) |
| `framework/rpio` | RPIO adaptive platform (`rpclpy`) with merged `rpclpy.rpio_observation` (vendored at `framework/rpio/rpclpy/rpio_observation`) | §IV (Observation contract & journal producer) |
| `case-study` | ScrewDetection MAPLE-K managing system, simulated managed-system test double, and executable DSRV specifications (`dsrv.toml`, `observation_schema.json`, `declarations.dsrv`, `schema.dsrv`, `domain.dsrv`, `mapping.dsrv`, `case_study.dsrv`) | §III, §V (Case study & Listing 1) |
| `shard/` | Complete SHARD worksheets, 65 indexed assessments, 70-class fault catalogue (`catalogue.csv`), definitions, applicability, and exclusions | §V-A, §V-D (Table III) |
| `experiments/rq1/` | 70-class SHARD fault-catalogue harness (54 controlled captures + 77 journal edits = 119 fault cases + 13 controls) | §VI-B (RQ1, Fig. 5) |
| `experiments/rq2/` | Verdict-latency harness over Redis 7 + 7.1 MB raw journal fixtures (`nominal.jsonl` + 6 violation fixtures) | §VI-C (RQ2, Fig. 6) |
| `experiments/rq3/` | Architectural consistency specification (`consistency.dsrv`, C1–C9), deterministic 19,555-case corpus generator, 11-view projection, and independent Python reference oracle | §V-C, §VI-D (Table II, Figs. 7–8) |
| `paper-data/` & `analyse.py` | Frozen paper CSVs (`rq1-cases.csv`, `rq2-trials.csv`, `rq3-cases.csv`), `paper-values.json`, and `analyse.py` (recomputes and checks all 52 reported paper metrics and exports figure CSV tables) | §VI (all reported numbers & plots) |
| `examples/prediction-drift/`, `REUSE.md` | Worked reuse example (`prediction_drift.dsrv` adding a new post-deployment fidelity check over the ScrewDetection observation contract) and adoption guide for deploying RPIO + the observation contract on another system | Reuse & extension |
| `artifact`, `verify.sh`, `verify-results.py`, `Dockerfile` | `./artifact` turnkey CLI (`self-check`, `analyse`, `rq1`, `rq2`, `rq3`, `test`, `build-tc`, `reuse-demo` verification check), `./verify.sh` + `verify-results.py` automated verification suite, and reproducible `Dockerfile` | Cross-platform evaluation |

---

## Step-by-Step Evaluation (Quick Path, ~15–20 minutes)

To run the steps below inside the container and keep the generated output files (`runs/...`) on your machine after the container exits, create a local `runs/` directory and start an interactive container shell with it mounted at `/artifact/runs`:

```sh
mkdir -p runs
docker run --rm -it --mount type=bind,src=./runs,dst=/artifact/runs \
  ghcr.io/into-cps-association/maplek-observability-seams2027-artifact:seams2027 bash
```

*(Alternatively, replace `bash` with any individual command below, or run the commands directly on a prepared native Linux host without Docker.)*

Step 1 invokes the checker binaries directly; Steps 2–5 use `./artifact`, which prints each underlying command (`+ ...`) and retains all raw outputs under `runs/`. The full multi-hour sweeps used in the paper are provided in the next section.

### 1. Direct Specification Check and Journal Replay (~2 min)

**What this step does:** verifies directly that the compiled Trustworthiness Checker strictly type-checks the case-study specification (`case_study.dsrv`, which contains Listing 1's helper `complete_evidence` at lines 73–75 and output `bad_validation_evidence` at lines 285–288) and distinguishes a nominal journal from a fault-injected journal.

```sh
set -e
# Strictly expand and type-check the case-study specification
tc-expand --check case-study/trustworthiness_specs/screw-detection/case_study.dsrv > /tmp/expanded.dsrv
head -n 15 /tmp/expanded.dsrv

# Replay a nominal journal directly through the checker (expect no violations)
printf '%s\n' '{"sources":{"journal":{"kind":"rpio-observation-clock-file","variable":"journal_input","journal_clock":"classic-journal","files":["experiments/rq2/fixtures/nominal.jsonl"],"clock_values":[]}}}' > /tmp/nominal.json
trustworthiness_checker case-study/trustworthiness_specs/screw-detection/case_study.dsrv \
  --input-config /tmp/nominal.json --runtime dataflow --semantics gradual-typed-untimed \
  --execution-policy synchronous --output-stdout > /tmp/nominal.out
test -s /tmp/nominal.out
grep -Fxq 'violation[1683] = false' /tmp/nominal.out
if grep -E '^(bad_|safety_violation|violation\[).* = true$' /tmp/nominal.out; then exit 1; fi
echo "(no violations)"

# Replay an acceptance-fault journal directly through the checker (expect Listing 1 to fire)
printf '%s\n' '{"sources":{"journal":{"kind":"rpio-observation-clock-file","variable":"journal_input","journal_clock":"classic-journal","files":["experiments/rq2/fixtures/acceptance-fault.jsonl"],"clock_values":[]}}}' > /tmp/acceptance-fault.json
trustworthiness_checker case-study/trustworthiness_specs/screw-detection/case_study.dsrv \
  --input-config /tmp/acceptance-fault.json --runtime dataflow --semantics gradual-typed-untimed \
  --execution-policy synchronous --output-stdout > /tmp/acceptance-fault.out
grep -E '^(bad_|safety_violation|violation\[).* = true$' /tmp/acceptance-fault.out
```

**How to check the result:**
- `tc-expand --check` exits `0` with no type errors.
- `nominal.jsonl` prints `(no violations)`.
- `acceptance-fault.jsonl` prints `bad_validation_evidence[827] = true`, `safety_violation[827] = true`, and `violation[827] = true` — directly exercising Listing 1 from §V.
- You can also inspect the primary artefacts referenced in the paper directly: `case-study/trustworthiness_specs/screw-detection/{domain,mapping,case_study}.dsrv` (§V) and `shard/catalogue.csv` (Table III, 70 fault classes).

### 2. Recompute All 52 Paper Metrics from Frozen Datasets (< 10 s)

**What this step does:** independently recomputes every summary statistic and figure table reported in §VI directly from the raw frozen CSVs in `paper-data/` (`rq1-cases.csv`, `rq2-trials.csv`, `rq3-cases.csv`) and checks them against `paper-data/results/paper-values.json`.

```sh
python3 analyse.py
# Optional: export CSV tables for Figs. 5–8 to inspect directly
python3 analyse.py --output /tmp/seams2027-tables
```

**How to check the result:** prints the recomputed breakdown and exits `0` with `All 52 recomputed paper metrics agree`, matching §VI of the paper:
- **RQ1**: `64/70` primary cases detected (`2/3` managed conditions, `55/60` managing-loop faults, `7/7` closed-loop failures); variants `34` detected, `13` undetected, `2` invalid; `13` controls.
- **RQ2**: `1620` measurements across `9` rates (`128`–`1536` records/s), `54` warm-ups, `54` controls; at `1536` records/s: median `36.1 ms`, p95 `371.1 ms`.
- **RQ3**: `12270` faults, `5626` quiet controls, `1659` source rejections (`19555` total cases); all `11` views and `C1`–`C9` aggregates agree.

### 3. RQ1 (Quick) — Fault Coverage and Detection (~1–2 min)

**Research question (RQ1, §VI-B):** *Which fault classes does the Trustworthiness Checker detect, and what is its overall coverage of the 70-class SHARD fault catalogue?*

**What this step does:** runs the ScrewDetection MAPLE-K managing system against the simulated managed-system test double (and applies journal mutation operators) for a representative 8-case subset spanning managed conditions, managing-loop faults, closed-loop failures, and nominal controls, freezes the generated journals, and replays each through `trustworthiness_checker`:

```sh
./artifact rq1 --quick
```

Five cases score `detected`: `sc06-domain-high`, `mf01u-observation-omitted`, `mf04v-wrong-model`, `mf03-01-capture-late`, and `sc08-ineffective`. The strengthened root scores `sc08-recovery` as `not-applicable-root` (`not-expressible` in the paper data). Both `scheduled-baseline` and `sc01-healthy` score `control`.

A scenario detection requires the credited property to stay quiet throughout the paired control’s aligned window. For journal edits, the scorer aligns the credited row with the original journal using the edit certificate. Other findings elsewhere in a control trace can occur. In `runs/rq1-<timestamp>/results.jsonl`, each case identifies its subject and reference by journal SHA-256 and clock. Under `runs/rq1-<timestamp>/replays/`, each directory is keyed by the first 24 hex digits of SHA-256 over the journal hash, a newline, and the clock. Its `replay.json` identifies the journal and its `strengthened/findings.json` lists the true rows.

### 4. RQ2 (Quick) — Verdict Latency over Redis 7 (~4–5 min)

**Research question (RQ2, §VI-C):** *How quickly can the Trustworthiness Checker detect violations after they occur?*

**What this step does:** starts an ephemeral local Redis 7 server inside the container, streams the 6 representative violation fixtures (plus warm-ups and nominal controls) into Redis across 3 input rates (`256, 512, 1024` records/s × 1 replicate = 54 trials), and measures end-to-end verdict delivery latency from `trustworthiness_checker`:

```sh
./artifact rq2 --quick
```

**How to check the result:** inspect the printed latency table along with `runs/rq2-<timestamp>/summary.json`, `completion.json`, and `trials.jsonl` — `54/54` complete trials, `18/18` valid measured findings (`3/3` per witness, `6/6` per rate), `18/18` quiet controls, `18/18` quiet warm-ups, and `0` incomplete traces or errors.

> **Hardware note for RQ2:** The paper measured absolute milliseconds on a dedicated workstation (Intel Core i7-13700F) with pinned physical CPU cores under controlled conditions. Inside a container or shared laptop, RQ2 checks **exact-sequence result delivery** and **zero false alarms on warm-ups/controls**. It reports descriptive latency statistics at each input rate.

### 5. RQ3 (Quick) — Journal Capabilities & Consistency Ablation (~2–3 min)

**Research question (RQ3, §VI-D):** *Which journal capabilities does a monitor need to check consistency properties (C1–C9) of a MAPLE-K loop?*

**What this step does:** generates a stratified 25-case corpus of consistency violations, projects each journal onto all 11 observation views (ablating identity, reads, writes, etc.), runs `experiments/rq3/consistency.dsrv` in `trustworthiness_checker`, and cross-checks every verdict row-by-row against the independent Python reference implementation (`experiments/rq3/reference.py`):

```sh
./artifact rq3 --quick
```

**How to check the result:** inspect the printed `RQ3 Ablation Summary` (and per-case/per-view records in `runs/rq3-<timestamp>/results.jsonl`):
- **Dispositions (`cases: 25`):** `13` `detected` (injected consistency faults caught in full view `F`), `4` `quiet-control` (valid journals with zero false alarms across all 11 views), and `8` `source-rejection` (malformed journals rejected at decoder/coordinator level before projection).
- **Oracle cross-check (`paired_replays: 187`):** `17` source-valid cases × `11` views = `187` replays, every one agreeing row-by-row between TC (`consistency.dsrv`) and the independent Python reference (`experiments/rq3/reference.py`).
- **View & property tables (mirroring Figs. 7–8):** shows how many faults survive as capabilities are stripped (`F` = full journal, `-W` = no writers, `-C` = no causality, `-I` = no identity, `-R` = no reads, `-steps` / `-S` = no read/write access records) and per-property retention across `C1`–`C9` (`p1`–`p9`).

### 6. Extending and applying our observations/monitoring framework (~2 min)

We provide a 2-part tutorial which gives pointers on how to extend the properties and apply the framework to other case studies.

**[Reuse Tutorial](REUSE.md)**. Part 1 walks through adding a property to the screw-detection monitor and replaying two journals to see when a deployed model’s entropy exceeds its validation estimate. Part 2 describes how to model a loop in RPIO, apply the observation contract, integrate TC, and write and monitor specifications. Run `./artifact reuse-demo` to check the published verdicts and schema bindings.

### Optional: Automated Batch Verification (~8–10 min)

If you prefer a single unattended run that also executes the **complete 70-class RQ1 campaign** and `case-study` `pytest` alongside `analyse`, quick RQ2, and quick RQ3, you can run the short batch script `./verify.sh` and its companion checker `verify-results.py`:

```sh
TMPDIR=/artifact/runs ./verify.sh
```

**How to check the result:** prints a summary table and exits `0` only if every check agrees (`28 passed, 1 skipped` or `29 passed` in pytest, `64/70` RQ1 primary detections, `34/49` variants, `13/13` controls, `54/54` RQ2 trials, and `187/187` RQ3 paired replays). Every raw log and JSON/Markdown output is retained in the temporary directory printed at startup so you can inspect any underlying result directly.

---

## Full Multi-Hour Reproduction & Source Rebuild (Optional)

The commands below reproduce the full paper-scale experiments and test suites. Expect **multi-hour runtimes** for `rq2 --full` and `rq3 --full`:

- **Full RQ1 70-class campaign (~4–5 min with 4 workers):** generates all 54 controlled captures + 77 journal edits, freezes hashes, replays all 132 cases through TC, and runs `verify_detections.py` & `verify_coverage.py` (expect `64/70` primary, `34/49` variants, `13/13` controls, `tally_matches: true` in `runs/rq1-<timestamp>/coverage-check.json`):
  ```sh
  ./artifact rq1 --workers 4
  ```
- **Full RQ2 paper latency sweep (~1–2 hours):** all 6 violations × 9 rates (`128..1536` records/s) × 30 replicates = 1,620 measured trials + 54 warm-ups + 54 controls:
  ```sh
  ./artifact rq2 --full
  ```
  Full mode admits a trial at a maximum CPU busy fraction of 0.10. Quick mode uses 1.0. On noisy hosts, an explicit override such as `--quiet-max-busy 0.30` changes the measurement protocol. The paper role assignment is Redis 2, checker 8, sender 12, observer 14, with CPU 23 reserved for sampling. For a different CPU layout use `--quiet-cpus`, `--redis-cpu`, `--checker-cpu`, `--sender-cpu`, `--observer-cpu`, and `--sampler-cpu`. The driver records the observed CPU affinities in `protocol.json`.
- **Full RQ3 19,555-case ablation (multi-hour):** full corpus across `local`, `redis-store`, and `redis` transports (all 11 views vs. Python reference oracle):
  ```sh
  ./artifact rq3 --full
  ```
- **Full component test suites & rebuild from source:**
  ```sh
  ./artifact test      # Rust unit/RPIO integration tests + RPIO & ScrewDetection pytest (with live Redis 7)
  ./artifact build-tc  # Rebuild trustworthiness_checker, tc-expand, generate_rpio_declarations from source
  ```

---

To regenerate the RQ2 fixtures separately and check all seven journals inside the image, use a fresh output directory:

```sh
python3 -B experiments/rq2/workloads.py /tmp/new-rq2-fixtures
python3 -B experiments/rq2/verify.py /tmp/new-rq2-fixtures
```

## Building the Container from Source

```sh
git clone https://github.com/INTO-CPS-Association/maplek-observability-seams2027-artifact.git
cd maplek-observability-seams2027-artifact
docker build -t maplek-observability-artifact:seams2027 .
```

---

## Scope & Limitations

Consistent with the main paper, the full physical robot-cell system (proprietary industrial robot-cell control software, YOLO model weights, and shop-floor perception images) is not included. Evaluation exercises the actual MAPLE-K managing-system callbacks against the bundled simulated managed-system test double (`case-study/managed_system/core.py`).

## License

This artifact and all vendored components (including `framework/rpio`, `framework/rpio/rpclpy/rpio_observation`, `framework/trustworthiness-checker`, and `case-study`) are distributed under the **GNU GPL v3 variant** of the **INTO-CPS Association Public License (ICAPL v1.0)** — see [LICENSE.md](LICENSE.md) and [ICA-USAGE-MODE.txt](ICA-USAGE-MODE.txt). The full subsidiary license is bundled in [GPL-3.0.txt](GPL-3.0.txt).
