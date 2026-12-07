# Self-contained SEAMS 2027 Artifact image:
# Trustworthiness Checker (Rust), RPIO (Python + merged observation layer),
# ScrewDetection MAPLE-K case study, Redis 7, and RQ1-RQ3 evaluation harnesses.
FROM docker.io/library/rust:1-bookworm

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    cmake \
    git \
    libssl-dev \
    pkg-config \
    python3 \
    python3-dev \
    python3-pip \
    python3-venv \
    redis-server \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /artifact
COPY . /artifact
RUN git config --global --add safe.directory '*'

# Python environment with upstream merged RPIO (rpclpy + rpclpy.rpio_observation)
# and headless simulation/test dependencies (no CUDA, YOLO weights, or GUI libs).
RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip setuptools wheel \
    && /opt/venv/bin/pip install --no-cache-dir \
       "numpy>=1.24" \
       "opencv-python-headless>=4.8" \
       "PyYAML>=6.0" \
       "redis>=5.0" \
       "dash>=2.0" \
       "pytest>=8.0" \
       "fakeredis>=2.20" \
    && /opt/venv/bin/pip install --no-cache-dir --no-deps -e /artifact/framework/rpio

# Fetch all crates (including dev-dependencies so `./artifact test` works offline)
# and build the Trustworthiness Checker binaries in the paper's evaluated profile.
RUN cd /artifact/framework/trustworthiness-checker \
    && cargo fetch --locked \
    && cargo build --profile bench-fast --features jemalloc \
       --bin trustworthiness_checker \
       --bin tc-expand \
       --bin generate_rpio_declarations

RUN chmod +x /artifact/artifact

ENV PATH="/opt/venv/bin:/artifact/framework/trustworthiness-checker/target/bench-fast:${PATH}"
ENV TC_CHECKER="/artifact/framework/trustworthiness-checker/target/bench-fast/trustworthiness_checker"
ENV RPIO_SOURCE="/artifact/framework/rpio"
ENV FULLCAT_WORKTREE="/artifact/case-study"
ENV SD_WORKTREE="/artifact/case-study"
ENV PYTHONPATH="/artifact/framework/rpio:/artifact/case-study:/artifact/case-study/tests"
ENV PYTHONDONTWRITEBYTECODE=1

LABEL org.opencontainers.image.source="https://github.com/INTO-CPS-Association/maplek-observability-seams2027-artifact"
LABEL org.opencontainers.image.description="SEAMS 2027 Artifact: Runtime Observability and Monitoring Architecture for the MAPLE-K Self-Adaptive Loop"
LABEL org.opencontainers.image.licenses="GPL-3.0-only"

CMD ["./artifact", "self-check"]
