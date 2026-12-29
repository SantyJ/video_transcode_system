# Agentic Distributed Video Transcoder

A decentralized, load-aware video transcoding cluster built with **FastAPI**, **Uvicorn**, **AsyncIO**, and **Docker Compose**, extended with a **LangGraph** natural-language media agent, **MCP (`ffprobe`/`FFmpeg`)** tool layer, and an **LLM evaluation suite**.

Nodes discover peers via a gossip protocol, exchange real-time CPU/memory/queue telemetry over peer-to-peer **HTTPX/psutil** checks, and dynamically offload FFmpeg jobs without a central scheduler. On top of the cluster, an agentic control plane translates plain-English user encoding goals into validated transcoding jobs, repairs failed commands from `stderr`, and verifies output constraints automatically.

---

## Architecture Overview

```text
  Plain-English Goal ("Compress to 720p H.264 under 15MB for mobile")
                                │
                                ▼
             ┌──────────────────────────────────────┐
             │     LangGraph Media Agent (LLM)      │◄─── LLM Eval Suite
             │  Intent Parsing │ Validation │ Retry │     (Validity, Constraints,
             └──────────────────┬───────────────────┘      Recovery Rate)
                                │ MCP Tool Calls
                                ▼
             ┌──────────────────────────────────────┐
             │      MCP Tool Server (Media)         │
             │  ffprobe (inspect) │ FFmpeg (encode) │
             │      stderr Error Parsing Loop       │
             └──────────────────┬───────────────────┘
                                │ Job Dispatch
                                ▼
  ┌──────────────────────────────────────────────────────────┐
  │       Decentralized Transcoding Cluster (Nodes 1–5)      │
  │  FastAPI / Uvicorn • AsyncIO Workers • Output Caching    │
  │  Gossip Peer Discovery • HTTPX / psutil Load Offloading  │
  └─────────────────────────────┬────────────────────────────┘
                                │ Live Metrics
                                ▼
              Observability Dashboard (localhost:8005)
```

---

## Key Features & Implementation Status

### Distributed Transcoding Cluster (Live)
- [x] **Decentralized Multi-Node Execution:** 5 independent FastAPI/Uvicorn worker nodes running on Docker Compose with AsyncIO job queues and zero central controller.
- [x] **Load- & Proximity-Aware Offloading:** Peer-to-peer telemetry (`HTTPX`/`psutil`) scores peers by CPU load, memory usage, queue depth, and RTT to dynamically offload work.
- [x] **Gossip-Based Peer Discovery & Fault Tolerance:** Nodes automatically discover peers, cache transcoded outputs, and recover from 20%–40% node failures without manual intervention.
- [x] **Live Observability & Load Testing:** Dedicated observability dashboard (`http://localhost:8005/`) tracking throughput, latency, queue depth, and offloads alongside a simulated upload client.

### Agentic Media Control Plane & Eval Suite (In Progress — Active Milestone)
- [ ] **MCP Media Tool Server:** Expose `ffprobe` (codec/resolution/bitrate inspection) and `FFmpeg` (dry-run validation and cluster job dispatch) as typed MCP tools.
- [ ] **LangGraph Natural-Language Media Agent:** Stateful agent graph that inspects input media via `ffprobe`, translates plain-English user goals into validated FFmpeg encoding specs, and dispatches jobs to the cluster.
- [ ] **Automated `stderr` Self-Correction:** Feedback loop that captures failed FFmpeg executions, parses `stderr` diagnostics, fixes invalid flags or codec mismatches, and retries across healthy worker nodes.
- [ ] **LLM Evaluation Suite:** Automated benchmark testing natural-language encoding prompts across three dimensions:
  1. **Command Validity:** Syntactically valid, non-destructive FFmpeg commands.
  2. **Output Constraint Compliance:** Post-transcode `ffprobe` assertions verifying target resolution, codec, bitrate, and file size.
  3. **Automated Retry Recovery:** Success rate recovering from injected/malformed encoding failures via `stderr` inspection.

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Distributed Backend** | Python, FastAPI, Uvicorn, AsyncIO, HTTPX, psutil, FFmpeg / ffprobe |
| **Agentic AI & Evals** | LangGraph, Model Context Protocol (MCP), LLM APIs, PyTest |
| **Infrastructure & Ops** | Docker, Docker Compose, Gossip Protocol, Custom Observability Dashboard |

---

## Prerequisites

- **Docker Desktop** → [Download Docker Desktop](https://www.docker.com/products/docker-desktop/)
- On Windows, use the **WSL 2 backend** ([Setup Guide](https://docs.docker.com/desktop/features/wsl/)).

> **Note:** Developed and tested in **WSL 2 on Windows**.

---

## Quick Start (Running the Cluster)

1. Clone this repository and navigate to the project directory:
   ```bash
   git clone [https://github.com/SantyJ/video_transcode_system.git](https://github.com/SantyJ/video_transcode_system.git)
   cd video_transcode_system
   ```

2. Build and start the cluster:
   ```bash
   docker compose up --build
   ```
   *(Initial build takes a few minutes; use `docker compose up` for subsequent runs.)*

   This starts:
   - **5 transcoding nodes** (`node1` → `node5`)
   - **1 client load generator** sending video uploads every 5 seconds
   - **1 resource monitor** shipping container CPU and memory telemetry
   - **1 observability server** aggregating live cluster metrics

3. Open the live observability dashboard at **`http://localhost:8005/`**:

   ![Observability Dashboard](image-4.png)

4. Monitor node logs and container status in Docker Desktop:

   ![Docker Desktop Containers](image.png)

   ![Container Logs](image-1.png)

---

## Demo Video & Technical Report

- **Demo Video:** See [`demo_video_link.txt`](./demo_video_link.txt) for a walkthrough of cluster startup, architecture, and live observability metrics.
- **Full Technical Report:** See [`CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf`](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf) for detailed system design, empirical analysis, and benchmark results.

---

## Reproducing Empirical Cluster Benchmarks

<details>
<summary><strong>1. Offload Routing Benchmarks: Score-Based vs. Random & Round-Robin</strong></summary>

#### Random Offloading vs. Score-Based Offloading
- In `container_scripts/main.py`:
  - Uncomment `get_best_peer()` under the `"Random Offloading"` comment (line 322).
  - Comment out `get_best_peer()` on line 358.
- Run `docker compose up` and inspect throughput, latency, offloads, and responses at `http://localhost:8005/` once total requests reach ~300 (~3 minutes per run).
- Revert `container_scripts/main.py` and repeat to compare against score-based offloading.
- **Expected results:** See Sections 6 & 7 (pages 6–8) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

#### Round-Robin Offloading vs. Score-Based Offloading
- In `container_scripts/main.py`:
  - Uncomment `get_best_peer()` under the `"Round-Robin offloading"` comment (line 338).
  - Comment out `get_best_peer()` on line 358.
- Follow the same run duration (~3 minutes / ~300 requests) and dashboard comparison steps.
- **Expected results:** See Sections 8 & 9 (pages 9–11) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

</details>

<details>
<summary><strong>2. Fault Tolerance Tests (20% and 40% Node Failure)</strong></summary>

#### 1-Node Failure (20% Infrastructure Down)
1. Start the cluster with `docker compose up` and monitor CPU metrics on `http://localhost:8005/`.
2. Identify an active node container ID in Docker Desktop and stop it:
   ```bash
   docker stop <container_id>
   ```
   ![Docker Container IDs](image.png)
3. Confirm the stopped node drops to `0.0%` CPU on the dashboard while watching throughput and latency stabilize across remaining nodes.
4. Restart the node:
   ```bash
   docker compose up -d <container_id>
   ```
5. Verify in container logs that the node automatically rediscovers peers via gossip and resumes accepting/offloading requests (~6 minutes total).

   Gossip peer discovery:
   ![Gossip Discovery](image-3.png)

   Resuming request handling and offloading:
   ![Accepting and Offloading Requests](image-5.png)

- **Expected results:** See Section 10.1 (pages 11–13) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

#### 2-Node Failure (40% Infrastructure Down)
- Follow the same procedure while stopping 2 node containers simultaneously.
- **Expected results:** See Section 10.2 (pages 13–14) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

</details>

<details>
<summary><strong>3. Regional Saturation: RTT-Biased vs. Load-Biased Offloading</strong></summary>

#### RTT-Biased Offloading (Default)
- In `client/smart_upload.py`, comment out line 78 and uncomment line 81 to direct uploads strictly to the `FRA` region and simulate local overload.
- Run `docker compose up` for ~3 minutes (~300 requests) and inspect queue, latency, and offload metrics on `http://localhost:8005/`.
- **Expected results:** See Section 11 (pages 14–16) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

#### Load-Biased Offloading
- Keep the `client/smart_upload.py` regional overload setting enabled.
- In `container_scripts/client`, comment out line 403 and uncomment line 404 to bias routing toward lower load (`cpu + memory + job_queue_length`).
- Repeat the ~3-minute run and compare dashboard metrics.
- **Expected results:** See Section 11 (pages 16–18) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

</details>

<details>
<summary><strong>4. Gossip Protocol Convergence Test</strong></summary>

- Launch the ring topology configuration:
  ```bash
  docker compose -f docker-compose_ring_5.yml up --build
  ```
- Inspect logs across all 5 nodes for `"All peers discovered"` (~3 minutes) to record convergence time and gossip cycles:

  ![All Peers Discovered](image-2.png)

- **Expected results:** See Section 12 (pages 18–19) of the [Report](./CS553_Decentralized_Transcoder_System_sj1230_hr458_lk671.pdf).

</details>

<details>
<summary><strong>5. Inspecting Transcoded Output Videos</strong></summary>

- Open the `client` container's filesystem in Docker Desktop and save a returned transcoded video file to your host machine to verify the default 360p output resize:

  ![Client Container Filesystem](image-6.png)

</details>
