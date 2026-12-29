# VIGILIA — Industrial Unified Namespace (UNS), Digital Twin & Predictive MES

![i18n](https://img.shields.io/badge/i18n-EN%20%7C%20PT--BR%20%7C%20ES%20%7C%20DE-c8ff00?style=flat-square&labelColor=07080b)
![OPC UA](https://img.shields.io/badge/OPC%20UA-IEC%2062541-00e5ff?style=flat-square&labelColor=07080b)
![Sparkplug B](https://img.shields.io/badge/Sparkplug%20B-3.0%20Protobuf-00e676?style=flat-square&labelColor=07080b)
![Docker](https://img.shields.io/badge/Docker%20Compose-Purdue%20ot__net%20%2F%20it__net-38bdf8?style=flat-square&labelColor=07080b)

**VIGILIA** is an end-to-end **OT/IT industrial telemetry, supervision, and predictive intelligence ecosystem** built around the **Unified Namespace (UNS)** architecture. It simulates shop-floor assets over **OPC UA**, converts and publishes state-aware binary payloads via **MQTT Sparkplug B (Protobuf)**, persists time-series data in **SQLite (WAL mode)**, calculates real-time **OEE & Downtime Pareto**, runs **Machine Learning anomaly detection & Time-to-Failure (TTF) simulations**, and serves a hardened **FastAPI Dark HUD** ready for secure **HTTPS remote access**.

> **Reference Standards:** ISA-95 (IEC 62264) · OPC UA (IEC 62541) · MQTT Sparkplug B 3.0 (ISO/IEC 20922 / Protobuf) · ISO 22400 (OEE) · Purdue / IEC 62443 (Network & Access Segmentation)

---

## Table of Contents

1. [System Architecture & Network Flow](#1-system-architecture--network-flow)
2. [Repository Structure](#2-repository-structure)
3. [Protocols, Topic Tree & Mathematical Models](#3-protocols-topic-tree--mathematical-models)
4. [Step-by-Step Quick Start (Docker Compose or Native Python)](#4-step-by-step-quick-start-docker-compose-or-native-python)
5. [Dashboard HUD Guide (4 Tabs)](#5-dashboard-hud-guide-4-tabs)
6. [Cybersecurity Architecture](#6-cybersecurity-architecture)
7. [Step-by-Step Secure Internet Access (HTTPS via Cloudflare Tunnel)](#7-step-by-step-secure-internet-access-https-via-cloudflare-tunnel)
8. [Private MQTT Broker Hardening (Mosquitto + ACL + TLS)](#8-private-mqtt-broker-hardening-mosquitto--acl--tls)
9. [API Reference & Environment Variables](#9-api-reference--environment-variables)
10. [Validation & Visual Evidence](#10-validation--visual-evidence)
11. [Troubleshooting](#11-troubleshooting)

---

## 1. System Architecture & Network Flow

Instead of brittle point-to-point connections where dashboards poll machines directly, **VIGILIA** decouples shop-floor assets (**OT**) from analytics and visualization (**IT**) through a central **Unified Namespace (UNS)**. The dashboard never touches OPC UA ports (`4840–4843`).

### Topology Diagram

```mermaid
flowchart LR
    subgraph OT["Level 1/2 — OT Shop Floor (OPC UA TCP)"]
        P["press_01 (:4840)"]
        C["cnc_01 (:4841)"]
        V["conveyor_01 (:4842)"]
        R["robot_01 (:4843)"]
    end

    subgraph EDGE["Edge Layer (Protocol Convergence)"]
        GW1["line_01_gw\nOPC UA Client → Sparkplug B"]
        GW2["line_02_gw\nOPC UA Client → Sparkplug B"]
    end

    subgraph UNS["Unified Namespace (MQTT Broker)"]
        MQ["spBv1.0/viraldi_stamping/#\nBinary Protobuf + LWT"]
    end

    subgraph IT["Level 3/4 — IT & Intelligence"]
        HI["Historian Ingestor\nProtobuf Decoder"]
        HDB[("vigilia_historian.db\nSQLite WAL")]
        ADB[("vigilia_auth.db\nUsers · Sessions · Audit")]
        OEE["OEE Engine\nA × P × Q + Pareto"]
        ML["ML Anomaly & What-If\nIsolationForest / Z-Score"]
        API["FastAPI Backend + HUD\n127.0.0.1:8000"]
    end

    subgraph ACCESS["Client / Remote Access"]
        CF["Cloudflare Tunnel\nHTTPS / TLS Termination"]
        USR["Operator / Engineer Browser"]
    end

    P & C -->|"opc.tcp (IEC 62541)"| GW1
    V & R -->|"opc.tcp (IEC 62541)"| GW2
    GW1 & GW2 -->|"NBIRTH / DBIRTH / DDATA / DDEATH / NDEATH"| MQ
    MQ -->|"Subscribe spBv1.0/#"| HI
    HI -->|"Write Telemetry & State"| HDB
    HDB --> OEE & ML & API
    OEE & ML --> API
    ADB <-->|"Auth · RBAC · Audit"| API
    USR <-->|"Local HTTP (:8000)"| API
    USR <-->|"Public HTTPS"| CF <-->|"Proxy 127.0.0.1:8000"| API
```

### End-to-End Data Lifecycle (How a Reading Travels)

```mermaid
sequenceDiagram
    participant Sim as OPC UA Simulator (OT)
    participant GW as Edge Gateway
    participant Broker as MQTT Broker (UNS)
    participant Hist as Historian Ingestor
    participant DB as SQLite (WAL)
    participant HUD as FastAPI + Browser HUD

    GW->>Broker: Connect (LWT armed = NDEATH) & publish NBIRTH
    Loop Every 6 seconds
        Sim->>Sim: Update cycle, parts, temp, vibration, status
        GW->>Sim: Read OPC UA nodes (urn:viraldi:stamping:*)
        Alt First successful read
            GW->>Broker: Publish DBIRTH (Protobuf, ONLINE)
        Else Subsequent reads
            GW->>Broker: Publish DDATA (Protobuf, ~182 bytes)
        End
        Broker->>Hist: Push binary Protobuf frame
        Hist->>DB: Decode Protobuf & INSERT into telemetry / asset_events
    End
    Note over Sim,GW: If Simulator stops or crashes:
    GW--xSim: Connection refused / timeout
    GW->>Broker: Publish DDEATH (< 5s, asset marked OFFLINE)
    HUD->>DB: Authenticated GET /api/v1/overview, /oee, /ml/anomaly
```

1. **Machine Simulation (`simulator/machine_sim.py`):** Emulates an industrial PLC/asset (`RUN`, `IDLE`, `FAULT`), updating part counters, temperature, vibration, and cycle time over an OPC UA TCP server.
2. **Edge Convergence (`edge-gateway/gateway.py`):** Polls assigned OPC UA endpoints, encodes tag dictionaries into **binary Sparkplug B Protobuf** (`sparkplug_codec.py`), manages Birth/Death certificates (`NBIRTH`, `DBIRTH`, `DDEATH`), and registers an MQTT **Last Will and Testament (`NDEATH`)** so the broker announces gateway loss automatically if a gateway disconnects abruptly.
3. **Historian Persistence (`historian-ingestor/ingestor.py`):** Subscribes to `spBv1.0/viraldi_stamping/#`, decodes binary Protobuf payloads without requiring `protoc`, and writes time-series rows and state transitions into `vigilia_historian.db` (`WAL` mode enabled for concurrent reads/writes).
4. **OEE & Predictive ML (`oee-engine/`, `ml-anomaly/`):** Computes `Availability × Performance × Quality`, classifies downtime into Pareto categories, calculates anomaly scores (`0–100`), and estimates Time-to-Failure (`TTF`) under live What-If slider changes.
5. **Secured Web HUD (`dashboard/`):** Authenticates users against an isolated `vigilia_auth.db`, enforces session cookies, rate limits, RBAC, and security headers, and renders the 4-tab industrial HUD.

---

## 2. Repository Structure

```text
VIGILIA/
├── .dockerignore                    # Excludes local DBs, secrets & caches from Docker build context
├── .env.example                     # Template of all runtime & security environment variables
├── .gitignore                       # Excludes .env, *.db, *-wal, *-shm, *.pem, *.key, passwd
├── docker-compose.yml               # 9-container stack with Purdue ot_net (internal) & it_net isolation
├── LICENSE                          # Project license
├── README.md                        # Complete technical & operational documentation
├── simulator/
│   ├── Dockerfile                   # Container image for OPC UA machine simulators
│   ├── requirements.txt             # asyncua
│   └── machine_sim.py               # OPC UA server for press_01, cnc_01, conveyor_01, robot_01
├── edge-gateway/
│   ├── Dockerfile                   # Container image for Sparkplug B edge gateways
│   ├── requirements.txt             # asyncua, paho-mqtt
│   ├── sparkplug_codec.py           # Pure-Python binary Protobuf encoder for Sparkplug B 3.0
│   └── gateway.py                   # OPC UA -> MQTT Sparkplug B gateway (line_01_gw, line_02_gw)
├── historian-ingestor/
│   ├── Dockerfile                   # Container image for Historian Ingestor
│   ├── requirements.txt             # paho-mqtt
│   └── ingestor.py                  # Sparkplug B Protobuf decoder -> vigilia_historian.db (WAL)
├── oee-engine/
│   └── oee_calculator.py            # ISO 22400 OEE, auto downtime classification & Pareto engine
├── ml-anomaly/
│   ├── requirements.txt             # scikit-learn, joblib, numpy
│   └── anomaly_detector.py          # IsolationForest / Multivariate Z-Score + What-If TTF predictor
├── dashboard/
│   ├── Dockerfile                   # Container image bundling FastAPI HUD + OEE + IsolationForest ML
│   ├── requirements.txt             # fastapi, uvicorn, argon2-cffi
│   ├── auth.py                      # Auth DB (WAL), Argon2id/PBKDF2, sessions, rate limit, audit log
│   ├── app.py                       # FastAPI backend, security headers middleware & protected API
│   └── static/
│       └── index.html               # Dark industrial HUD (Telemetry, OEE/ML, Digital Twin, PLC HMI)
└── mosquitto/
    └── config/
        ├── mosquitto.conf           # Private broker config (allow_anonymous false, ACL, optional TLS)
        └── acl.conf                 # Least-privilege topic permissions per service role
```

---

## 3. Protocols, Topic Tree & Mathematical Models

### 3.1. OPC UA Address Space (Level 1/2)

| Asset ID | Default Port | Endpoint URL | Ideal Cycle | Nominal Temp / Vib |
| :--- | :--- | :--- | :--- | :--- |
| `press_01` | `4840` | `opc.tcp://127.0.0.1:4840/vigilia/press_01/` | `1800 ms` | `48.0 °C` / `2.4 mm/s` |
| `cnc_01` | `4841` | `opc.tcp://127.0.0.1:4841/vigilia/cnc_01/` | `2600 ms` | `55.0 °C` / `1.6 mm/s` |
| `conveyor_01` | `4842` | `opc.tcp://127.0.0.1:4842/vigilia/conveyor_01/` | `1000 ms` | `34.0 °C` / `0.9 mm/s` |
| `robot_01` | `4843` | `opc.tcp://127.0.0.1:4843/vigilia/robot_01/` | `2100 ms` | `51.0 °C` / `1.9 mm/s` |

- **Namespace URI:** `urn:viraldi:stamping:{device_id}`
- **Browse Path:** `Objects / Viraldi / Stamping / Line01 / {device_id}` *(all four simulators expose this unified OPC UA folder structure; edge gateways then group them logically into `line_01_gw` and `line_02_gw`)*
- **Exposed Variables:**
  - `status` (`String`: `RUN`, `IDLE`, `FAULT`)
  - `good_parts` (`Int64`: cumulative good count)
  - `bad_parts` (`Int64`: cumulative reject count)
  - `temperature_c` (`Double`: °C)
  - `vibration_mm_s` (`Double`: RMS mm/s)
  - `cycle_time_ms` (`Int64`: ms)

### 3.2. ISA-95 + MQTT Sparkplug B Topic Hierarchy

```text
spBv1.0/{group_id}/{message_type}/{edge_node_id}/{device_id}
```

- `group_id`: `viraldi_stamping` *(Enterprise + Area)*
- `edge_node_id`: `line_01_gw` (`press_01`, `cnc_01`) or `line_02_gw` (`conveyor_01`, `robot_01`)
- `message_type`:
  - `NBIRTH` / `NDEATH`: Edge gateway session birth and Last-Will death certificate.
  - `DBIRTH` / `DDEATH`: Individual machine OPC UA connection birth and death certificate.
  - `DDATA`: Periodic binary Protobuf telemetry frame.

### 3.3. OEE & Downtime Classification (ISO 22400 / TPM)

- **Availability ($A$):** $T_{\text{run}} / T_{\text{planned}}$
- **Performance ($P$):** $\min\left(1.0,\ \frac{T_{\text{ideal}} \times (N_{\text{good}} + N_{\text{bad}})}{T_{\text{run}}}\right)$
- **Quality ($Q$):** $N_{\text{good}} / (N_{\text{good}} + N_{\text{bad}})$
- **Global OEE:** $A \times P \times Q$

Contiguous non-`RUN` intervals are automatically grouped and classified:
- `status == FAULT` → `BREAKDOWN`
- `status == OFFLINE` → `NETWORK_PLC_LOSS`
- `status == IDLE` (`< 120s`) → `MICROSTOP`
- `status == IDLE` (`≥ 120s`) → `UNCLASSIFIED` *(operator can override to `SETUP`, `MATERIAL_SHORTAGE`, `MAINTENANCE`, or `ADJUSTMENT` in the HUD, updating the Pareto chart immediately).*

### 3.4. Predictive ML & What-If Failure Horizon

- Extracts rolling 60-second features (`temperature_c`, `temp_mean_60s`, `vibration_mm_s`, `vib_std_60s`, `vib_peak_60s`, `cycle_dev_pct`, `temp_vib_ratio`).
- Uses `IsolationForest` (`scikit-learn`) when installed, automatically falling back to a zero-dependency **Multivariate Z-Score** baseline on environments without compiled scientific wheels.
- Outputs `anomaly_score` (`0–49 NORMAL`, `50–79 WARNING`, `80–100 CRITICAL`), `top_contributor`, per-feature `σ` deviations, and an interactive **Time-to-Failure (`TTF`)** estimate in hours.

---

## 4. Step-by-Step Quick Start (Docker Compose or Native Python)

You can run VIGILIA either as a **1-command containerized plant with Docker Compose** (recommended on machines with ≥ 8 GB RAM or GitHub Codespaces) or **natively with Python 3.10+** (lightweight, ~200 MB RAM total, no Docker required).

---

### Mode 1 — Docker Compose (1 Command, Full Purdue Network Isolation)

Runs all **9 containers** (`press_01`, `cnc_01`, `conveyor_01`, `robot_01`, `line_01_gw`, `line_02_gw`, `mosquitto` with `allow_anonymous false` + ACLs, `historian`, and `dashboard` with `argon2-cffi` + `scikit-learn` `IsolationForest`):

- **`ot_net` (`internal: true`):** Air-gapped Docker bridge containing only the 4 OPC UA simulators and the OT interfaces of `line_01_gw` / `line_02_gw`. Simulators have zero internet access and cannot be reached by the dashboard.
- **`it_net`:** Contains `mosquitto`, `historian`, `dashboard`, and the IT interfaces of the 2 edge gateways.

```bash
# 1. (Optional) Copy .env.example to .env and customize MQTT role passwords
cp .env.example .env

# 2. Build and start the entire OT/IT plant
docker compose up --build -d

# 3. Follow live logs
docker compose logs -f
```

- Open **http://127.0.0.1:8000** and complete **FIRST-TIME SETUP (ADMIN)**.
- **Test Sparkplug B `DDEATH` / `NDEATH` resilience in Docker:**
  ```bash
  # Simulate machine PLC failure (< 5s -> DDEATH -> OFFLINE)
  docker stop vigilia-press-01
  docker start vigilia-press-01

  # Simulate entire Edge Gateway crash (Mosquitto fires LWT -> NDEATH)
  docker kill vigilia-line-01-gw
  docker start vigilia-line-01-gw
  ```
- **Shut down:** `docker compose down` (add `-v` to wipe SQLite & Mosquitto volumes).

---

### Mode 3 — VS Code One-Click Tasks (Recommended for Local Dev)

The repository includes a pre-configured [`.vscode/tasks.json`](.vscode/tasks.json) that opens dedicated terminals automatically in parallel:

1. Open the `VIGILIA` folder in **VS Code**.
2. Press **`Ctrl+Shift+P`** → type **`Tasks: Run Task`** → choose:
   - **`VIGILIA: Start Minimal Mode (4 Terminals)`** — starts `press_01`, `line_01_gw`, `historian`, and `dashboard` (low RAM).
   - **`VIGILIA: Start Full Plant (8 Terminals)`** — starts all **4 OPC UA simulators**, both **Edge Gateways**, `historian`, and `dashboard`.
3. Open **http://127.0.0.1:8000** in your browser.

---

### Mode 2 — Native Execution (Manual Terminals, No Docker)

No Docker, PostgreSQL, or C++ build tools are required. Everything runs natively with **Python 3.10+**.

#### Step 1 — Install Dependencies

Open PowerShell (or the VS Code terminal) inside the `VIGILIA` folder:

```powershell
pip install -r simulator\requirements.txt
pip install -r edge-gateway\requirements.txt
pip install -r dashboard\requirements.txt

# Optional: enable IsolationForest instead of pure-Python Z-Score baseline
pip install -r ml-anomaly\requirements.txt
```

#### Step 2 — Start the Pipeline

Choose **Minimal Mode** (lightweight for 4 GB RAM laptops/desktops) or **Full Plant Mode** (all 4 machines + 2 gateways). Open one terminal per process:

##### Option A: Minimal Mode (4 Terminals)

```powershell
# Terminal 1 — OPC UA Simulator (Hydraulic Press)
python simulator\machine_sim.py --id press_01 --port 4840

# Terminal 2 — Edge Gateway Line 01
python edge-gateway\gateway.py --node line_01_gw --broker broker.hivemq.com --port 1883

# Terminal 3 — Historian Ingestor
python historian-ingestor\ingestor.py --broker broker.hivemq.com --port 1883

# Terminal 4 — Web Dashboard HUD
python dashboard\app.py
```

##### Option B: Full 4-Asset Plant Mode (8 Terminals)

```powershell
# Terminals 1 to 4 — Shop-Floor OPC UA Simulators
python simulator\machine_sim.py --id press_01 --port 4840
python simulator\machine_sim.py --id cnc_01 --port 4841
python simulator\machine_sim.py --id conveyor_01 --port 4842
python simulator\machine_sim.py --id robot_01 --port 4843

# Terminals 5 & 6 — Dual Edge Gateways
python edge-gateway\gateway.py --node line_01_gw --broker broker.hivemq.com --port 1883
python edge-gateway\gateway.py --node line_02_gw --broker broker.hivemq.com --port 1883

# Terminal 7 — Historian Ingestor (captures all gateways & machines)
python historian-ingestor\ingestor.py --broker broker.hivemq.com --port 1883

# Terminal 8 — Web Dashboard HUD
python dashboard\app.py
```

#### Step 3 — First-Time Admin Account Setup

1. Open **http://127.0.0.1:8000** in your browser.
2. Because `vigilia_auth.db` starts empty, the HUD displays **FIRST-TIME SETUP (ADMIN)**.
3. Choose a username (`≥ 3` chars) and password (`≥ 6` chars) and click **CREATE ADMIN**.
4. You are signed in immediately, and the `/api/v1/auth/setup` endpoint permanently locks itself (`403 Forbidden`) against future account creation.

#### Step 4 — Test Resilience (`DDEATH` Certificate)

While everything is running, press `Ctrl+C` in one of the simulator terminals (e.g., `press_01`). Within **~4 seconds**:
- The Edge Gateway detects the broken OPC UA socket and publishes `DDEATH`.
- The Historian logs `EVENT | DDEATH -> OFFLINE`.
- The HUD flips the asset badge to `OFFLINE` and records the event in the Sparkplug B State Log.

---

## 5. Dashboard HUD Guide (4 Tabs)

| Tab | Features |
| :--- | :--- |
| **01 TELEMETRY** | Asset switcher chips, live ISA-95/Sparkplug B topic badge, cycle/parts/temperature/vibration KPI cards, dual-series gradient chart with hover crosshair tooltip, and `NBIRTH`/`DBIRTH`/`DDEATH`/`NDEATH` state log. |
| **02 OEE & ML** | Radial SVG gauges (`OEE`, `Availability`, `Performance`, `Quality`), Downtime Pareto bar chart, live Anomaly Score (`0–100`) with `σ` feature bars, instant **Failure Horizon Simulator** sliders (no submit button needed), and manual downtime classification override table. |
| **03 DIGITAL TWIN** | Animated custom SVG industrial assets (**Hydraulic Press**, **CNC Mill**, **Conveyor Belt**, **Robotic Arm**) synchronized with live `RUN`/`IDLE`/`FAULT` states alongside the raw outbound OPC UA frame. |
| **04 GATEWAY HMI** | Animated **Edge Gateway / PLC Rack** (`line_01_gw`, `line_02_gw`) with blinking `PWR/ETH/TX` LEDs and a live inspector showing the latest decoded Sparkplug B Protobuf frame. |

---

## 6. Cybersecurity Architecture

1. **Database Isolation & WAL Concurrency:**
   - `vigilia_historian.db`: time-series telemetry, Sparkplug B events, and downtime overrides.
   - `vigilia_auth.db`: user credentials (`auth_users`), active sessions (`auth_sessions`), and immutable audit trail (`audit_logs`).
   - Both initialize with `PRAGMA journal_mode=WAL;` and `PRAGMA busy_timeout=5000;` to prevent `database is locked` errors under simultaneous ingestion and dashboard reads, and allow login even before any simulator runs.
2. **Password Hashing:** Uses **Argon2id** (`argon2-cffi`) with automatic fallback to **PBKDF2-HMAC-SHA256** (310,000 iterations + 16-byte cryptographic salt per user). Plaintext passwords are never stored or logged.
3. **Atomic Initial Setup:** `POST /api/v1/auth/setup` executes inside a SQLite `BEGIN IMMEDIATE` transaction so concurrent requests cannot race to create multiple admin accounts.
4. **Opaque Server-Side Sessions:** Generates 256-bit URL-safe tokens (`secrets.token_urlsafe(32)`), sends the raw token only in an `HttpOnly`, `SameSite=lax` cookie (`Secure=True` when `VIGILIA_COOKIE_SECURE=true`), and stores only its **SHA-256 hash** in `auth_sessions`.
5. **Proxy-Aware Login Rate Limiting:** Caps `POST /api/v1/auth/login` at **5 attempts per minute** per `(client_ip, username)` pair (`429 Too Many Requests`). Trusts `CF-Connecting-IP` / `X-Forwarded-For` headers **only** when the immediate peer is `127.0.0.1`.
6. **Role-Based Access Control (RBAC) & Audit Trail:** All plant endpoints require a valid session (`401` otherwise). Write actions (`POST /api/v1/downtime/{id}/classify`) require `admin`, `engineer`, or `operator` (`403` for `viewer`) and record `username`, `client_ip`, `action`, and `details` in `audit_logs`.
7. **HTTP Security Headers Middleware:** Every response includes `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: strict-origin-when-cross-origin`, and a strict `Content-Security-Policy`.
8. **Frontend Polling Gate:** `index.html` queries `/api/v1/auth/status` on boot and refuses to start API polling until authenticated; any `401` response immediately halts polling and returns to the Login screen.

---

## 7. Step-by-Step Secure Internet Access (HTTPS via Cloudflare Tunnel)

You can access your local VIGILIA dashboard from anywhere (e.g., on a mobile phone over 4G/5G) with a valid **HTTPS TLS certificate** without opening router ports or exposing your home IP.

### Step 1 — Install `cloudflared` (Windows)

```powershell
winget install --id Cloudflare.cloudflared
```

> **Note:** If an already-open VS Code terminal does not recognize `cloudflared` right after installation, either restart VS Code or invoke the binary directly via `& "C:\Program Files (x86)\cloudflared\cloudflared.exe"`.

### Step 2 — Create Your Admin Account Locally First (Mandatory!)

Before opening any public tunnel, make sure your admin account already exists so no external visitor ever sees the First-Time Setup screen:

1. Run `python dashboard\app.py`
2. Open `http://127.0.0.1:8000` and complete **FIRST-TIME SETUP** (if you haven't already).
3. Stop the local server with `Ctrl+C`.

### Step 3 — Start the Dashboard in Hardened HTTPS Proxy Mode

In your dashboard terminal (inside `VIGILIA`), enable `Secure` cookies and proxy headers while keeping Uvicorn bound strictly to `127.0.0.1`:

```powershell
$env:VIGILIA_COOKIE_SECURE="true"
python -m uvicorn dashboard.app:app --host 127.0.0.1 --port 8000 --proxy-headers --forwarded-allow-ips="127.0.0.1"
```

### Step 4 — Open the Cloudflare HTTPS Tunnel

Open a new terminal and run:

```powershell
cloudflared tunnel --url http://127.0.0.1:8000
```

*(Or with the full path if `PATH` hasn't refreshed yet:)*

```powershell
& "C:\Program Files (x86)\cloudflared\cloudflared.exe" tunnel --url http://127.0.0.1:8000
```

Look for the generated URL in the terminal box:

```text
+--------------------------------------------------------------------------------------------+
|  Your quick Tunnel has been created! Visit it at (it may take some time to be reachable):  |
|  https://<random-words>.trycloudflare.com                                                  |
+--------------------------------------------------------------------------------------------+
```

Open that `https://...trycloudflare.com` URL on any device and sign in with your admin credentials.

### Step 5 — Tear Down Public Access

Press `Ctrl+C` in the `cloudflared` terminal. The public URL stops resolving immediately.

> *When returning to plain local HTTP (`http://127.0.0.1:8000`), reset `$env:VIGILIA_COOKIE_SECURE="false"` (or open a fresh terminal) so your browser accepts the cookie over non-HTTPS localhost.*

---

## 8. Private MQTT Broker Hardening (Mosquitto + ACL + TLS)

For quick testing without extra installs, the commands in Section 4 use `broker.hivemq.com:1883`. For hardened local or production operation, use the included **Eclipse Mosquitto** configuration in `mosquitto/config/`:

1. **[mosquitto.conf](mosquitto/config/mosquitto.conf):** Disables anonymous connections (`allow_anonymous false`), enforces `passwd` authentication and topic ACLs, and includes a ready-to-enable `8883` TLS listener block.
2. **[acl.conf](mosquitto/config/acl.conf):** Enforces least privilege per service:
   - `gw_line01`: write-only to `spBv1.0/viraldi_stamping/{NBIRTH,NDEATH,DBIRTH,DDEATH,DDATA}/line_01_gw/#`
   - `gw_line02`: write-only to `spBv1.0/viraldi_stamping/{NBIRTH,NDEATH,DBIRTH,DDEATH,DDATA}/line_02_gw/#`
   - `historian_ro`: read-only on `spBv1.0/viraldi_stamping/#`
   - `dashboard_ro`: read-only on `spBv1.0/viraldi_stamping/#` and `uns/viraldi_stamping/#`
   - `vectis_ems`: read on `spBv1.0/viraldi_stamping/#` and write on `uns/viraldi_stamping/vectis/#`
   - `sim_loadshed`: read-only on `uns/viraldi_stamping/vectis/loadshed/#`
3. **Connecting Gateways & Historian with Auth + TLS:**
   ```powershell
   $env:MQTT_USER="gw_line01"
   $env:MQTT_PASS="your_password"
   $env:MQTT_TLS_ENABLED="true"
   $env:MQTT_CA_CERT="mosquitto\certs\ca.pem"
   python edge-gateway\gateway.py --node line_01_gw --broker 127.0.0.1 --port 8883
   ```

---

## 9. API Reference & Environment Variables

### HTTP Endpoints

| Method | Path | Auth | Description |
| :--- | :--- | :--- | :--- |
| `GET` | `/` | Public | Serves the single-page Dark HUD (`index.html`). |
| `GET` | `/health` | Public | Liveness probe returning `{"status": "ok"}` (leaks zero plant data). |
| `GET` | `/api/v1/auth/status` | Public | Returns `{needs_setup, authenticated, username, role}`. |
| `POST` | `/api/v1/auth/setup` | Public (once) | Creates initial `admin` user inside `BEGIN IMMEDIATE` transaction; returns `403` thereafter. |
| `POST` | `/api/v1/auth/login` | Public (rate-limited) | Authenticates user (max 5 attempts/min per `IP + username`), sets `HttpOnly` cookie. |
| `POST` | `/api/v1/auth/logout` | Cookie | Invalidates server session, clears cookie, writes audit log. |
| `GET` | `/api/v1/overview` | `require_auth` | Total telemetry count, per-device latest reading + 40-sample history, last 20 Sparkplug B events. |
| `GET` | `/api/v1/oee` | `require_auth` | Per-device `OEE`, `Availability`, `Performance`, `Quality`, Pareto array, and downtime log. |
| `POST` | `/api/v1/downtime/{id}/classify` | `admin` / `engineer` / `operator` | Overrides downtime reason (`403` for `viewer`) and records entry in `audit_logs`. |
| `GET` | `/api/v1/ml/anomaly` | `require_auth` | Current `anomaly_score` (`0–100`), `severity`, `top_contributor`, and feature Z-scores. |
| `POST` | `/api/v1/ml/predict` | `require_auth` | Runs What-If scenario and returns estimated `estimated_ttf_hours` (`h`) and baseline stats. |

### Environment Variables (`.env.example`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DASHBOARD_HOST` | `127.0.0.1` | FastAPI bind address (`0.0.0.0` only for trusted LAN). |
| `DASHBOARD_PORT` | `8000` | FastAPI HTTP port. |
| `HISTORIAN_DB` | `vigilia_historian.db` | SQLite path for telemetry, events, and downtime overrides. |
| `AUTH_DB` | `vigilia_auth.db` | SQLite path for users, sessions, and audit logs. |
| `VIGILIA_COOKIE_SECURE` | `false` | Adds `Secure` flag to session cookies (enable for HTTPS tunnels). |
| `VIGILIA_SESSION_TTL_HOURS` | `24` | Session validity duration in hours. |
| `SIM_INTERVAL` / `GW_INTERVAL` | `6.0` / `6.0` | Simulator and Edge Gateway loop intervals in seconds (configurable via `--interval`). |
| `MQTT_BROKER` / `MQTT_PORT` | `broker.hivemq.com` / `1883` | Default MQTT broker host and port. |
| `SPB_GROUP_ID` | `viraldi_stamping` | ISA-95 Sparkplug B `group_id`. |
| `SPB_EDGE_NODE_ID` | `line_01_gw` | Default `edge_node_id` for the gateway. |
| `MQTT_USER` / `MQTT_PASS` | *(unset)* | MQTT username and password for authenticated brokers. |
| `MQTT_TLS_ENABLED` / `MQTT_CA_CERT` | `false` / *(unset)* | Enables TLS verification on MQTT connections (`8883`). |

---

## 10. Validation & Visual Evidence

### Sparkplug B Resilience Test (`DDEATH` → `OFFLINE` in < 5s)

When `press_01` is stopped abruptly, `line_01_gw` detects the dropped OPC UA socket and publishes a `DDEATH` certificate within **~2.5–4 seconds**, which is persisted by the Historian and reflected immediately on the HUD.

| 1. Simulator Stopped (`22:17:15`) | 2. Gateway Fires `DDEATH` (`22:17:17`) | 3. Historian Persists `OFFLINE` (`22:17:17`) |
| :---: | :---: | :---: |
| ![Simulator stopped](docs/evidence/01_simulator_stopped.png) | ![Gateway DDEATH](docs/evidence/02_gateway_ddeath.png) | ![Historian OFFLINE](docs/evidence/03_historian_offline.png) |

### Hardened HUD, Auth Gate & Tunnel Teardown

| Telemetry HUD (all 4 assets `OFFLINE` via `DDEATH`) | Session Login Gate (`vigilia_auth.db`) | Tunnel Closed (`Error 1033`) |
| :---: | :---: | :---: |
| ![HUD Telemetry](docs/evidence/04_hud_telemetry_offline.jpg) | ![Auth Login Gate](docs/evidence/05_auth_login_gate.png) | ![Tunnel Offline](docs/evidence/06_tunnel_offline_1033.png) |

### Ecosystem Integration — AETHER (CMMS)

**VIGILIA** integrates live with **AETHER** (*CMMS & Reliability Suite*) over the same MQTT broker (`spBv1.0/viraldi_stamping/DDATA/+/+` and `spBv1.0/viraldi_stamping/DDEATH/+/+`):

```env
# Native mode (no Docker) — AETHER .env
MQTT_ENABLED=true
MQTT_BROKER_HOST=broker.hivemq.com
MQTT_BROKER_PORT=1883
MQTT_USERNAME=
MQTT_PASSWORD=
```

*(In Docker Compose mode, point AETHER to `127.0.0.1:1883` with an `aether_cmms` Mosquitto ACL user granted `read` on `DDATA`/`DDEATH` and `write` on `uns/viraldi_stamping/aether/#`.)*

**Validated live:** every simulated `FAULT` on `press_01` was captured in real time by **AETHER**, automatically opening `MWO-2026-0007` (`CRITICAL` · `HIGH_VIB_NORMAL_TEMP` · `RPN 140`) and updating the Reliability Scorecard (`3 Failures`).

![VIGILIA and AETHER live integration](docs/evidence/07_vigilia_aether_live.png)
*Left: VIGILIA // UNS detecting live `press_01` `FAULT` events. Right: AETHER automatically creating `MWO-2026-0007` and updating MTBF/MTTR/Failures in real time.*

### Ecosystem Integration — VECTIS (EMS Load Shedding)

Each OPC UA simulator (`simulator/machine_sim.py`) subscribes to closed-loop **Load Shedding** commands from **VECTIS** (*Energy Management System*) without affecting the AETHER/Historian Sparkplug B pipeline:

- **Topic:** `uns/viraldi_stamping/vectis/loadshed/{machine_id}`
- **Optional CLI flags:** `--broker` (default `MQTT_BROKER` / `broker.hivemq.com`) and `--mqtt-port` (default `MQTT_PORT` / `1883`)
- **Payload contract (JSON):**
  ```json
  {
    "timestamp": "2026-12-28T23:55:00Z",
    "source": "VECTIS_EMS_v1",
    "window_id": "win-2026-01",
    "asset_id": "conveyor_01",
    "action": "SHED",
    "reason": "PROJECTED_DEMAND_EXCEEDS_THRESHOLD",
    "projected_kw": 138.4,
    "contract_limit_kw": 130.0,
    "kw_relieved": 11.2
  }
  ```
- **Behavior:**
  - `SHED`: locks the asset in `IDLE` (`is_shed = True`, stops part counters, `cycle_time_ms = 0`, low vibration `~0.15 mm/s`) and prevents random loop transitions back to `RUN`.
  - `RESTORE`: clears `is_shed = False` and immediately resumes `RUN`.
- **Mosquitto ACL (`mosquitto/config/acl.conf` & `docker-compose.yml`):**
  - `vectis_ems`: `read spBv1.0/viraldi_stamping/#` and `write uns/viraldi_stamping/vectis/#`
  - `sim_loadshed`: `read uns/viraldi_stamping/vectis/loadshed/#` (used by containerized simulators on `ot_net`)

### Full 3-System Live Validation (`VIGILIA` + `VECTIS` + `AETHER`)

All three systems operate simultaneously over the same **Viraldi Stamping** assets (`press_01`, `cnc_01`, `conveyor_01`, `robot_01`) — **VIGILIA** drives OPC UA/Sparkplug B telemetry, **VECTIS** monitors real-time kW demand and triggers `SHED`/`RESTORE` load shedding (`VIGILIA: SYNC ON`), and **AETHER** automatically opens prioritized `CRITICAL` maintenance work orders on every fault:

![VIGILIA, VECTIS and AETHER live sync — conveyor_01 FAULT](docs/evidence/08_trio_conveyor_fault.jpg)
*`conveyor_01` enters `FAULT` (`5.89 mm/s`) in **VIGILIA** → **VECTIS** instantly drops its load to `0.3 kW` (`VIGILIA: SYNC ON`) → **AETHER** auto-opens `MWO-2026-0023` (`CRITICAL`, `HIGH_VIB_NORMAL_TEMP`, `RPN 140`).*

![VIGILIA, VECTIS and AETHER live sync — cnc_01 FAULT and robot_01 IDLE](docs/evidence/09_trio_cnc_fault.jpg)
*`cnc_01` enters `FAULT` (`68.3 °C`, `6.19 mm/s`, `cycle=0ms`) and `robot_01` switches to `IDLE` in **VIGILIA** → **VECTIS** updates loads in real time (`0.9 kW` / `3.6 kW`) → **AETHER** auto-opens `MWO-2026-0022` (`CRITICAL`, `RPN 140`).*

---

## 11. Troubleshooting

- **`cloudflared : The term 'cloudflared' is not recognized...`**  
  VS Code terminals opened before `winget install` still hold the old `PATH`. Either close and reopen VS Code, or run `& "C:\Program Files (x86)\cloudflared\cloudflared.exe" tunnel --url http://127.0.0.1:8000`.
- **Login succeeds over `https://...trycloudflare.com`, then fails on `http://127.0.0.1:8000`:**  
  You started Uvicorn with `$env:VIGILIA_COOKIE_SECURE="true"`, which instructs browsers to send cookies **only** over HTTPS. Set `$env:VIGILIA_COOKIE_SECURE="false"` when testing over plain `http://127.0.0.1:8000`.
- **A simulator or gateway terminal seems frozen on Windows:**  
  Clicking inside a Windows PowerShell console selects text (QuickEdit mode) and pauses stdout. Click the terminal and press `Enter` (or `Esc`) to resume output.
- **Resetting telemetry or user accounts from scratch:**  
  Stop the processes and delete `vigilia_historian.db*` (to clear telemetry) or `vigilia_auth.db*` (to re-trigger First-Time Admin Setup). Both are git-ignored and recreated automatically on next run.

---

## 12. Ecosystem Integration — NEXUS (Level 4 Order Orchestrator & APS)

**VIGILIA** acts as a **strict read-only plant-health context provider** for **NEXUS** (*Level 4 Order Orchestrator & APS*). No changes to `VIGILIA` code, OPC UA simulators, Sparkplug B topics, or databases are required.

### How the 3 Systems Connect (Zero Port Collisions)

| System | Role | Port |
| :--- | :--- | :--- |
| **VIGILIA** | Read-only health context (`GET /api/v1/overview`, `/api/v1/oee`, `/api/v1/ml/anomaly`) | `127.0.0.1:8000` |
| **PRAXIS** | Execution engine (receives work orders, returns `OK`/`NOK` truth) | `127.0.0.1:8003` |
| **NEXUS** | Order intake (`.txt`), risk-based batch splitting, auto-rework & receipts | `127.0.0.1:8050` |

### Step-by-Step Integration (Windows PowerShell)

1. **Start `VIGILIA` on port `8000`:**
   - Open `VIGILIA` in VS Code and run **`VIGILIA: Start Minimal Mode`** or **`VIGILIA: Start Full Plant`** (or run Docker Compose).
   - Open **`http://127.0.0.1:8000`**, complete First-Time Admin Setup if you have not already, and note the `VIGILIA` username & password.
2. **Start `PRAXIS` on port `8003`:**
   - Inside `PRAXIS`, press **`Ctrl + Shift + B`** (`PRAXIS: Start All`) or run:
     ```powershell
     powershell -ExecutionPolicy Bypass -File .\start_local.ps1
     ```
   - Open **`http://127.0.0.1:8003/local-admin`** and create a user for NEXUS (for example, `nexus_bot` with role `operator`).
3. **Configure `NEXUS/.env`:**
   ```powershell
   cd ..\NEXUS
   Copy-Item .env.example .env
   ```
   Edit `NEXUS\.env` and fill in:
   ```env
   VIGILIA_API_URL=http://127.0.0.1:8000
   VIGILIA_USERNAME=your_vigilia_username
   VIGILIA_PASSWORD=your_vigilia_password
   VIGILIA_TIMEOUT_SEC=1.5

   PRAXIS_API_URL=http://127.0.0.1:8003
   PRAXIS_USERNAME=nexus_bot
   PRAXIS_PASSWORD=your_praxis_password
   PRAXIS_MOCK_ENABLED=false
   PRAXIS_POLL_INTERVAL_SEC=2.0
   ```
   *(NEXUS caches and reuses the `vigilia_session` cookie to stay well within VIGILIA's 5/min login rate limit, and automatically falls back to `NOMINAL` risk if VIGILIA is offline.)*
4. **Verify connectivity (read-only check):**
   ```powershell
   python scripts\verify_live_integration.py
   ```
   Confirm `VIGILIA`, `PRAXIS`, and `NEXUS` report `[OK]` and `source_status=LIVE`.
5. **Run NEXUS and dispatch a test order:**
   ```powershell
   python dashboard\app.py
   ```
   Open **`http://127.0.0.1:8050`**, upload `examples\order_live_smoke.txt` (`PED-2026-LIVE`, `4 pcs`, `REC-FUR-01`), and click **Dispatch**. NEXUS reads `VIGILIA` health (`LIVE`), sends the OP to `PRAXIS`, tracks progress, triggers auto-rework on scrap, and issues an immutable Fulfillment Receipt (JSON + printable HTML/PDF).

**Validated live:** `NEXUS` matched all 4 `VIGILIA` assets (`cnc_01`, `conveyor_01`, `press_01`, `robot_01`) side-by-side in read-only mode (`OEE`, `anomaly_score`, temperature, and vibration) to drive risk-aware planning, dispatched `PED-2026-LIVE` to `PRAXIS` as `OP-0034`, and issued immutable receipt `RCP-PED-2026-LIVE` (`4/4 OK`, `0 NOK`, `LIVE` health context).
