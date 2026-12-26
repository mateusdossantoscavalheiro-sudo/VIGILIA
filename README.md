# VIGILIA

OT/IT manufacturing telemetry ecosystem implementing a **Unified Namespace (UNS)** with **ISA-95**, **OPC UA (IEC 62541)**, **MQTT Sparkplug B (Protobuf)**, **OEE (ISO 22400)**, and **predictive anomaly detection**.

## Architecture

```mermaid
flowchart LR
    subgraph OT["Level 1/2 — OT (OPC UA)"]
        P["press_01 (:4840)"]
        C["cnc_01 (:4841)"]
        V["conveyor_01 (:4842)"]
        R["robot_01 (:4843)"]
    end

    subgraph EDGE["Edge Layer (OPC UA → Sparkplug B Protobuf)"]
        GW1["line_01_gw"]
        GW2["line_02_gw"]
    end

    subgraph UNS["UNS Broker"]
        MQ["MQTT (spBv1.0/viraldi_stamping/#)"]
    end

    subgraph IT["Level 3/4 — IT"]
        HI["Historian Ingestor"]
        DB[("vigilia_historian.db")]
        OEE["OEE Engine (A×P×Q)"]
        ML["Anomaly & What-If ML"]
        DASH["FastAPI HUD (:8000)"]
    end

    P & C --> GW1
    V & R --> GW2
    GW1 & GW2 -- "NBIRTH / DBIRTH / DDATA / DDEATH / NDEATH" --> MQ
    MQ --> HI --> DB
    DB --> OEE & ML & DASH
    OEE & ML --> DASH
```

## Topic & Namespace Schema

- **OPC UA Namespace:** `urn:viraldi:stamping:{device_id}`
- **OPC UA Node Path:** `Objects/Viraldi/Stamping/Line01/{device_id}`
- **Sparkplug B Topic:** `spBv1.0/viraldi_stamping/{message_type}/{edge_node_id}/{device_id}`
- **Message Types:** `NBIRTH`, `NDEATH` (LWT), `DBIRTH`, `DDEATH`, `DDATA`
- **Metrics:** `status`, `good_parts`, `bad_parts`, `temperature_c`, `vibration_mm_s`, `cycle_time_ms`
- **Encoding:** Binary Protobuf wire format (`edge-gateway/sparkplug_codec.py`)

## Modules

| Directory | Entrypoint | Function |
| :--- | :--- | :--- |
| `simulator/` | `machine_sim.py` | OPC UA server simulating `press_01`, `cnc_01`, `conveyor_01`, `robot_01`. |
| `edge-gateway/` | `gateway.py` | Reads OPC UA tags and publishes Sparkplug B Protobuf payloads (`line_01_gw`, `line_02_gw`). |
| `historian-ingestor/` | `ingestor.py` | Subscribes to `spBv1.0/viraldi_stamping/#`, decodes Protobuf, writes to SQLite (`telemetry`, `asset_events`). |
| `oee-engine/` | `oee_calculator.py` | Computes `OEE = A × P × Q`, classifies downtime (`BREAKDOWN`, `NETWORK_PLC_LOSS`, `MICROSTOP`, `UNCLASSIFIED`), generates Pareto rankings. |
| `ml-anomaly/` | `anomaly_detector.py` | Computes anomaly score (`0–100`), Z-score breakdown, and live What-If TTF horizon (`IsolationForest` with multivariate Z-score fallback). |
| `dashboard/` | `app.py` | FastAPI backend and dark telemetry HUD serving Telemetry, OEE/ML, Digital Twin, and Gateway HMI tabs. |

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/overview` | Latest telemetry, last 40 samples per asset, and Sparkplug B state events. |
| `GET` | `/api/v1/oee` | Per-asset OEE (`A`, `P`, `Q`), Pareto ranking, and downtime segments. |
| `POST` | `/api/v1/downtime/{event_id}/classify` | Persists manual downtime reason override (`SETUP`, `MATERIAL_SHORTAGE`, `MAINTENANCE`, `ADJUSTMENT`). |
| `GET` | `/api/v1/ml/anomaly` | Current anomaly score (`0–100`), severity, and feature Z-scores per asset. |
| `POST` | `/api/v1/ml/predict` | Evaluates user-defined operating parameters against historical baseline and returns estimated TTF (`h`). |

## Run Commands

```powershell
# 1. Install dependencies
pip install -r simulator\requirements.txt
pip install -r edge-gateway\requirements.txt
pip install -r dashboard\requirements.txt

# 2. OPC UA Simulators
python simulator\machine_sim.py --id press_01 --port 4840
python simulator\machine_sim.py --id cnc_01 --port 4841
python simulator\machine_sim.py --id conveyor_01 --port 4842
python simulator\machine_sim.py --id robot_01 --port 4843

# 3. Edge Gateways
python edge-gateway\gateway.py --node line_01_gw --broker broker.hivemq.com --port 1883
python edge-gateway\gateway.py --node line_02_gw --broker broker.hivemq.com --port 1883

# 4. Historian Ingestor
python historian-ingestor\ingestor.py --broker broker.hivemq.com --port 1883

# 5. Dashboard (http://127.0.0.1:8000)
python dashboard\app.py
```

## Database Schema (`vigilia_historian.db`)

- `telemetry`: `id`, `ts_utc`, `group_id`, `edge_node_id`, `device_id`, `status`, `good_parts`, `bad_parts`, `temperature_c`, `vibration_mm_s`, `cycle_time_ms`
- `asset_events`: `id`, `ts_utc`, `group_id`, `edge_node_id`, `device_id`, `event_type`, `state`
- `downtime_classifications`: `event_id`, `reason`, `classified_at`
