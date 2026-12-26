# VIGILIA — Mini-Fábrica UNS (Unified Namespace)

Ecossistema de integração OT/IT simulado, 100% conteinerizado em **Docker Compose**, projetado sob padrões industriais (**ISA-95**, **OPC UA** e **MQTT Sparkplug B**) com segmentação de rede inspirada no modelo **Purdue / IEC 62443**.

> **Status:** Em concepção / planejamento de arquitetura  
> **Padrões de referência:** ISA-95 (IEC 62264) · OPC UA (IEC 62541) · MQTT Sparkplug B (Eclipse Sparkplug 3.0 / ISO/IEC 20922) · Purdue / IEC 62443

---

## Visão Geral

O **VIGILIA** implementa uma **Mini-Fábrica baseada em Unified Namespace (UNS)** para integrar três máquinas virtuais (**Prensa**, **CNC** e **Esteira**) a um historiador de séries temporais e a uma interface de supervisão em tempo real.

Em vez de acoplamento ponto a ponto entre cada sistema e cada máquina, todos os dados convergem para um **broker MQTT** central organizado hierarquicamente segundo a **ISA-95**, utilizando **Sparkplug B** para descoberta automática de tags, padronização de payloads e gerenciamento de estado (`ONLINE` / `OFFLINE`).

---

## Objetivos & Critérios de Aceite

- **Simulação de Chão de Fábrica (OT):** 3 ativos virtuais em Python (`asyncua`) expondo variáveis operacionais (`status`, `good_parts`, `bad_parts`, `temperature_c`, `vibration_mm_s`, `cycle_time_ms`) via **OPC UA**.
- **Convergência de Protocolo (Edge):** Gateway responsável por ler os servidores OPC UA e publicar no broker central no padrão **MQTT Sparkplug B**.
- **Resiliência e Estado:** Suporte a **Birth / Death Certificates** (`NBIRTH`, `DBIRTH`, `NDEATH`, `DDEATH`) — ao derrubar o container de uma máquina ou do gateway, o ativo deve ser marcado como `OFFLINE` automaticamente em menos de **10 segundos**.
- **Persistência (Historiador):** Armazenamento de séries temporais em banco dedicado preservando o contexto hierárquico da máquina.
- **Supervisão:** Interface em **Dark Mode** (com alternância para Light Mode) exibindo status em tempo real, métricas de produção e histórico recente.
- **Reprodutibilidade:** Subida completa do ambiente com um único comando:
  ```bash
  docker compose up --build
  ```

---

## Arquitetura e Stack Tecnológica

| Camada | Componente | Tecnologia / Protocolo | Função |
| :--- | :--- | :--- | :--- |
| **Nível 1/2 (OT)** | Simuladores de Máquina (×3) | Python + `asyncua` (OPC UA) | Simula ciclo produtivo, falhas aleatórias e variáveis físicas. |
| **Edge / Gateway** | Coletor / Conversor | Python (`paho-mqtt` + `asyncua`) ou Node-RED | Lê tags via OPC UA e publica no formato Sparkplug B no broker. |
| **UNS (Broker)** | Broker Central | Eclipse Mosquitto 2.x | Roteador central de eventos com autenticação e *Keep Alive*. |
| **Historiador (IT)** | Banco de Séries Temporais | InfluxDB 2.x *ou* TimescaleDB (PostgreSQL) *(a definir)* | Grava histórico de telemetria e transições de estado. |
| **Supervisão (IT)** | Dashboard / SCADA Web | Grafana *ou* FastAPI + Web/JS *(a definir)* | Exibe status da planta, alarmes e gráficos históricos. |
| **Infraestrutura** | Orquestração | Docker & Docker Compose | Isola redes (`ot_net` e `it_net`), volumes e facilita o deploy. |

### Segmentação de Rede (Purdue / IEC 62443)

- **`ot_net`:** Rede isolada para os simuladores OPC UA e o Edge Gateway.
- **`it_net`:** Rede isolada para o Broker MQTT, Historiador e Dashboard.
- O Dashboard **não** acessa os servidores OPC UA diretamente.

---

## Árvore de Tópicos (ISA-95 + Sparkplug B)

```text
spBv1.0/{group_id}/{message_type}/{edge_node_id}/{device_id}
```

### Exemplo aplicado ao cenário

- `group_id`: `weg_jaragua_estamparia` *(Enterprise + Site + Area)*
- `edge_node_id`: `linha_01_gw` *(Line + Gateway)*
- `device_id`: `prensa_01`, `cnc_01`, `esteira_01` *(Cell / Asset)*
- `message_type`: `NBIRTH`, `NDEATH`, `DBIRTH`, `DDEATH`, `DDATA`, `DCMD`

### Payload mínimo esperado (`DDATA` / `DBIRTH`)

- `timestamp` (UTC em milissegundos)
- `metrics`:
  - `status` (`RUN`, `IDLE`, `FAULT`)
  - `good_parts` (Int — contador cumulativo)
  - `bad_parts` (Int — contador cumulativo)
  - `temperature_c` (Float)
  - `vibration_mm_s` (Float)
  - `cycle_time_ms` (Int)

> *Caso a implementação inicial utilize JSON para depuração no MQTT Explorer, essa etapa será documentada como Fase 1 antes da migração para Protobuf binário.*

---

## Estrutura de Pastas Planejada

```text
VIGILIA/
├── docker-compose.yml
├── .env.example
├── README.md
├── docs/
│   ├── arquitetura.png
│   └── testes-falha.md
├── mosquitto/
│   └── config/
│       └── mosquitto.conf
├── simulator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── machine_sim.py
├── edge-gateway/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── gateway.py
├── historian-ingestor/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── ingestor.py
└── dashboard/                    # Opcional (caso seja FastAPI + frontend próprio)
```

---

## Roteiro de Implementação

- [ ] **Fase 1 — Infraestrutura Base:** `mosquitto` + banco de séries temporais no `docker-compose.yml` com redes `ot_net` e `it_net`. Validar no MQTT Explorer.
- [ ] **Fase 2 — Simulador OPC UA:** Container `simulator` com `prensa_01` primeiro, validado via UaExpert/script Python, depois escalado para `cnc_01` e `esteira_01`.
- [ ] **Fase 3 — Edge Gateway (OPC UA → MQTT):** Publicação de `NBIRTH`/`DBIRTH`/`DDATA` com *LWT* configurado para `NDEATH`. Teste obrigatório de `docker stop`.
- [ ] **Fase 4 — Historiador:** `historian-ingestor` assinando `spBv1.0/#` e gravando métricas no banco.
- [ ] **Fase 5 — Dashboard & Polimento:** Visualização em Dark Mode (com Light Mode), documentação de testes de falha e evidências.

---

## Decisões Pendentes Antes de Iniciar

- **Historiador:** `InfluxDB 2.x` vs `TimescaleDB / PostgreSQL`
- **Visualização:** `Grafana` vs `Dashboard próprio (FastAPI + HTML/JS Dark Mode)`
- **Payload MQTT:** `Protobuf` (Sparkplug B estrito) vs `JSON` inicial para depuração
