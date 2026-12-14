<div align="center">

# AI Customer Support Automation

**An event-driven customer support pipeline combining Gmail polling, FastAPI, Apache Kafka, PostgreSQL/Supabase, and Pydantic AI.**

[![Python](https://img.shields.io/badge/Python-3.9%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.128%2B-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-aiokafka-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Supabase-3ECF8E?logo=supabase&logoColor=white)](https://supabase.com/)
[![Pydantic AI](https://img.shields.io/badge/Pydantic%20AI-Claude%20Haiku%20%26%20Sonnet-E92063)](https://ai.pydantic.dev/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)
[![uv](https://img.shields.io/badge/uv-package%20manager-DE5FE9)](https://docs.astral.sh/uv/)

[Architecture](#-system-architecture) · [AI Decision Flow](#-ai-decision-pipeline) · [Database Schema](#-database-schema) · [Quick Start](#-quick-start) · [Docker Deployment](#-docker-deployment) · [Interactive Reference](#-interactive-reference)

</div>

---

## 🎯 What This Project Does

This service automates Tier-1 customer support for **Harbor & Pine** (an e-commerce store selling inflatable paddle boards and flat-pack shelving) with strict guardrails so the AI never guesses, promises unapproved shipments, or replies to automated mail:

- **Dual Ingestion**: Accepts support requests both from **Gmail** (background poller checking the `TEST` label) and over **HTTP** (`POST /support/requests`).
- **Safety Guards First**: Drops sent mail, self-addressed emails, `Auto-Submitted` out-of-office replies, bulk/list mail, and threads already marked `needs-human`.
- **Decoupled Event Streaming**: Publishes every validated request to an **Apache Kafka** topic (`customer-emails`) and processes it asynchronously with manual offset commits.
- **Two-Stage AI + Deterministic Rules**:
  1. **Classifier (`claude-haiku-5-5`)** triages the thread into a knowledge-base section and detects always-escalate triggers.
  2. **Support Agent (`claude-sonnet-5-5`)** queries the PostgreSQL `knowledge_base` via tools and drafts a plain-text reply.
  3. **Python Rules (`rules.py` & `decide.py`)** make the final call on whether to **reply** directly or **escalate** to a human (`needs-human` label + `proposed_action`).
- **Full Audit Trail**: Tracks idempotent event claims (`events`), conversation threads (`tickets`), inbound/outbound emails (`messages`), and store policies (`knowledge_base`).

---

## 🏗 System Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Ingestion Sources"]
        GM["Gmail Inbox\n(Label: TEST)"]
        HTTP["HTTP Client / Webhook\nPOST /support/requests"]
    end

    subgraph App["2. FastAPI Lifespan (app/main.py)"]
        POLLER["Gmail Poller\n(gmail_poller.py)"]
        GUARDS["Guards & Escalation Check\n(guards.py + is_escalated)"]
        API["FastAPI Route\n(api/routes.py)"]
        PROD["KafkaProducerManager\n(kafka/producer.py)"]
    end

    KAFKA[("Apache Kafka\nTopic: customer-emails")]

    subgraph Worker["3. Background Consumer (kafka/consumer.py)"]
        CONS["consume_emails()\nManual offset commit"]
        AI["AI Decision Pipeline\n(app/ai/decide.py)"]
        REPLY["Gmail Reply & Labels\n(app/gmail.py)"]
    end

    DB[("PostgreSQL / Supabase\nevents · tickets · messages · knowledge_base")]

    GM -->|"Poll every 30-60s"| POLLER
    POLLER --> GUARDS
    GUARDS -->|"Skipped: record in events"| DB
    GUARDS -->|"Valid email + label ai-processed"| PROD
    HTTP -->|"Validate schema"| API
    API --> PROD
    PROD -->|"JSON event"| KAFKA
    KAFKA --> CONS
    CONS -->|"Idempotent claim & save 'in'"| DB
    CONS -->|"channel = gmail"| AI
    AI <-->|"Tool calls: list_sections / get_section"| DB
    AI -->|"reply or escalate"| REPLY
    REPLY -->|"Save 'out' & ticket status"| DB
```

---

## 🧠 AI Decision Pipeline

The models **propose**; deterministic Python in `app/ai/decide.py` and `app/ai/rules.py` **decides**.

```mermaid
flowchart TD
    START(["Incoming Email Thread"]) --> GUARD{"guards.skip_reason\nor is_escalated?"}
    GUARD -->|"Yes"| SKIP(["Skip & mark ai-processed\nevents.status = skipped"])
    GUARD -->|"No"| CLF["classify(thread)\nHaiku triage + acknowledgement"]

    CLF --> ATT{"Has attachments\nor needs_human?"}
    ATT -->|"Yes"| ESC["Decision: ESCALATE\nSend acknowledgement note"]
    ATT -->|"No"| AGENT["write_reply(thread, section)\nSonnet + KB tools"]

    AGENT --> INFO{"action == escalate or\nnot enough_information?"}
    INFO -->|"Yes"| ESC
    INFO -->|"No"| ISSUE{"Product issue\nreported?"}

    ISSUE -->|"Yes"| RULES["resolve_issue(issue)\n(app/ai/rules.py)"]
    RULES --> STEP{"step in valve-check\nor ask-details?"}
    STEP -->|"No (e.g. ship-part, full-replacement)"| ESC2["Decision: ESCALATE\nwith proposed_action = step"]
    STEP -->|"Yes"| PROM{"promises_an_action?"}

    ISSUE -->|"No"| PROM
    PROM -->|"Yes"| ESC
    PROM -->|"No"| SEND["Decision: REPLY\nSend AI reply"]

    ESC --> OUT1["Add Gmail label: needs-human\ntickets.status = escalated"]
    ESC2 --> OUT1
    SEND --> OUT2["tickets.status = answered"]
```

---

## 🗄 Database Schema

Defined in [`supabase/migrations/20261201065100_create_tables.sql`](supabase/migrations/20261201065100_create_tables.sql) and accessed via [`app/db.py`](app/db.py).

```mermaid
erDiagram
    tickets ||--o{ messages : "has"
    events {
        bigint id PK
        text gmail_message_id UK
        text status "processing | processed | skipped | failed"
        int attempts
        text error
        jsonb result
        timestamptz created_at
        timestamptz processed_at
    }
    tickets {
        bigint id PK
        text gmail_thread_id UK
        text customer_email
        text subject
        text category
        text status "open | answered | escalated"
        text proposed_action
        timestamptz created_at
        timestamptz updated_at
    }
    messages {
        bigint id PK
        bigint ticket_id FK
        text gmail_message_id UK
        text direction "in | out"
        text from_address
        text body
        timestamptz created_at
    }
    knowledge_base {
        bigint id PK
        text section
        text title
        text content
        timestamptz updated_at
    }
```

---

## 📁 Project Structure

```text
ai-customer-support/
├── app/
│   ├── __init__.py                  # Configures shared `app.*` INFO logging
│   ├── config.py                    # Pydantic settings loaded from .env
│   ├── db.py                        # psycopg helpers for events, tickets, messages, KB
│   ├── gmail.py                     # Gmail API client, label helpers, thread formatting
│   ├── guards.py                    # skip_reason() loop/auto-reply/bulk-mail protection
│   ├── main.py                      # FastAPI app + lifespan (producer, consumer, poller)
│   ├── ai/
│   │   ├── ai.py                    # Sonnet support agent + DB knowledge-base tools
│   │   ├── classifier.py            # Haiku email classifier & escalation triage
│   │   ├── decide.py                # Combines classifier, agent, and rules into Decision
│   │   ├── rules.py                 # Deterministic product issue resolution rules
│   │   └── schemas.py               # Classification, Issue, AgentReply, Decision models
│   ├── api/
│   │   └── routes.py                # POST /support/requests -> publishes to Kafka
│   ├── kafka/
│   │   ├── producer.py              # KafkaProducerManager (aiokafka)
│   │   └── consumer.py              # Async Kafka consumer -> DB + AI decide/reply
│   ├── schemas/
│   │   └── support.py               # HTTP & Kafka event Pydantic schemas
│   └── services/
│       └── gmail_poller.py          # Polls Gmail TEST label -> guards -> Kafka
├── knowledge_base/                  # 6 Harbor & Pine policy/product Markdown files
├── evals/
│   ├── golden_emails.py             # 18 labeled test emails (section + action)
│   └── run_evals.py                 # pydantic-evals runner for decide()
├── scripts/
│   ├── get_refresh_token.py         # One-time Google OAuth refresh token helper
│   ├── gmail_check.py               # Manual Gmail label check & reply smoke script
│   ├── kafka_producer_check.py      # Manual Kafka test event publisher
│   ├── seed_knowledge_base.py       # Parses knowledge_base/*.md into PostgreSQL
│   ├── test_consumer_db.py          # Consumer + DB integration tests
│   ├── test_gmail_poller.py         # Poller, guards, and AI decision tests
│   └── test_support_api.py          # FastAPI + Kafka producer API tests
├── supabase/
│   └── migrations/
│       └── 20261201065100_create_tables.sql
├── playground/
│   └── try_pipeline.py              # Quick local script to test decide()
├── .vscode/
│   └── launch.json                  # Run/Debug FastAPI, Pytest, and Current File configs
├── .dockerignore
├── .env.example
├── Dockerfile                       # Python 3.9 + uv production image
├── docker-compose.yml               # Apache Kafka 4.4.0 + FastAPI app stack
└── pyproject.toml
```

---

## 🚀 Quick Start

### 1. Prerequisites
- Python **3.9+** (`uv` manages `.venv`)
- Docker Desktop running a local **Apache Kafka** broker on `localhost:9092` with topic `customer-emails`
- A **PostgreSQL / Supabase** database with [`supabase/migrations/20261201065100_create_tables.sql`](supabase/migrations/20261201065100_create_tables.sql) applied
- Gmail OAuth credentials + `ANTHROPIC_API_KEY` in `.env` (copied from [`.env.example`](.env.example))

### 2. Install Dependencies & Seed the Knowledge Base
```powershell
uv sync
uv run python -m scripts.seed_knowledge_base
```

### 3. Run the Entire Application
A single Uvicorn command starts **FastAPI**, the **Kafka producer**, the **Kafka consumer**, and the **Gmail poller**:
```powershell
uv run uvicorn app.main:app --reload
```
- **Health check**: `http://127.0.0.1:8000/health`
- **Swagger UI**: `http://127.0.0.1:8000/docs`

### 4. Run Automated Tests & Evals
```powershell
# Unit & integration tests (mocked Gmail, Kafka, DB, and AI)
uv run pytest -v

# Live AI evaluation suite against the 18 golden emails
uv run python -m evals.run_evals
```

---

## 🐳 Docker Deployment

[`docker-compose.yml`](docker-compose.yml) packages **Apache Kafka (`apache/kafka:4.4.0`)** and the **FastAPI + Poller + Consumer** app ([`Dockerfile`](Dockerfile)) on a shared Docker network:

- `kafka` runs in single-node KRaft mode with a `kafka_data` volume and broker healthcheck.
- `app` waits for `kafka` to become healthy, overrides `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, loads secrets at runtime from `.env`, and binds `127.0.0.1:8000:8000` (accessible only over SSH tunnel, never exposed publicly).

### Deploy to a Remote VM (e.g., GCP `support-vps`)
1. **Copy project files & `.env` from PowerShell**:
   ```powershell
   ssh support-vps "mkdir -p ~/ai-customer-support"
   scp Dockerfile docker-compose.yml .dockerignore pyproject.toml uv.lock .python-version .env support-vps:~/ai-customer-support/
   scp -r app knowledge_base scripts support-vps:~/ai-customer-support/
   ```
2. **Build and start the stack on the VM**:
   ```bash
   cd ~/ai-customer-support
   docker compose up -d --build
   docker compose exec app python -m scripts.seed_knowledge_base
   docker compose logs -f app
   ```
3. **Access `/health` or `/docs` securely via SSH tunnel**:
   ```powershell
   ssh -L 8000:localhost:8000 support-vps
   ```

---

## 🔎 Interactive Reference

<details>
<summary><b>1. Gmail Labels & Guard Rules</b> — how emails are filtered and tracked</summary>

| Label / Rule | File | Purpose |
| :--- | :--- | :--- |
| `TEST` (`TARGET_LABEL`) | [`app/services/gmail_poller.py`](app/services/gmail_poller.py) | Only emails with this label are fetched by the poller. |
| `ai-processed` (`PROCESSED_LABEL`) | [`app/gmail.py`](app/gmail.py) | Applied after an email is queued to Kafka or skipped, preventing duplicate polling. |
| `needs-human` (`ESCALATED_LABEL`) | [`app/gmail.py`](app/gmail.py) | Applied when AI escalates a ticket; any thread with this label is skipped until a human removes it. |
| `skip_reason()` | [`app/guards.py`](app/guards.py) | Skips `SENT` messages, emails from our own Gmail address, `Auto-Submitted != no`, and `Precedence: bulk/list/junk`. |

</details>

<details>
<summary><b>2. HTTP Endpoints & Sample Payloads</b> — testing via PowerShell or Swagger</summary>

#### `GET /health`
Returns `{"status": "ok"}`.

#### `POST /support/requests` (`202 Accepted`)
Publishes a validated request directly into Kafka (`customer-emails`):
```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://127.0.0.1:8000/support/requests" `
  -ContentType "application/json" `
  -Body '{"sender":"customer@example.com","subject":"Order delivery issue","body":"My order has not arrived yet."}'
```

Optional fields: `email_id`, `thread_id` (groups follow-up messages onto the same ticket), and `channel` (defaults to `"api"`).

</details>

<details>
<summary><b>3. Environment Variables (<code>.env.example</code>)</b></summary>

| Variable | Default | Description |
| :--- | :--- | :--- |
| `GOOGLE_CLIENT_ID` | *(required)* | Google OAuth client ID |
| `GOOGLE_CLIENT_SECRET` | *(required)* | Google OAuth client secret |
| `GOOGLE_REFRESH_TOKEN` | *(required)* | Gmail OAuth refresh token (generate via `scripts/get_refresh_token.py`) |
| `DATABASE_URL` | *(required)* | PostgreSQL / Supabase connection string |
| `ANTHROPIC_API_KEY` | *(required for AI)* | Anthropic API key for Pydantic AI |
| `CLASSIFIER_MODEL` | `anthropic:claude-haiku-5-5` | Model used by `app/ai/classifier.py` |
| `AGENT_MODEL` | `anthropic:claude-sonnet-5-5` | Model used by `app/ai/ai.py` |
| `POLL_INTERVAL_SECONDS` | `60` (`30` in `.env.example`) | Gmail polling interval in seconds |
| `GMAIL_POLL_ENABLED` | `true` | Enables/disables the background Gmail poller |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_REQUESTS_TOPIC` | `customer-emails` | Kafka topic for incoming requests |
| `KAFKA_CONSUMER_GROUP` | `customer-support-group` | Kafka consumer group ID |

</details>

<details>
<summary><b>4. Knowledge Base Sections (20 entries across 6 files)</b></summary>

| File | Section Key | Entries |
| :--- | :--- | :--- |
| [`knowledge_base/paddle-boards.md`](knowledge_base/paddle-boards.md) | `paddle-boards` | 5 (`Sizes`, `What is in the box`, `Inflation`, `Valve check for slow leaks`, `Problems and what happens next`) |
| [`knowledge_base/shelving.md`](knowledge_base/shelving.md) | `shelving` | 4 (`Models and finishes`, `Parts lists`, `Assembly tips`, `Problems and what happens next`) |
| [`knowledge_base/returns-and-warranty.md`](knowledge_base/returns-and-warranty.md) | `returns-and-warranty` | 3 (`Returns`, `Warranty`, `Other products`) |
| [`knowledge_base/shipping.md`](knowledge_base/shipping.md) | `shipping` | 3 (`Orders`, `Replacement parts`, `Countries`) |
| [`knowledge_base/brand-and-tone.md`](knowledge_base/brand-and-tone.md) | `brand-and-tone` | 3 (`Voice`, `Sign-off`, `Never`) |
| [`knowledge_base/escalation-rules.md`](knowledge_base/escalation-rules.md) | `escalation-rules` | 2 (`Always escalate`, `What the customer hears`) |

</details>

<details>
<summary><b>5. VS Code Launch Configurations & Helper Scripts</b></summary>

Configured in [`.vscode/launch.json`](.vscode/launch.json):
- **Run FastAPI Server (Uvicorn)** — starts Uvicorn with `--reload`
- **Debug FastAPI Server (No Reload)** — runs without `--reload` for reliable breakpoints
- **Run Pytest** — runs `pytest -v` against `scripts/`
- **Debug Current File** — runs the active file with `PYTHONPATH` set to the workspace root

Manual helper scripts in `scripts/`:
- `uv run python scripts/get_refresh_token.py` — generate Gmail OAuth refresh token
- `uv run python scripts/gmail_check.py` — check & reply to a single `TEST`-labeled email
- `uv run python scripts/kafka_producer_check.py` — publish a sample payload directly to Kafka

</details>

<details>
<summary><b>6. Useful Kafka Commands (Docker)</b></summary>

Stop Uvicorn (`Ctrl+C`) first before resetting offsets or deleting topics:

```powershell
# Inspect topic partitions and offsets
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic customer-emails

# Skip any backlog by moving consumer group offset to latest
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group customer-support-group --topic customer-emails --reset-offsets --to-latest --execute
```

</details>
