# clinic-scheduler

Appointment scheduling and no-show control SaaS for small clinics. Event-driven backend with Node.js, TypeScript, PostgreSQL and Kafka, plus a Next.js front-end.

> **Status:** Milestone 1 in progress — local Docker Compose infrastructure is running and the Prisma 8 data contract (`src/prisma/contract.prisma`) is drafted. Next: emit the contract, create/apply migrations (including the `appointment_no_overlap` constraint), and build the base API. See the [roadmap](#roadmap).
>
> **Resumo (PT-BR):** SaaS de agenda e controle de faltas para clínicas pequenas (psicólogos, fisioterapeutas, dentistas). Evita agendamento duplo direto no banco, envia lembretes automáticos com link de confirmação e preenche horários cancelados com uma lista de espera. Projeto de portfólio com foco em backend e infraestrutura: arquitetura orientada a eventos (Kafka + Transactional Outbox), containers, CI/CD e, no final, Kubernetes.

---

## The problem

Small clinics lose revenue every week to patients who don't show up, and confirm appointments by hand over WhatsApp. This project automates the loop:

1. The patient receives a reminder (24h and 2h before) with a confirm/cancel link.
2. A cancelled slot is offered to the waitlist.
3. The clinic tracks its no-show rate over time.

## Features

Legend: ✅ done · 🚧 in progress · ⬜ planned

| Feature | Status |
|---|---|
| Local infrastructure (PostgreSQL 19, Kafka KRaft, topic init, Kafka UI, pgAdmin) | ✅ |
| Multi-tenant data model in Prisma 8 (`contract.prisma`) | 🚧 |
| Conflict-free booking (`EXCLUDE USING gist` constraint in PostgreSQL) | ⬜ |
| Auth, multi-tenant clinics, users and roles (`OWNER`, `PROFESSIONAL`, `RECEPTION`) | ⬜ |
| Professionals, patients and weekly availability rules | ⬜ |
| Public confirm/cancel link (idempotent, SHA-256 token hash) | ⬜ |
| Automated reminders by e-mail | ⬜ |
| Waitlist that fills cancelled slots | ⬜ |
| No-show dashboard (Next.js) | ⬜ |
| LGPD basics: consent record and patient anonymization | ⬜ |

## Architecture

```mermaid
flowchart LR
    Staff([Clinic staff]) --> Web[Web<br/>Next.js]
    Patient([Patient]) -->|confirm / cancel link| Web
    Web --> API[API<br/>Fastify]
    API -->|same transaction| PG[(PostgreSQL 19<br/>appointments + outbox)]
    PG --> Relay[Relay<br/>outbox to Kafka]
    Relay --> K{{Kafka KRaft}}
    Sched[Scheduler<br/>due reminders] --> PG
    Sched --> K
    K --> C1[Consumer<br/>reminders + e-mail]
    K --> C2[Consumer<br/>waitlist]
    K --> C3[Consumer<br/>metrics]
    K -.failed after retries.-> DLQ[[DLQ topics]]
```

**Flow of a booking**

1. `POST /appointments` writes the `Appointment` and an `OutboxEvent` in **one transaction**.
2. The **relay** reads pending outbox rows with `SELECT ... FOR UPDATE SKIP LOCKED` and publishes them to Kafka.
3. Consumers react to `appointment.created` / `appointment.cancelled` (create reminders, cancel pending reminders, offer the slot to the waitlist, update metrics), recording `(eventId, consumer)` in `ProcessedEvent`.
4. The **scheduler** finds due reminders (`status = 'PENDING'` and `sendAt <= now()`) with `SELECT ... FOR UPDATE SKIP LOCKED` and publishes `reminder.due`; the e-mail consumer sends them.

### Kafka topics

| Topic | Partitions | Partition key | Purpose |
|---|---|---|---|
| `appointment.created` | 3 | `clinicId` | generate reminders |
| `appointment.cancelled` | 3 | `clinicId` | cancel reminders, offer slot to waitlist |
| `appointment.confirmed` | 3 | `appointmentId` | metrics |
| `reminder.due` | 3 | `appointmentId` | send e-mail |
| `<topic>.dlq` | 1 | n/a | messages that failed after retries (one DLQ per topic) |

Topics are created idempotently by the `kafka-init` service in [docker-compose.yml](docker-compose.yml). Automatic topic creation is disabled (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`) so a typo in a topic name fails loudly instead of creating a stray topic.

## Data model overview

The contract lives in [src/prisma/contract.prisma](src/prisma/contract.prisma) (Prisma 8 PSL):

| Model | Purpose | Key constraints / indexes |
|---|---|---|
| `Clinic` | Tenant root with its own `timezone` (`America/Sao_Paulo` default) | `slug @unique` |
| `User` | Staff account (`OWNER`, `PROFESSIONAL`, `RECEPTION`) | `@@unique([clinicId, email])` |
| `Professional` | Bookable practitioner (optionally linked to a `User`) | `userId @unique`, `slotDurationMin` |
| `AvailabilityRule` | Weekly working hours in minutes since midnight | `@@index([professionalId, dayOfWeek])`, `@@check` on day (`0..6`) and range (`0..1440`) |
| `Patient` | Patient record with LGPD `consentGivenAt` and `anonymizedAt` | `@@unique([clinicId, email])` (nullable email supports anonymization) |
| `Appointment` | Core booking entity (`SCHEDULED`, `CONFIRMED`, `CANCELLED`, `COMPLETED`, `NO_SHOW`) | `confirmTokenHash @unique`, `@@check("endsAt" > "startsAt")`, `@@index([clinicId, startsAt])`, `@@index([professionalId, startsAt])`, planned `EXCLUDE USING gist` (`appointment_no_overlap`) |
| `Reminder` | Scheduled reminder (`BEFORE_24H`, `BEFORE_2H`) | `@@unique([appointmentId, type])`, `@@index([status, sendAt])` |
| `WaitlistEntry` | FIFO waitlist entry for cancelled slots | `@@index([clinicId, professionalId, status, createdAt])` |
| `OutboxEvent` | Transactional Outbox row (`payload` stored as `jsonb`) | `@@index([status, createdAt])` |
| `ProcessedEvent` | Idempotency ledger for Kafka consumers | Composite PK `@@id([eventId, consumer])` |

Enums use `@@type("pg/text@1")`: Prisma 8 stores them as PostgreSQL `TEXT` columns and enforces valid values through generated `CHECK` constraints. This integrates directly with the partial `WHERE ("status" IN ('SCHEDULED', 'CONFIRMED'))` predicate on `appointment_no_overlap` and simplifies evolving enum values compared to `ALTER TYPE`.

The `extension btree_gist {}` block declares PostgreSQL's `btree_gist` extension directly in the contract so migrations and `db verify` recognize it.

## Design decisions and trade-offs

Some decisions below describe the target design. The [roadmap](#roadmap) shows what is already implemented.

**Double booking is prevented by the database, not by application code.**
A custom PostgreSQL `EXCLUDE USING gist` constraint (`appointment_no_overlap`) rejects overlapping `tstzrange("startsAt", "endsAt")` values for the same `professionalId` while `status IN ('SCHEDULED', 'CONFIRMED')`. Checking "is the slot free?" in code is subject to race conditions; the constraint is not. The API only translates that violation into `409 Conflict`.

**Domain invariants live in `CHECK` constraints too.**
`AvailabilityRule` checks valid weekdays (`0..6`) and minute ranges (`0 <= startMinute < endMinute <= 1440`), and `Appointment` enforces `"endsAt" > "startsAt"`.

**Transactional Outbox.**
Saving to PostgreSQL and publishing to Kafka are two separate systems, so one can succeed while the other fails. Writing `Appointment` and `OutboxEvent` in the same transaction guarantees that an event exists if and only if the booking does.

**Idempotent consumers.**
Kafka delivers *at least once*, so duplicates happen. Each consumer records `(eventId, consumer)` in `ProcessedEvent` and skips duplicates. The composite key lets different consumers process the same event independently.

**Time lives in PostgreSQL, not in Kafka.**
Kafka does not schedule messages for the future. Reminders are rows with a `sendAt`; the scheduler publishes `reminder.due` when they are due.

**Partition keys preserve order.**
Events for the same clinic or appointment land in the same partition, so a cancellation is never processed before its creation.

**`SELECT ... FOR UPDATE SKIP LOCKED` in the relay and scheduler.**
Multiple replicas can poll safely in parallel; each replica locks and claims a disjoint batch.

**Tenant isolation in the API.**
Every query is scoped by the `clinicId` extracted from the authenticated token. The API enforces this rule and tests verify cross-tenant access is blocked.

**Timestamps with time zone.**
Prisma 8's `DateTime` maps to PostgreSQL `timestamptz(3)`, which `tstzrange("startsAt", "endsAt")` requires. Each clinic stores its own `timezone` for display and reminder scheduling.

**Public confirmation links store only token hashes.**
Confirm/cancel links carry a cryptographically random token; the database stores only its SHA-256 hash (`confirmTokenHash`), so a database leak does not expose usable links.

**Authentication.**
Planned: short-lived JWT access tokens, `argon2id` password hashing, and one `JWT_SECRET` per environment. Key rotation (`kid` header + previous key support) is a planned evolution.

**Why Kafka for a small clinic?**
PostgreSQL plus a simple queue would suffice at this scale. Kafka is chosen deliberately to practice event-driven architecture (outbox, partitioning, at-least-once delivery, DLQ).

**Prisma 8 (release candidate) with PostgreSQL 19.**
This project uses Prisma 8's contract-first workflow (`contract.prisma` → `contract.json` + `contract.d.ts`). The trade-off is less community material than Prisma 7 (which remains a fallback if a blocking issue appears). In [prisma.config.ts](prisma.config.ts), `requiredCapabilities` currently uses `postgres18` because `@prisma/orm-postgres@8.0.0-rc.28` does not export `postgres19` yet — the capability list describes the minimum required SQL features, which PostgreSQL 19 supports.

**Next.js for the front-end.**
The dashboard is a thin client over the Fastify API. Next.js is widely used in the market and supports server-side handling of auth cookies, at the cost of one extra Node service to build and operate.

**Local services are bound to `127.0.0.1`.**
Development ports are published only on loopback so databases and admin UIs are not exposed to the local network. Inter-container traffic still works over the internal Docker network.

**Configuration only through environment variables.**
Secrets live only in `.env` (git-ignored). No credentials belong in source code or committed config files.

## Tech stack

| Layer | Choice |
|---|---|
| Language | TypeScript on Node.js 26 (see [.nvmrc](.nvmrc)) |
| API | Fastify, Zod |
| Auth | JWT, argon2id (planned) |
| Database | PostgreSQL 19 (`postgres:19.0-alpine`), Prisma 8 (release candidate) |
| Messaging | Apache Kafka 3.9 (KRaft mode, no ZooKeeper); client library to be confirmed in Milestone 2 |
| E-mail | Nodemailer, Mailpit for local development (planned) |
| Front-end | Next.js (React), planned for Milestone 3 |
| Tests | Vitest, Supertest (planned) |
| Local infra | Docker Compose, Kafka UI, pgAdmin |
| CI/CD | GitHub Actions (planned) |
| Observability | Structured logs (pino), Prometheus and Grafana (planned) |
| Orchestration | Kubernetes, in a separate branch (Milestone 4) |

## Getting started

### Prerequisites

- Docker Desktop (or Docker Engine) with Docker Compose
- Node.js 26 (see [.nvmrc](.nvmrc)), ideally via `fnm` or `nvm` (`nvm-windows` does not read `.nvmrc`: run `nvm use 26`)

### 1. Configure the environment

```bash
cp .env.example .env          # PowerShell: Copy-Item .env.example .env
```

Set all required variables in `.env` (never commit it):

```env
# --- PostgreSQL (read by docker compose) ---
POSTGRES_USER=app
POSTGRES_PASSWORD=
POSTGRES_DB=agenda

# --- Application ---
# Replace secret_here with the same value as POSTGRES_PASSWORD.
DATABASE_URL="postgresql://app:secret_here@localhost:5432/agenda"
KAFKA_BROKERS="localhost:9092"

# --- Auth ---
# Generate with: node -e "console.log(require('node:crypto').randomBytes(64).toString('hex'))"
JWT_SECRET=

# --- pgAdmin (local development only) ---
PGADMIN_DEFAULT_EMAIL=admin@local.dev
PGADMIN_DEFAULT_PASSWORD=
```

Generate URL-safe random passwords separately for each secret:

```bash
node -e "console.log(require('node:crypto').randomBytes(24).toString('base64url'))"
```

`base64url` avoids reserved URL characters inside `DATABASE_URL`.

| Variable | Used by | Purpose |
|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | docker compose | initializes the PostgreSQL database on first start of an empty volume (`pgdata19`) |
| `DATABASE_URL` | Prisma CLI, application | PostgreSQL connection string (password must match `POSTGRES_PASSWORD`) |
| `KAFKA_BROKERS` | application | Kafka bootstrap address from the host machine (`localhost:9092`) |
| `JWT_SECRET` | API | signs access tokens; unique per environment |
| `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` | docker compose | intended pgAdmin login credentials (development only) |

> **Note:** In [docker-compose.yml](docker-compose.yml), PostgreSQL 18+/19 requires mounting the volume at `/var/lib/postgresql` (not `/var/lib/postgresql/data`). This repo uses `pgdata19:/var/lib/postgresql`.

### 2. Start the infrastructure

```bash
docker compose config    # optional: validate the compose file
docker compose up -d
docker compose ps        # postgres and kafka should be "healthy"
```

| Service | Address |
|---|---|
| PostgreSQL 19 | `localhost:5432` (credentials from `.env`) |
| Kafka (from your machine) | `localhost:9092` |
| Kafka UI | http://localhost:8081 |
| pgAdmin | http://localhost:5050 |

All ports are bound to `127.0.0.1`. Kafka topics are created by `kafka-init` (which exits with code `0` once done). When registering PostgreSQL inside pgAdmin, use host `postgres` (the Compose service name), not `localhost`.

### 3. Install dependencies

```bash
npm install
```

### 4. Emit the contract and run migrations

Use the npm script or `npm exec` so the **project's installed** Prisma version runs (avoid unpinned `npx prisma`):

```bash
npm run contract:emit                               # builds src/prisma/contract.json + contract.d.ts
npm exec prisma -- migration plan --name init       # plans a migration from the emitted contract
npm exec prisma -- db migrate                       # applies pending migrations
npm exec prisma -- db verify                        # verifies live DB schema against the contract
```

> **Note:** Migrations (including the custom `no_overlap` migration adding `appointment_no_overlap`) are the next step of Milestone 1.

### 5. Run the services

> Coming in Milestones 1 and 2: API, relay, scheduler and consumers. Start commands will be documented here.

## Project structure

```text
clinic-scheduler/
├── docker-compose.yml          # PostgreSQL 19, Kafka (KRaft), kafka-init, Kafka UI, pgAdmin
├── Dockerfile                  # planned: single image for all backend processes
├── prisma.config.ts            # Prisma 8 CLI configuration
├── prisma-8.md                 # Prisma 8 quick reference generated by init
├── package.json
├── tsconfig.json
├── .env.example
├── .nvmrc
├── migrations/                 # planned: Prisma 8 migration packages and snapshots
├── src/
│   ├── prisma/
│   │   ├── contract.prisma     # data model (Prisma 8 contract)
│   │   ├── contract.json       # emitted contract IR (do not edit)
│   │   ├── contract.d.ts       # emitted TypeScript contract types (do not edit)
│   │   └── db.ts               # runtime client entry point
│   ├── shared/                 # planned: config, logger, kafka, event types
│   ├── api/                    # planned: Fastify routes, auth, booking rules
│   ├── relay/                  # planned: outbox -> Kafka
│   ├── scheduler/              # planned: due reminders -> Kafka
│   └── consumers/              # planned: reminders, waitlist, metrics, e-mail
├── test/                       # planned: Vitest + Supertest suite
└── web/                        # planned (Milestone 3): Next.js front-end
```

One Docker image will run every backend process; only the start command changes. Every process will handle `SIGTERM` for graceful shutdown and the API will expose `/health`, preparing the codebase for Kubernetes.

## Security notes

- Secrets live only in `.env` (git-ignored); `.env.example` holds placeholders only.
- Passwords and `JWT_SECRET` are generated randomly, one per purpose, and never shared across environments.
- Public confirmation links store only the SHA-256 hash (`confirmTokenHash`).
- Local services are bound to `127.0.0.1`.
- Planned: short-lived access tokens, refresh tokens, rate limiting, and JWT key rotation.

## Roadmap

- [x] **Local infrastructure:** Docker Compose with PostgreSQL 19, Kafka 3.9 (KRaft), topic initialization, Kafka UI and pgAdmin
- [ ] **Milestone 1 — Base:** Prisma 8 contract emit and migrations (including `appointment_no_overlap`), API, auth, multi-tenancy, conflict-free booking, tests, Dockerfile, `/health`, CI
- [ ] **Milestone 2 — Events:** outbox, relay, idempotent consumers, retry and DLQ, scheduler, e-mail (Mailpit locally)
- [ ] **Milestone 3 — Production:** Next.js front-end (dashboard and public confirmation page), no-show dashboard, public deploy, CD, metrics (Prometheus/Grafana), load test results
- [ ] **Milestone 4 — Kubernetes:** separate branch with Deployments, Services, Ingress, probes, HPA and scaling consumers by lag

## Testing

> Test commands and coverage notes will be added in Milestone 1 (Vitest + Supertest, plus SQL verification of `appointment_no_overlap`).

## License

MIT — see [LICENSE](LICENSE).

## Author

**Ryann** — [LinkedIn](https://www.linkedin.com/in/jos%C3%A9-ryann/) · [GitHub](https://github.com/RyannFB)
