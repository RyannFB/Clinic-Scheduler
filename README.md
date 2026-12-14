# clinic-scheduler

Appointment scheduling and no-show control SaaS for small clinics. Event-driven backend with Node.js, TypeScript, PostgreSQL and Kafka, plus a Next.js front-end.

> **Status:** Milestone 1 in progress (local infrastructure is ready; Prisma 8 data model and base API are next). See the [roadmap](#roadmap).
>
> **Resumo (PT-BR):** SaaS de agenda e controle de faltas para clínicas pequenas (psicólogos, fisioterapeutas, dentistas). Evita agendamento duplo direto no banco, envia lembretes automáticos com link de confirmação e preenche horários cancelados com uma lista de espera. Projeto de portfólio com foco em backend e infraestrutura: arquitetura orientada a eventos (Kafka + Transactional Outbox), containers, CI/CD e, no final, Kubernetes.

---

## The problem

Small clinics lose revenue every week to patients who don't show up, and confirm appointments by hand over WhatsApp. This project automates the loop:

1. The patient receives a reminder (24h and 2h before) with a confirm/cancel link.
2. A cancelled slot is offered to the waitlist.
3. The clinic sees its no-show rate over time.

## Features

Legend: ✅ done · 🚧 in progress · ⬜ planned

| Feature | Status |
|---|---|
| Multi-tenant clinics, users and roles (owner, professional, reception) | ⬜ |
| Professionals, patients and weekly availability rules | ⬜ |
| Conflict-free booking (enforced by the database) | ⬜ |
| Public confirm/cancel link (idempotent) | ⬜ |
| Automated reminders by e-mail | ⬜ |
| Waitlist that fills cancelled slots | ⬜ |
| No-show dashboard | ⬜ |
| LGPD basics: consent record and patient anonymization | ⬜ |

## Architecture

```mermaid
flowchart LR
    Staff([Clinic staff]) --> Web[Web<br/>Next.js]
    Patient([Patient]) -->|confirm / cancel link| Web
    Web --> API[API<br/>Fastify]
    API -->|same transaction| PG[(PostgreSQL<br/>appointments + outbox)]
    PG --> Relay[Relay<br/>outbox to Kafka]
    Relay --> K{{Kafka}}
    Sched[Scheduler<br/>due reminders] --> PG
    Sched --> K
    K --> C1[Consumer<br/>reminders + e-mail]
    K --> C2[Consumer<br/>waitlist]
    K --> C3[Consumer<br/>metrics]
    K -.failed after retries.-> DLQ[[DLQ topics]]
```

**Flow of a booking**

1. `POST /appointments` writes the `Appointment` and an `OutboxEvent` in **one transaction**.
2. The **relay** reads unpublished outbox rows and publishes them to Kafka.
3. Consumers react to `appointment.created` / `appointment.cancelled` (create reminders, offer the slot to the waitlist, update metrics).
4. The **scheduler** finds reminders whose `sendAt` has passed and publishes `reminder.due`; the e-mail consumer sends them.

### Kafka topics

| Topic | Partitions | Partition key | Purpose |
|---|---|---|---|
| `appointment.created` | 3 | `clinicId` | generate reminders |
| `appointment.cancelled` | 3 | `clinicId` | cancel reminders, offer slot to waitlist |
| `appointment.confirmed` | 3 | `appointmentId` | metrics |
| `reminder.due` | 3 | `appointmentId` | send e-mail |
| `<topic>.dlq` | 1 | n/a | messages that failed after retries (one DLQ per topic) |

Topics are created by the `kafka-init` service in `docker-compose.yml`; automatic topic creation is disabled so a typo in a name cannot create a stray topic.

## Design decisions and trade-offs

Some decisions below describe the target design. The [roadmap](#roadmap) shows what is already implemented.

**Double booking is prevented by the database, not by application code.**
A PostgreSQL `EXCLUDE USING gist` constraint rejects overlapping appointments for the same professional (only `SCHEDULED` and `CONFIRMED` ones, so a cancelled slot can be booked again). Checking "is the slot free?" in code is subject to race conditions; the constraint is not. The API only translates the violation into `409 Conflict`.

**Transactional Outbox.**
Saving to the database and publishing to Kafka are two systems, so one can succeed while the other fails. Writing the event to an `outbox` table in the same transaction guarantees that an event exists if and only if the appointment does.

**Idempotent consumers.**
Kafka delivers *at least once*, so the same message can arrive twice. Each consumer records `(eventId, consumer)` in a `ProcessedEvent` table and skips duplicates. The key is composite so different consumers can process the same event independently.

**Time lives in PostgreSQL, not in Kafka.**
Kafka does not schedule messages for the future. Reminders are rows with a `sendAt`; the scheduler publishes them when they are due.

**Partition keys preserve order.**
Events for the same clinic or appointment land in the same partition, so a cancellation is never processed before its creation.

**`SELECT ... FOR UPDATE SKIP LOCKED` in the relay and scheduler.**
Multiple replicas can run safely; each one takes a different batch.

**Tenant isolation in the API.**
Every query is scoped by the `clinicId` taken from the authenticated token. The database does not prevent mixing rows from different clinics, so this rule is enforced in the API and covered by tests.

**Timestamps with time zone.**
Appointment times are stored as `timestamptz`, which the overlap constraint relies on. Each clinic has its own time zone for display and for computing reminder times.

**Public confirmation links use random tokens.**
The confirm/cancel link carries a cryptographically random token (not a guessable id), and only its hash is stored in the database.

**Authentication.**
JWT with a short-lived access token, passwords hashed with a slow algorithm (argon2id), and a single `JWT_SECRET` per environment. Key rotation (with a `kid` header and support for a previous key) is a planned evolution.

**Why Kafka for a small clinic?**
Honestly, Postgres plus a simple queue would be enough at this scale. Kafka was chosen deliberately to demonstrate event-driven design (outbox, partitioning, at-least-once delivery, DLQ). It is the kind of system that would justify Kafka at larger scale.

**Prisma 8 (release candidate) instead of the stable Prisma 7.**
I chose the newest major version to work with its contract-based workflow and to stay current. The trade-off is less community material and a version that may still change before the final release. Prisma 7 remains fully supported and is the fallback if a blocking problem appears.

**Next.js for the front-end.**
The dashboard is a thin client over the Fastify API. I chose Next.js (instead of a plain Vite SPA) because it is widely used in the market and lets the server side handle authentication cookies safely. The trade-off is one more Node service to build, containerize and operate.

**Local services are bound to `127.0.0.1`.**
Development databases and admin UIs use simple credentials, so their ports are published only on the loopback interface and are not reachable from other devices on the network. Containers talk to each other through the internal Docker network, which this does not affect.

**Configuration only through environment variables.**
Credentials are read from `.env` (git-ignored). `docker-compose.yml` refuses to start if a required variable is missing, instead of silently falling back to a weak default.

## Tech stack

| Layer | Choice |
|---|---|
| Language | TypeScript on Node.js 26 (see `.nvmrc`) |
| API | Fastify, Zod |
| Auth | JWT, argon2id (planned) |
| Database | PostgreSQL 16, Prisma 8 (release candidate) |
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
- Node.js 26 (see `.nvmrc`), ideally via `fnm` or `nvm` (`nvm-windows` does not read `.nvmrc`: run `nvm use 26`)

### 1. Configure the environment

```bash
cp .env.example .env          # PowerShell: Copy-Item .env.example .env
```

Edit `.env` and replace every placeholder with your own values:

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

Generate each password separately (use a different value for each one):

```bash
node -e "console.log(require('node:crypto').randomBytes(24).toString('base64url'))"
```

`base64url` only produces URL-safe characters, which matters because the password is embedded in `DATABASE_URL`. Never commit `.env`.

| Variable | Used by | Purpose |
|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | docker compose | creates the database on first start |
| `DATABASE_URL` | Prisma CLI, application | connection string; the password must match `POSTGRES_PASSWORD` |
| `KAFKA_BROKERS` | application | broker address as seen from your machine |
| `JWT_SECRET` | API | signs access tokens; must be unique per environment |
| `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD` | docker compose | pgAdmin login (development only) |

### 2. Start the infrastructure

```bash
docker compose up -d
docker compose ps        # postgres and kafka should be "healthy"
```

| Service | Address |
|---|---|
| PostgreSQL | `localhost:5432` (credentials from your `.env`) |
| Kafka (from your machine) | `localhost:9092` |
| Kafka UI | http://localhost:8081 |
| pgAdmin | http://localhost:5050 (credentials from your `.env`) |

All ports are bound to `127.0.0.1`, so these services are not reachable from other devices on your network. Kafka topics are created by the `kafka-init` service. In pgAdmin, register the server with host `postgres` (the container name), not `localhost`.

### 3. Install dependencies

```bash
npm install
```

### 4. Set up the database

> To be finalized in Milestone 1, once the data model is written. With Prisma 8 the workflow is:

```bash
npx prisma contract emit                       # builds the contract files (replaces `prisma generate`)
npx prisma db init                             # first time only: creates tables in an EMPTY database
npx prisma migration plan --name <name>        # after each change to the contract
npx prisma db migrate                          # applies planned migrations
```

### 5. Run the services

> Coming in Milestone 1 and 2: API, relay, scheduler and consumers. Start commands will be documented here.

## Project structure

```
clinic-scheduler/
├── docker-compose.yml
├── Dockerfile              # one image for every backend process
├── prisma.config.ts        # Prisma 8 CLI configuration
├── prisma/
│   └── contract.prisma     # data model (Prisma 8 "contract")
├── migrations/             # planned and applied migrations
├── src/
│   ├── shared/             # db client, kafka, config, logger, event types
│   ├── api/                # Fastify routes, auth, booking rules
│   ├── relay/              # outbox -> Kafka
│   ├── scheduler/          # due reminders -> Kafka
│   └── consumers/          # reminders, waitlist, metrics, e-mail
├── test/
└── web/                    # Next.js front-end (own package.json and Dockerfile, Milestone 3)
```

One Docker image runs every backend process; only the start command changes. Each process handles `SIGTERM` for graceful shutdown and the API exposes a `/health` endpoint, so the same code can move to Kubernetes unchanged. The folder layout may change as the project grows.

## Security notes

- Secrets live only in `.env` (git-ignored); `.env.example` has no real values.
- Passwords and `JWT_SECRET` are generated randomly, one per purpose, and never shared between environments.
- Local services are reachable only from the host machine (`127.0.0.1`).
- Planned: short-lived access tokens, refresh tokens, rate limiting, and key rotation for JWT signing.

## Roadmap

- [x] **Local infrastructure:** Docker Compose with PostgreSQL, Kafka (KRaft), topic initialization, Kafka UI and pgAdmin
- [ ] **Milestone 1 — Base:** Prisma 8 data model and migrations (including the no-overlap constraint), API, auth, multi-tenancy, conflict-free booking, tests, Dockerfile, `/health`, CI
- [ ] **Milestone 2 — Events:** outbox, relay, idempotent consumers, retry and DLQ, scheduler, e-mail (Mailpit locally)
- [ ] **Milestone 3 — Production:** Next.js front-end (dashboard and public confirmation page), no-show dashboard, public deploy, CD, metrics (Prometheus/Grafana), load test results
- [ ] **Milestone 4 — Kubernetes:** separate branch with Deployments, Services, Ingress, probes, HPA and scaling consumers by lag

## Testing

> Test commands and coverage notes will be added in Milestone 1.

## License

MIT — see [LICENSE](LICENSE).

## Author

**Ryann** — [LinkedIn](https://www.linkedin.com/in/jos%C3%A9-ryann/) · [GitHub](https://github.com/RyannFB)