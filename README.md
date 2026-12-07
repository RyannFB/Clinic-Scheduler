# clinic-scheduler

Appointment scheduling and no-show control SaaS for small clinics. Event-driven backend with Node.js, TypeScript, PostgreSQL and Kafka.

> **Status:** Milestone 1 in progress (base API). See the [roadmap](#roadmap).
>
> **Resumo (PT-BR):** SaaS de agenda e controle de faltas para clínicas pequenas (psicólogos, fisioterapeutas, dentistas). Evita agendamento duplo direto no banco, envia lembretes automáticos com link de confirmação e preenche horários cancelados com uma lista de espera. Projeto de portfólio com foco em backend e infraestrutura: arquitetura orientada a eventos (Kafka + Transactional Outbox), containers e CI/CD.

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
    Client([Client]) --> API[API<br/>Fastify]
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
3. Consumers react to `appointment.created` / `appointment.cancelled` (create reminders, notify the waitlist, update metrics).
4. The **scheduler** finds reminders whose `sendAt` has passed and publishes `reminder.due`; the e-mail consumer sends them.

### Kafka topics

| Topic | Partition key | Purpose |
|---|---|---|
| `appointment.created` | `clinicId` | generate reminders |
| `appointment.cancelled` | `clinicId` | cancel reminders, offer slot to waitlist |
| `appointment.confirmed` | `appointmentId` | metrics |
| `reminder.due` | `appointmentId` | send e-mail |
| `*.dlq` | n/a | messages that failed after retries |

## Design decisions and trade-offs

**Double booking is prevented by the database, not by application code.**
A PostgreSQL `EXCLUDE USING gist` constraint rejects overlapping appointments for the same professional. Checking "is the slot free?" in code is subject to race conditions; the constraint is not. The API only translates the violation into `409 Conflict`.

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

**Why Kafka for a small clinic?**
Honestly, Postgres plus a simple queue would be enough at this scale. Kafka was chosen deliberately to demonstrate event-driven design (outbox, partitioning, at-least-once delivery, DLQ). It is the kind of system that would justify Kafka at larger scale.

## Tech stack

| Layer | Choice |
|---|---|
| Language | TypeScript (Node.js LTS, see `.nvmrc`) |
| API | Fastify, Zod |
| Database | PostgreSQL 16, Prisma 7 |
| Messaging | Apache Kafka (KRaft mode, no ZooKeeper) via `kafkajs` |
| Tests | Vitest, Supertest |
| Local infra | Docker Compose, Kafka UI, pgAdmin |
| CI | GitHub Actions |

## Getting started

### Prerequisites

- Docker and Docker Compose
- Node.js (version in `.nvmrc`), ideally via `nvm` or `fnm`

### 1. Start the infrastructure

```bash
docker compose up -d
docker compose ps        # postgres and kafka should be "healthy"
```

| Service | Address |
|---|---|
| PostgreSQL | `localhost:5432` (user/password/db: `app` / `app` / `agenda`) |
| Kafka (from your machine) | `localhost:9092` |
| Kafka UI | http://localhost:8081 |
| pgAdmin | http://localhost:5050 (`admin@local.dev` / `admin`) |

Kafka topics are created automatically by the `kafka-init` service. These credentials are for local development only.

### 2. Configure the environment

```bash
cp .env.example .env
```

```env
DATABASE_URL="postgresql://app:app@localhost:5432/agenda"
KAFKA_BROKERS="localhost:9092"
```

### 3. Install dependencies and run migrations

```bash
nvm use
npm install
npx prisma migrate dev
npx prisma generate
```

### 4. Run the services

> Coming in Milestone 1 and 2. Planned commands: `npm run dev:api`, `npm run dev:relay`, `npm run dev:scheduler`, `npm run dev:consumers`.

## Project structure

```
clinic-scheduler/
├── docker-compose.yml
├── Dockerfile
├── prisma/
│   ├── schema.prisma
│   └── migrations/
├── src/
│   ├── shared/        # db, kafka, config, logger, event types
│   ├── api/           # Fastify routes, auth, booking rules
│   ├── relay/         # outbox -> Kafka
│   ├── scheduler/     # due reminders -> Kafka
│   └── consumers/     # reminders, waitlist, metrics, e-mail
└── test/
```

One Docker image runs every process; only the start command changes. Configuration comes from environment variables only, and each process handles `SIGTERM` for graceful shutdown, so the same code can move to Kubernetes unchanged.

## Roadmap

- [ ] **Milestone 1 — Base:** API, auth, multi-tenancy, conflict-free booking, tests, Dockerfile, `/health`, CI
- [ ] **Milestone 2 — Events:** outbox, relay, idempotent consumers, retry and DLQ, scheduler, e-mail (Mailpit locally)
- [ ] **Milestone 3 — Production:** no-show dashboard, public deploy, CD, metrics (Prometheus/Grafana), load test results
- [ ] **Milestone 4 — Kubernetes:** separate branch with Deployments, Services, Ingress, probes, HPA and scaling consumers by lag

## Testing

```bash
npm test
```

> Test commands and coverage notes will be added in Milestone 1.

## License

MIT — see [LICENSE](LICENSE).

## Author

**Ryann** — [LinkedIn](https://www.linkedin.com/in/SEU-PERFIL) · [GitHub](https://github.com/SEU-USUARIO)
