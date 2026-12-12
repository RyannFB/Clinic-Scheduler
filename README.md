## Getting started

### Prerequisites

- Docker Desktop (or Docker Engine) with Docker Compose
- Node.js 26 (see `.nvmrc`), ideally via `fnm` or `nvm`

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

All ports are bound to `127.0.0.1`, so these services are not reachable from other devices on your network. Kafka topics are created by the `kafka-init` service.

### 3. Install dependencies

```bash
npm install
```

> Database setup with Prisma 8 (contract and migrations) will be documented in Milestone 1.

### 4. Run the services

> Coming in Milestone 1 and 2. Planned commands: `npm run dev:api`, `npm run dev:relay`, `npm run dev:scheduler`, `npm run dev:consumers`.

## Project structure

```
clinic-scheduler/
├── docker-compose.yml
├── Dockerfile
├── prisma.config.ts
├── prisma/
│   └── contract.prisma     # data model (Prisma 8 "contract")
├── migrations/             # planned and applied migrations
├── src/
│   ├── shared/             # db, kafka, config, logger, event types
│   ├── api/                # Fastify routes, auth, booking rules
│   ├── relay/              # outbox -> Kafka
│   ├── scheduler/          # due reminders -> Kafka
│   └── consumers/          # reminders, waitlist, metrics, e-mail
└── test/
```

## Security notes

- Secrets live only in `.env` (git-ignored); `.env.example` has no real values.
- Passwords and `JWT_SECRET` are generated randomly, one per purpose.
- Planned: short-lived access tokens, refresh tokens, and key rotation for JWT signing.

## Author

**Ryann** — [LinkedIn](https://www.linkedin.com/in/jos%C3%A9-ryann/) · [GitHub](https://github.com/RyannFB)