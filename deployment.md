# Сборка, запуск и CD (Docker / GitHub Actions)

## 1. Локальный запуск через Docker Compose

```bash
docker compose up --build
```

Если порт `8080` на хосте занят, переопределите внешний порт бэкенда:

```bash
BACKEND_PORT=8081 docker compose up --build
```

После запуска доступны:
- **Frontend (Nginx reverse proxy):** `http://localhost:3000`
- **Backend API & healthchecks:** `http://localhost:8080/health`, `http://localhost:8080/ready`
- **RabbitMQ Management UI:** `http://localhost:15672` (`guest` / `guest`)
- **PostgreSQL:** `localhost:5432` (`traceviewer` / `traceviewer`)

## 2. Основные переменные окружения

| Переменная | Значение по умолчанию | Назначение |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` | Адрес HTTP-сервера бэкенда |
| `DATABASE_URL` | `postgres://traceviewer:traceviewer@postgres:5432/traceviewer?sslmode=disable` | Строка подключения к PostgreSQL |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672/` | Строка подключения к RabbitMQ |
| `RABBITMQ_QUEUE` | `trace.import` | Основная устойчивая очередь импорта |
| `RABBITMQ_DLQ` | `trace.import.dlq` | Очередь отложенных/ошибочных сообщений (DLQ) |
| `RABBITMQ_PREFETCH` | `8` | Лимит неподтверждённых доставок на consumer |
| `WORKER_CONCURRENCY` | `4` | Количество горутин в Worker Pool |
| `MAX_RETRY_ATTEMPTS` | `3` | Максимум попыток при временных ошибках |
| `RETRY_DELAY` | `2s` | Задержка перед повторной попыткой |
| `LEASE_TIMEOUT` | `2m` | Таймаут аренды зависшего задания `processing` |

## 3. Непрерывная доставка (CD)

Workflow `.github/workflows/cd.yml` запускается при `push` в ветку `main` и вручную (`workflow_dispatch`):
1. Собирает и публикует Docker-образы `agent-trace-viewer-backend` и `agent-trace-viewer-frontend` в **GitHub Container Registry (`ghcr.io`)** с тегами `latest` и `sha-<короткий-хеш>`.
2. При включённой переменной репозитория `DEPLOY_ENABLED=true` выполняет развёртывание на целевом сервере по SSH.

Для включения автоматического деплоя настройте в **Settings → Secrets and variables → Actions**:
- **Variable:** `DEPLOY_ENABLED` = `true`
- **Secrets:**
  - `DEPLOY_HOST` — адрес целевого сервера
  - `DEPLOY_USER` — имя пользователя SSH
  - `DEPLOY_SSH_KEY` — приватный SSH-ключ для деплоя
  - `DEPLOY_PATH` — путь к каталогу с `compose.yaml` на сервере
