# Engineering Guidelines


## Stack

- FastAPI
- PostgreSQL
- Redis
- RabbitMQ
- Docker


## Architecture

Clean Architecture


app/

domain/

application/

infrastructure/

api/

tests/


## Rules

- Domain logic independent from blockchain libraries.
- Every feature requires tests.
- Prefer event driven communication.
- REST API must follow maturity principles.
- Use TDD.
