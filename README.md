# VidaSalud - Microservicio de Auditoría

Arma el timeline de auditoría (quién / qué / cuándo / desde dónde) con dos consumidores Kafka:

1. Grupo `vidasalud-audit`: lee `appointments.events` y publica la entrada en `audit.timeline` (clave = atencionId).
2. Grupo `vidasalud-audit-timeline`: lee `audit.timeline` y la guarda en Oracle (`AUD_EVENTO`).

| | |
| --- | --- |
| Puerto | 8096 |
| API (solo lectura, Admin y Auditor) | `GET /api/v1/audit?usuario=&type=&atencionId=&from=&to=` · `GET /api/v1/audit/appointments/{id}` |
| Kafka | consume `appointments.events` y `audit.timeline` · produce `audit.timeline` · DLT `<tópico>.audit.DLT` |
| Serializers | por tópico (`DelegatingByTopicSerializer`): JSON para `audit.timeline`, bytes originales para los DLT |

Cada entrada se publica en `audit.timeline` con los mismos headers que `appointments.events` (`eventId`,
`eventType`, `eventVersion`, `correlationId`, `traceId`, `source = ms-vidasalud-audit`, `contentType`). Los dos
consumidores leen los headers del record (`CabecerasEvento`): el `traceId` va al log antes de deserializar,
`eventType`, `eventVersion` y `source` se registran, y si `eventId` o `eventType` no coinciden con el payload el
mensaje va al DLT. Sin headers (mensajes antiguos) se usa el payload.

La publicación en `audit.timeline` es síncrona: si Kafka no confirma, el error handler reintenta y el offset
de `appointments.events` no avanza, así ninguna entrada se pierde en silencio.

Variables: `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `DB_*`, `KAFKA_BOOTSTRAP_SERVERS` (ver `.env.example`).

## Retención y compactación

| Tópico | Retención | `cleanup.policy` | Qué queda en Kafka |
| --- | --- | --- | --- |
| `appointments.events` (lo lee) | 7 días | `delete` | Todos los eventos de la última semana |
| `audit.timeline` (lo escribe y lo lee) | 30 días | `compact,delete` | La última entrada de cada atención (clave `atencionId`), hasta 30 días |
| `<tópico>.audit.DLT` | 14 días | `delete` | Los mensajes que fallaron, para revisarlos a mano |

Kafka guarda los mensajes aunque ya se hayan leído y los borra al vencer la retención. La compactación de
`audit.timeline` deja una sola entrada por atención, así que el tópico **no** es el historial: el historial completo
está en Oracle (`AUD_EVENTO`, una fila por `eventId`). Si se pierde la tabla, un reset de offsets de
`vidasalud-audit` a `EARLIEST` la reconstruye con los últimos 7 días de `appointments.events`. Detalle en
`infra/docs/kafka-diseno.md`.
