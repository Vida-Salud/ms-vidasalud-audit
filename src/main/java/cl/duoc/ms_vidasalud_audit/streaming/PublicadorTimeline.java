package cl.duoc.ms_vidasalud_audit.streaming;

import cl.duoc.ms_vidasalud_audit.streaming.config.KafkaConsumidorProperties;
import cl.duoc.ms_vidasalud_audit.streaming.dto.EntradaAuditoria;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publica cada {@link EntradaAuditoria} en {@code audit.timeline} con clave = atencionId, por dos razones:
 * <ul>
 *   <li>todas las entradas de una atención caen en la misma partición y se leen en orden;</li>
 *   <li>la compactación del tópico ({@code compact,delete}) conserva el último estado conocido de cada atención.</li>
 * </ul>
 * El historial completo e inmutable queda en Oracle (tabla {@code AUD_EVENTO}, una fila por eventId), no en Kafka.
 * <p>
 * A diferencia de appointments, aquí el envío es <b>síncrono</b>: se ejecuta dentro de un consumidor y,
 * si Kafka no confirma, la excepción sube al error handler, que reintenta y no avanza el offset.
 * Así una entrada de auditoría nunca se pierde en silencio.
 * <p>
 * Igual que appointments en {@code appointments.events}, los metadatos de la entrada también van como headers
 * del record ({@code eventId}, {@code eventType}, ...), con {@code source = ms-vidasalud-audit}.
 */
@Component
public class PublicadorTimeline {

    private static final Logger log = LoggerFactory.getLogger(PublicadorTimeline.class);

    public static final String HEADER_EVENT_ID = "eventId";
    public static final String HEADER_EVENT_TYPE = "eventType";
    public static final String HEADER_EVENT_VERSION = "eventVersion";
    public static final String HEADER_CORRELATION_ID = "correlationId";
    public static final String HEADER_TRACE_ID = "traceId";
    public static final String HEADER_SOURCE = "source";
    public static final String HEADER_CONTENT_TYPE = "contentType";

    /** Quien publica en audit.timeline es este servicio, no el que originó el evento. */
    static final String SOURCE = "ms-vidasalud-audit";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaConsumidorProperties properties;

    public PublicadorTimeline(KafkaTemplate<String, Object> kafkaTemplate, KafkaConsumidorProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    public void publicar(EntradaAuditoria entrada) {
        String clave = String.valueOf(entrada.atencionId());
        try {
            RecordMetadata destino = kafkaTemplate.send(registro(clave, entrada))
                    .get(properties.esperaEnvio().toMillis(), TimeUnit.MILLISECONDS)
                    .getRecordMetadata();
            log.info("Entrada de auditoría publicada [topico={}, particion={}, offset={}, eventId={}, atencionId={}]",
                    destino.topic(), destino.partition(), destino.offset(), entrada.eventId(), entrada.atencionId());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publicación interrumpida en " + properties.topicoTimeline(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Kafka no confirmó la entrada " + entrada.eventId()
                    + " en " + properties.topicoTimeline(), e);
        }
    }

    private ProducerRecord<String, Object> registro(String clave, EntradaAuditoria entrada) {
        ProducerRecord<String, Object> registro = new ProducerRecord<>(properties.topicoTimeline(), clave, entrada);
        Headers headers = registro.headers();
        agregar(headers, HEADER_EVENT_ID, entrada.eventId());
        agregar(headers, HEADER_EVENT_TYPE, entrada.type());
        agregar(headers, HEADER_EVENT_VERSION, String.valueOf(EntradaAuditoria.VERSION_ACTUAL));
        agregar(headers, HEADER_CORRELATION_ID, "atencion-" + entrada.atencionId());
        agregar(headers, HEADER_TRACE_ID, entrada.traceId());
        agregar(headers, HEADER_SOURCE, SOURCE);
        agregar(headers, HEADER_CONTENT_TYPE, "application/json");
        return registro;
    }

    // Un header sin valor (p. ej. un evento sin traceId) se omite en vez de enviarlo vacío.
    private static void agregar(Headers headers, String nombre, String valor) {
        if (valor != null) {
            headers.add(nombre, valor.getBytes(StandardCharsets.UTF_8));
        }
    }
}
