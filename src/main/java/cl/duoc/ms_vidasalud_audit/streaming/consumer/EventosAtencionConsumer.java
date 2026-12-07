package cl.duoc.ms_vidasalud_audit.streaming.consumer;

import cl.duoc.ms_vidasalud_audit.streaming.CabecerasEvento;
import cl.duoc.ms_vidasalud_audit.streaming.LectorJson;
import cl.duoc.ms_vidasalud_audit.streaming.PublicadorTimeline;
import cl.duoc.ms_vidasalud_audit.streaming.dto.ActorEvento;
import cl.duoc.ms_vidasalud_audit.streaming.dto.DatosEventoAtencion;
import cl.duoc.ms_vidasalud_audit.streaming.dto.EntradaAuditoria;
import cl.duoc.ms_vidasalud_audit.streaming.dto.EventoAtencion;
import cl.duoc.ms_vidasalud_audit.streaming.dto.OrigenEvento;
import cl.duoc.ms_vidasalud_audit.streaming.exception.EventoInvalidoException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Etapa 1 del pipeline de auditoría, grupo {@code vidasalud-audit}: lee {@code appointments.events}
 * y publica la entrada aplanada (quién / qué / cuándo / desde dónde) en {@code audit.timeline}.
 * <p>
 * Tiene su propio grupo, distinto del de reportería: los dos servicios reciben TODOS los eventos
 * (publish-subscribe), y dentro de cada grupo las particiones se reparten entre instancias.
 * <p>
 * Lee los headers del record ({@link CabecerasEvento}): el {@code traceId} del header va al MDC antes de
 * deserializar, así hasta un JSON roto queda trazado; {@code eventType}, {@code eventVersion} y {@code source}
 * se registran en el log; y si {@code eventId} o {@code eventType} no coinciden con el payload, el evento es
 * inválido (DLT).
 */
@Component
public class EventosAtencionConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventosAtencionConsumer.class);

    private final LectorJson lector;
    private final PublicadorTimeline publicador;

    public EventosAtencionConsumer(LectorJson lector, PublicadorTimeline publicador) {
        this.lector = lector;
        this.publicador = publicador;
    }

    @KafkaListener(id = "audit-eventos-atencion",
            topics = "${vidasalud.kafka.topico-eventos}",
            groupId = "${spring.kafka.consumer.group-id}")
    public void recibir(ConsumerRecord<String, byte[]> registro) {
        CabecerasEvento cabeceras = CabecerasEvento.de(registro.headers());
        try {
            if (cabeceras.traceId() != null) {
                MDC.put("traceId", cabeceras.traceId());
            }
            log.info("Evento recibido [topico={}, particion={}, offset={}, eventId={}, eventType={}, eventVersion={}, "
                            + "source={}]",
                    registro.topic(), registro.partition(), registro.offset(), cabeceras.eventId(),
                    cabeceras.eventType(), cabeceras.eventVersion(), cabeceras.source());
            EventoAtencion evento = lector.leer(registro, EventoAtencion.class, EventoAtencion::version);
            String traceId = cabeceras.traceIdO(evento.traceId());
            if (traceId != null) {
                MDC.put("traceId", traceId);
            }
            String diferencia = cabeceras.diferenciaCon(evento.eventId(), evento.type());
            if (diferencia != null) {
                throw new EventoInvalidoException("Evento inválido [eventId=" + evento.eventId() + "]: " + diferencia);
            }
            publicador.publicar(aEntrada(evento));
        } finally {
            MDC.remove("traceId");
        }
    }

    static EntradaAuditoria aEntrada(EventoAtencion evento) {
        DatosEventoAtencion datos = evento.payload();
        ActorEvento actor = datos.actor() != null ? datos.actor() : new ActorEvento(null, null, null);
        OrigenEvento origen = datos.origen() != null ? datos.origen() : new OrigenEvento(null, null);
        return new EntradaAuditoria(
                EntradaAuditoria.VERSION_ACTUAL,
                evento.eventId(),
                evento.type(),
                evento.timestamp(),
                datos.atencionId(),
                datos.estadoAnterior(),
                datos.estado(),
                actor.id(),
                actor.nombre(),
                actor.rol(),
                origen.servicio(),
                origen.ip(),
                evento.traceId());
    }
}
