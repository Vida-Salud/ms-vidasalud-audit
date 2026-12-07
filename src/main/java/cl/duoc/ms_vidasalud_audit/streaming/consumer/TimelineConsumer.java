package cl.duoc.ms_vidasalud_audit.streaming.consumer;

import cl.duoc.ms_vidasalud_audit.service.AuditService;
import cl.duoc.ms_vidasalud_audit.service.NuevaEntrada;
import cl.duoc.ms_vidasalud_audit.streaming.CabecerasEvento;
import cl.duoc.ms_vidasalud_audit.streaming.LectorJson;
import cl.duoc.ms_vidasalud_audit.streaming.dto.EntradaAuditoria;
import cl.duoc.ms_vidasalud_audit.streaming.exception.EventoInvalidoException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Etapa 2, grupo {@code vidasalud-audit-timeline}: lee {@code audit.timeline} y guarda cada entrada en
 * Oracle (tabla AUD_EVENTO), de donde la lee la API {@code /api/v1/audit}. Grupo propio: se puede
 * reprocesar el timeline completo (reset de offsets) sin volver a leer appointments.events.
 * <p>
 * Lee los headers del record ({@link CabecerasEvento}) igual que {@link EventosAtencionConsumer}: el
 * {@code traceId} del header va al MDC antes de deserializar; {@code eventId}, {@code eventType},
 * {@code eventVersion} y {@code source} se registran en el log; y si {@code eventId} o {@code eventType} no
 * coinciden con el payload, la entrada es inválida (DLT). Sin headers (entradas antiguas) vale el payload.
 */
@Component
public class TimelineConsumer {

    private static final Logger log = LoggerFactory.getLogger(TimelineConsumer.class);

    private final LectorJson lector;
    private final AuditService auditService;

    public TimelineConsumer(LectorJson lector, AuditService auditService) {
        this.lector = lector;
        this.auditService = auditService;
    }

    @KafkaListener(id = "audit-timeline",
            topics = "${vidasalud.kafka.topico-timeline}",
            groupId = "${vidasalud.kafka.grupo-timeline}")
    public void recibir(ConsumerRecord<String, byte[]> registro) {
        CabecerasEvento cabeceras = CabecerasEvento.de(registro.headers());
        try {
            if (cabeceras.traceId() != null) {
                MDC.put("traceId", cabeceras.traceId());
            }
            log.info("Entrada recibida [topico={}, particion={}, offset={}, eventId={}, eventType={}, eventVersion={}, "
                            + "source={}]",
                    registro.topic(), registro.partition(), registro.offset(), cabeceras.eventId(),
                    cabeceras.eventType(), cabeceras.eventVersion(), cabeceras.source());
            EntradaAuditoria e = lector.leer(registro, EntradaAuditoria.class, EntradaAuditoria::version);
            String traceId = cabeceras.traceIdO(e.traceId());
            if (traceId != null) {
                MDC.put("traceId", traceId);
            }
            String diferencia = cabeceras.diferenciaCon(e.eventId(), e.type());
            if (diferencia != null) {
                throw new EventoInvalidoException("Entrada inválida [eventId=" + e.eventId() + "]: " + diferencia);
            }
            boolean nueva = auditService.registrar(new NuevaEntrada(e.eventId(), e.type(), e.ocurridoEn(),
                    e.atencionId(), e.estadoAnterior(), e.estado(), e.actorId(), e.actorNombre(), e.actorRol(),
                    e.origenServicio(), e.origenIp(), e.traceId()));
            log.info("{} [topico={}, particion={}, offset={}, eventId={}, atencionId={}]",
                    nueva ? "Entrada de auditoría guardada" : "Duplicado ignorado",
                    registro.topic(), registro.partition(), registro.offset(), e.eventId(), e.atencionId());
        } finally {
            MDC.remove("traceId");
        }
    }
}
