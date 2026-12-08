
package demo.todo.events;

import demo.todo.config.NatsClient;
import io.nats.client.JetStream;
import io.nats.client.api.PublishAck;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import tools.jackson.databind.json.JsonMapper;

@Component
class NatsEventPublisher {

    private static final Logger log =
            LoggerFactory.getLogger(NatsEventPublisher.class);

    private final NatsClient nats;
    private final JsonMapper json;

    @Value("${app.jetstream.enabled:false}")
    private boolean jetstreamEnabled;

    NatsEventPublisher(NatsClient nats, JsonMapper json) {
        this.nats = nats;
        this.json = json;
    }

    @TransactionalEventListener(
            phase = TransactionPhase.AFTER_COMMIT
    )
    public void publish(TodoCloudEvent event) {

        nats.connection().ifPresentOrElse(conn -> {
            try {
                byte[] payload = json.writeValueAsBytes(event);

                if (jetstreamEnabled) {

                    JetStream jetStream = conn.jetStream();

                    PublishAck ack = jetStream.publish(
                            event.type(),
                            payload
                    );

                    log.info(
                            "JetStream published {} id={} stream={} sequence={}",
                            event.type(),
                            event.id(),
                            ack.getStream(),
                            ack.getSeqno()
                    );

                } else {

                    conn.publish(event.type(), payload);

                    log.info(
                            "Core NATS published {} id={} todo={}",
                            event.type(),
                            event.id(),
                            event.data().todoId()
                    );
                }

            } catch (Exception e) {
                log.error(
                        "Could not publish {} id={}",
                        event.type(),
                        event.id(),
                        e
                );
            }
        }, () -> log.warn(
                "NATS not connected, dropped {} id={}",
                event.type(),
                event.id()
        ));
    }
}
