
package demo.activity.events;

import demo.activity.activity.ActivityRecorder;
import demo.activity.config.AppProperties;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import io.nats.client.PullSubscribeOptions;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
class TodoEventSubscriber {

    private static final Logger log =
            LoggerFactory.getLogger(TodoEventSubscriber.class);

    private final Connection nats;
    private final JsonMapper json;
    private final ActivityRecorder recorder;
    private final AppProperties props;

    private Dispatcher dispatcher;
    private JetStreamSubscription subscription;
    private ExecutorService executor;

    private volatile boolean running = false;

    @Value("${app.jetstream.enabled:false}")
    private boolean jetstreamEnabled;

    TodoEventSubscriber(
            Connection nats,
            JsonMapper json,
            ActivityRecorder recorder,
            AppProperties props
    ) {
        this.nats = nats;
        this.json = json;
        this.recorder = recorder;
        this.props = props;
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() throws Exception {

        if (jetstreamEnabled) {
            startJetStream();
        } else {
            startCoreNats();
        }
    }

    private void startCoreNats() {

        dispatcher = nats.createDispatcher(this::handle);

        dispatcher.subscribe(
                props.natsSubject(),
                props.natsQueueGroup()
        );

        log.info(
                "Core NATS subscribed to '{}' in queue group '{}'",
                props.natsSubject(),
                props.natsQueueGroup()
        );
    }

    private void startJetStream() throws Exception {

        PullSubscribeOptions options =
                PullSubscribeOptions.bind(
                        "TODO_EVENTS",
                        "ACTIVITY_SERVICE"
                );

        subscription = nats.jetStream().subscribe(
                null,
                options
        );

        running = true;

        executor = Executors.newSingleThreadExecutor();
        executor.submit(this::consume);

        log.info(
                "JetStream consumer ACTIVITY_SERVICE started"
        );
    }

    private void consume() {

        while (running && !Thread.currentThread().isInterrupted()) {

            try {
                for (Message message : subscription.fetch(
                        1,
                        Duration.ofSeconds(2)
                )) {
                    handle(message);
                }

            } catch (Exception e) {

                if (running) {
                    log.error("JetStream fetch failed", e);

                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
    }

    private void handle(Message message) {

        try {
            TodoCloudEvent event = json.readValue(
                    message.getData(),
                    TodoCloudEvent.class
            );

            recorder.record(event);

            if (jetstreamEnabled) {
                message.ack();

                log.info(
                        "JetStream acknowledged event {}",
                        event.id()
                );
            }

        } catch (RuntimeException e) {

            log.error(
                    "Could not process message on '{}'",
                    message.getSubject(),
                    e
            );

            // Do not acknowledge failed messages.
            // JetStream can deliver them again.
        }
    }

    @PreDestroy
    void stop() {

        running = false;

        if (executor != null) {
            executor.shutdown();

            try {
                if (!executor.awaitTermination(
                        5, TimeUnit.SECONDS
                )) {
                    executor.shutdownNow();
                }

            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (subscription != null) {
            subscription.unsubscribe();
        }

        if (dispatcher != null) {
            nats.closeDispatcher(dispatcher);
        }

        log.info("Event subscriber stopped");
    }
}
