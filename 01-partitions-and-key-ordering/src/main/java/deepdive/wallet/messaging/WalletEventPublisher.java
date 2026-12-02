package deepdive.wallet.messaging;

import deepdive.wallet.model.WalletEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Publishes wallet events to the wallet topic, for the wallet service to apply.
 *
 * @see ProducerRecord#ProducerRecord(String, Object, Object)
 */
public class WalletEventPublisher implements AutoCloseable {

    private final Producer<String, WalletEvent> producer;
    private final String topic;

    public WalletEventPublisher(String bootstrapServers, String topic) {
        this.producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, WalletEventSerializer.class));
        this.topic = topic;
    }

    /** Sends the event and waits until the broker has stored it. */
    public void publish(WalletEvent event) {
        // keyed by the event's own id: unique keys spread the load evenly over the partitions
        ProducerRecord<String, WalletEvent> record = new ProducerRecord<>(topic, event.eventId(), event);
        try {
            producer.send(record).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not publish " + event, e.getCause());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
