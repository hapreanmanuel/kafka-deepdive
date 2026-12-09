package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.BetSettledSerializer;
import deepdive.settlement.model.BetSettled;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/** Settled bets for the tests, and the game servers' side: publishing them. */
final class Settlements {

    private Settlements() {
    }

    /** Bets {@code <prefix>-01}, {@code <prefix>-02}, ..., numbered from {@code first}, all for one player. */
    static List<BetSettled> bets(String prefix, int first, int count, String player) {
        List<BetSettled> bets = new ArrayList<>();
        for (int i = first; i < first + count; i++) {
            bets.add(new BetSettled(String.format("%s-%02d", prefix, i), player, 100L * i));
        }
        return bets;
    }

    /**
     * Publishes the settlements in order to one partition, chosen by the test so it knows which
     * instance owns which bets, and waits until all are stored.
     */
    static void publish(String topic, int partition, List<BetSettled> settlements) {
        try (KafkaProducer<String, BetSettled> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, DeepdiveKafka.bootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, BetSettledSerializer.class))) {
            for (BetSettled settlement : settlements) {
                producer.send(new ProducerRecord<>(topic, partition, settlement.playerId(), settlement)).get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not publish to " + topic, e.getCause());
        }
    }
}
