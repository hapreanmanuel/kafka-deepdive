package deepdive.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.kafka.KafkaContainer;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * One Kafka broker for every test class in a module, started on first use and stopped when the
 * JVM exits. KRaft mode (no ZooKeeper), one node that is both broker and controller, its log in
 * memory so the host's disk doesn't slow it down.
 */
public final class DeepdiveKafka {

    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.1")
            // the log directory of the apache/kafka image, kept in memory
            .withTmpFs(Map.of("/tmp/kraft-combined-logs", "rw"))
            // a new consumer group starts at once, instead of waiting for more members to join
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0");

    static {
        KAFKA.start();
    }

    private DeepdiveKafka() {
    }

    /** The address clients connect to, for {@code bootstrap.servers}. */
    public static String bootstrapServers() {
        return KAFKA.getBootstrapServers();
    }

    /** A new admin client; close it after use. */
    public static Admin admin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers()));
    }

    /** A name no other test has used, so each test starts with an empty topic or group. */
    public static String uniqueName(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /** Creates a topic with the given number of partitions and one replica of each. */
    public static void createTopic(String topic, int partitions) {
        try (Admin admin = admin()) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not create topic " + topic, e.getCause());
        }
    }
}
