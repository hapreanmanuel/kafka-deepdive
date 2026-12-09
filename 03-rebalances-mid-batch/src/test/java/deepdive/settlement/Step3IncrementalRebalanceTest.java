package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.GroupSettlementConsumer;
import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Step3IncrementalRebalanceTest {

    private static final Logger log = LoggerFactory.getLogger(Step3IncrementalRebalanceTest.class);

    private static final int PARTITIONS = 4;

    /**
     * How long the restarted instance is away: longer than the 5 seconds between two heartbeats
     * of the consumer protocol (the broker's default), so the group has time to notice, and well
     * inside the 45-second session timeout.
     */
    private static final long RESTART_MILLIS = 8_000;

    @Test
    void aSecondInstanceJoiningLeavesTheFirstPayingOnThePartitionsItKeeps() throws Exception {
        // Given a settlement topic with four partitions, five settled bets in each
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, PARTITIONS);
        PayoutRepository payouts = new PayoutRepository();
        publishFiveBetsPerPartition(topic, "bet");

        // and one instance of the settlement service that owns all four and has paid every bet
        WatchedConsumer a = new WatchedConsumer("instance a");
        WatchedConsumer b = new WatchedConsumer("instance b");
        try (Running first = start(a, "a", topic, group, payouts)) {
            await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == PARTITIONS && payouts.payoutCount() == 20);
            int beforeJoin = a.events().size();

            // When a second instance joins, and the group settles with two partitions each
            try (Running second = start(b, "b", topic, group, payouts)) {
                await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == 2 && b.owned().size() == 2);
                Thread.sleep(1000); // time for any further rebalance to show

                // Then instance a never gave up the partitions it kept
                Set<Integer> kept = a.owned();
                Set<Integer> stopped = new TreeSet<>(a.takenAwaySince(beforeJoin));
                stopped.retainAll(kept);
                log.info("{} saw {}; {} saw {}", a.name(), a.events(), b.name(), b.events());
                log.info("While b joined: a kept {}, gave up and got back {}, b took {}", kept, stopped, b.owned());
                assertTrue(stopped.isEmpty(), String.format("While instance b joined, instance a gave up partitions %s"
                                + " that it then got back: it stopped paying there until the whole group had re-formed,"
                                + " although only %s moved to b. Every scale-out pauses every payout on every instance."
                                + " Look at how the group hands out partitions when its members change.",
                        stopped, b.owned()));
            }
        }
    }

    @Test
    void aRestartOfOneInstanceLeavesTheOtherUntouched() throws Exception {
        // Given a settlement topic with four partitions, five settled bets in each
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, PARTITIONS);
        PayoutRepository payouts = new PayoutRepository();
        publishFiveBetsPerPartition(topic, "bet");

        // and two instances of the settlement service, a and b, sharing the partitions
        WatchedConsumer a = new WatchedConsumer("instance a");
        WatchedConsumer b = new WatchedConsumer("instance b");
        WatchedConsumer restartedB = new WatchedConsumer("instance b, restarted");
        try (Running first = start(a, "a", topic, group, payouts)) {
            await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == PARTITIONS);
            Running second = start(b, "b", topic, group, payouts);
            await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == 2 && b.owned().size() == 2
                    && payouts.payoutCount() == 20);
            Thread.sleep(1000); // time for any further rebalance to show
            int beforeRestart = a.events().size();

            // When a deploy restarts instance b, whose new version takes 8 seconds to start
            second.close();
            Thread.sleep(RESTART_MILLIS);
            try (Running secondAgain = start(restartedB, "b", topic, group, payouts)) {
                await().atMost(Duration.ofSeconds(30)).until(() -> restartedB.owned().size() == 2);

                // and new bets are settled in every partition and paid
                List<BetSettled> after = publishFiveBetsPerPartition(topic, "bet-after");
                await().atMost(Duration.ofSeconds(30))
                        .until(() -> after.stream().allMatch(bet -> payouts.payoutsFor(bet.betId()) > 0));
                Thread.sleep(1000); // time for any further rebalance to show
            }

            // Then instance a went through no rebalance at all
            List<WatchedConsumer.Event> seenByA = a.events().subList(beforeRestart, a.events().size());
            log.info("{} saw {}; {} saw {}; {} saw {}", a.name(), a.events(), b.name(), b.events(),
                    restartedB.name(), restartedB.events());
            log.info("While b restarted: a saw {}", seenByA);
            assertTrue(seenByA.isEmpty(), String.format("Restarting instance b made instance a go through %d"
                            + " rebalance callbacks: %s. Each one stopped a's payouts until the group had re-formed,"
                            + " and b's partitions moved away and back. Every deploy of one instance disturbs all the"
                            + " others. Look at how the group recognises an instance that comes back.",
                    seenByA.size(), seenByA));
        }
    }

    private static List<BetSettled> publishFiveBetsPerPartition(String topic, String prefix) {
        List<BetSettled> all = new java.util.ArrayList<>();
        for (int p = 0; p < PARTITIONS; p++) {
            List<BetSettled> bets = Settlements.bets(prefix + "-p" + p, 1, 5, "player-" + p);
            Settlements.publish(topic, p, bets);
            all.addAll(bets);
        }
        return all;
    }

    private static Running start(WatchedConsumer watched, String instance, String topic, String group,
                                 PayoutRepository payouts) {
        return Running.start(new GroupSettlementConsumer(
                watched.wrap(new KafkaConsumer<>(GroupSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group, instance))),
                topic, new SettlementService(payouts)));
    }
}
