package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.BatchCommitSettlementConsumer;
import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class Step1RevokedPartitionsTest {

    private static final Logger log = LoggerFactory.getLogger(Step1RevokedPartitionsTest.class);

    @Test
    void aSecondInstanceJoiningAfterUncommittedPayoutsPaysNoBetTwice() throws Exception {
        // Given a settlement topic with two partitions: 15 settled bets in partition 0, 12 in partition 1
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 2);
        Settlements.publish(topic, 0, Settlements.bets("bet-a", 1, 15, "player-a"));
        Settlements.publish(topic, 1, Settlements.bets("bet-b", 1, 12, "player-b"));
        PayoutRepository payouts = new PayoutRepository();

        // and one instance of the settlement service that has paid all 27, with the last 7 payouts
        // not yet committed (it commits every 10)
        WatchedConsumer a = new WatchedConsumer("instance A");
        try (Running first = start(a, topic, group, payouts)) {
            await().atMost(Duration.ofSeconds(30)).until(() -> payouts.payoutCount() == 27);
            Map<Integer, Long> committedBefore = GroupOffsets.committed(group, topic, 2);
            log.info("Instance A alone: {} payouts, committed offsets {}", payouts.payoutCount(), committedBefore);

            // When a second instance joins the group
            WatchedConsumer b = new WatchedConsumer("instance B");
            try (Running second = start(b, topic, group, payouts)) {
                await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == 1 && b.owned().size() == 1);

                // and one more bet is settled in each partition
                BetSettled lastA = Settlements.bets("bet-a", 16, 1, "player-a").getFirst();
                BetSettled lastB = Settlements.bets("bet-b", 13, 1, "player-b").getFirst();
                Settlements.publish(topic, 0, List.of(lastA));
                Settlements.publish(topic, 1, List.of(lastB));
                await().atMost(Duration.ofSeconds(30))
                        .until(() -> payouts.payoutsFor(lastA.betId()) > 0 && payouts.payoutsFor(lastB.betId()) > 0);

                // Then no bet was paid twice
                List<String> twice = payouts.paidMoreThanOnce();
                log.info("{} saw {}; {} saw {}", a.name(), a.events(), b.name(), b.events());
                log.info("After the rebalance: {} payouts for 29 bets, paid more than once {} ({})",
                        payouts.payoutCount(), twice.size(), twice);
                assertTrue(twice.isEmpty(), String.format("%d bets were paid twice when instance B joined: %s."
                                + " Instance A had paid them, but the group's committed offsets still stood at %s"
                                + " when its partitions were handed out again, so their next owner started from"
                                + " there. Look at what the instance saves when partitions are taken from it, and"
                                + " at which moment of the loop that happens.",
                        twice.size(), twice, committedBefore));
            }
        }
    }

    @Test
    void afterASecondInstanceJoinedBothStopWithTheGroupCommittedAtTheEnd() throws Exception {
        // Given a settlement topic with two partitions: 15 settled bets in partition 0, 12 in partition 1
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 2);
        Settlements.publish(topic, 0, Settlements.bets("bet-a", 1, 15, "player-a"));
        Settlements.publish(topic, 1, Settlements.bets("bet-b", 1, 12, "player-b"));
        PayoutRepository payouts = new PayoutRepository();

        // and one instance of the settlement service that has paid all 27
        WatchedConsumer a = new WatchedConsumer("instance A");
        WatchedConsumer b = new WatchedConsumer("instance B");
        try (Running first = start(a, topic, group, payouts)) {
            await().atMost(Duration.ofSeconds(30)).until(() -> payouts.payoutCount() >= 27);

            // and a second instance joins, after which 12 more bets are settled in each partition
            // and paid
            try (Running second = start(b, topic, group, payouts)) {
                await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == 1 && b.owned().size() == 1);
                List<BetSettled> moreA = Settlements.bets("bet-a", 16, 12, "player-a");
                List<BetSettled> moreB = Settlements.bets("bet-b", 13, 12, "player-b");
                Settlements.publish(topic, 0, moreA);
                Settlements.publish(topic, 1, moreB);
                await().atMost(Duration.ofSeconds(30)).until(() -> allPaid(payouts, moreA) && allPaid(payouts, moreB));
                log.info("Both instances running: {} owns partition {}, {} owns partition {}; {} payouts",
                        a.name(), a.owned(), b.name(), b.owned(), payouts.payoutCount());

                // When a deploy stops instance B, and then instance A, once it has taken over B's partition
                second.close();
                await().atMost(Duration.ofSeconds(30)).until(() -> a.owned().size() == 2);
            }
        }

        // Then the group's committed offsets are at the end of both partitions
        Map<Integer, Long> committed = GroupOffsets.committed(group, topic, 2);
        Map<Integer, Long> ends = GroupOffsets.ends(topic, 2);
        log.info("{} saw {}; {} saw {}", a.name(), a.events(), b.name(), b.events());
        log.info("After both stopped: committed offsets {}, partition ends {}, paid more than once {}",
                committed, ends, payouts.paidMoreThanOnce());
        assertEquals(ends, committed, String.format("Every bet in both partitions was paid and both instances"
                + " stopped cleanly, yet the group's committed offsets are %s against partition ends %s: the next"
                + " restart pays again every bet between the two. Instance B committed its partition's end on its way"
                + " out; something committed an older offset for that partition afterwards. Look at what an instance"
                + " still holds about a partition once it is taken from it.", committed, ends));
    }

    private static boolean allPaid(PayoutRepository payouts, List<BetSettled> bets) {
        return bets.stream().allMatch(bet -> payouts.payoutsFor(bet.betId()) > 0);
    }

    private static Running start(WatchedConsumer watched, String topic, String group, PayoutRepository payouts) {
        return Running.start(new BatchCommitSettlementConsumer(
                watched.wrap(new KafkaConsumer<>(BatchCommitSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group))),
                topic, new SettlementService(payouts)));
    }
}
