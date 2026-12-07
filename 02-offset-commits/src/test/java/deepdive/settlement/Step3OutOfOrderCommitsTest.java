package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.LaneSettlementConsumer;
import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

class Step3OutOfOrderCommitsTest {

    private static final Logger log = LoggerFactory.getLogger(Step3OutOfOrderCommitsTest.class);

    /** The high roller's bet, at offset 5, between the other player's bets at offsets 0-4 and 6-9. */
    private static final String WHALE_BET = "bet-06";

    @Test
    void aCrashWhileAnEarlierBetIsStillBeingPaidLeavesNoBetUnpaid() throws Exception {
        // Given a settlement topic with one partition: another player's bets at offsets 0-4 and
        // 6-9, and a high roller's bet at offset 5
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        List<BetSettled> bets = day();
        Settlements.publish(topic, bets);

        // and a settlement service where the high roller's payout takes three seconds, and whose
        // process is killed while that payout is still running
        PayoutRepository payouts = new PayoutRepository();
        Crash crash = new Crash();
        CountDownLatch whaleStarted = new CountDownLatch(1);
        SettlementService dying = spy(new SettlementService(payouts));
        doAnswer(call -> {
            if (crash.happened()) {
                return null; // the process is gone: the payout never happens
            }
            return call.callRealMethod();
        }).when(dying).settle(any());
        doAnswer(call -> {
            whaleStarted.countDown();
            Thread.sleep(3000);
            if (crash.happened()) {
                return null; // the process is gone: the payout never happens
            }
            return call.callRealMethod();
        }).when(dying).settle(argThat(s -> s != null && s.betId().equals(WHALE_BET)));

        // When the service runs until the other player's bets are paid, and then dies
        try (Running first = Running.start(new LaneSettlementConsumer(
                crash.wrap(new KafkaConsumer<>(LaneSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group))),
                topic, dying))) {
            assertTrue(whaleStarted.await(30, TimeUnit.SECONDS), "The high roller's payout never started");
            await().atMost(Duration.ofSeconds(30)).until(() -> minnowBets(bets).stream().allMatch(b -> payouts.payoutsFor(b) > 0));
            Thread.sleep(1000); // time for the consumer to commit what it considers done
            crash.now();
            assertTrue(crash.awaitLeft(30, TimeUnit.SECONDS), "The crashed consumer never called Kafka again");
        }
        long committedAtCrash = GroupOffsets.committed(group, topic);
        log.info("At the crash: {} payouts made, {} paid: {}, committed offset {}", payouts.payoutCount(), WHALE_BET,
                payouts.payoutsFor(WHALE_BET) > 0, committedAtCrash);

        // and a new instance takes over, until the group has committed all 10
        try (Running second = Running.start(new LaneSettlementConsumer(
                new KafkaConsumer<>(LaneSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group)),
                topic, new SettlementService(payouts)))) {
            long restarted = GroupOffsets.awaitCommitted(group, topic, bets.size(), Duration.ofSeconds(30));
            if (restarted != bets.size()) {
                fail(String.format("After the restart every bet up to offset 9 was handed out, but the group's committed"
                        + " offset stayed at %d. A restart would start there and pay again whatever lies from it"
                        + " onwards. What does the committed offset name: the last record done, or the next one to"
                        + " read?", restarted));
            }
        }

        // Then the high roller's bet is paid
        log.info("After the restart: {} payouts, {} paid {} times, paid more than once {}", payouts.payoutCount(),
                WHALE_BET, payouts.payoutsFor(WHALE_BET), payouts.paidMoreThanOnce());
        assertTrue(payouts.payoutsFor(WHALE_BET) > 0, String.format("The high roller's %s, at offset 5, was never paid."
                        + " Its payout was still running when the process died, yet the group had committed offset"
                        + " %d, past it, because the bets after it had finished. Look at what a committed offset"
                        + " promises about every record before it.", WHALE_BET, committedAtCrash));
    }

    @Test
    void whileOneBetIsStillBeingPaidTheGroupCommitsUpToIt() throws Exception {
        // Given a settlement topic with one partition: another player's bets at offsets 0-4 and
        // 6-9, and a high roller's bet at offset 5
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        List<BetSettled> bets = day();
        Settlements.publish(topic, bets);

        // and a settlement service where the high roller's payout waits for a manual check
        PayoutRepository payouts = new PayoutRepository();
        CountDownLatch checked = new CountDownLatch(1);
        SettlementService settlements = spy(new SettlementService(payouts));
        doAnswer(call -> {
            checked.await(30, TimeUnit.SECONDS);
            return call.callRealMethod();
        }).when(settlements).settle(argThat(s -> s != null && s.betId().equals(WHALE_BET)));

        // When the service runs
        try (Running service = Running.start(new LaneSettlementConsumer(
                new KafkaConsumer<>(LaneSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group)),
                topic, settlements))) {
            await().atMost(Duration.ofSeconds(30)).until(() -> minnowBets(bets).stream().allMatch(b -> payouts.payoutsFor(b) > 0));

            // Then while the high roller's payout is held, the group's committed offset is 5
            long whileHeld = GroupOffsets.awaitCommitted(group, topic, 5, Duration.ofSeconds(5));
            log.info("Bets at offsets 0-4 and 6-9 paid, offset 5 still running: committed offset {}", whileHeld);
            if (whileHeld > 5) {
                fail(String.format("The group committed offset %d while %s at offset 5 was still being paid: a crash"
                        + " now would skip it for good.", whileHeld, WHALE_BET));
            }
            if (whileHeld < 5) {
                fail(String.format("The group's committed offset is %d, although the bets at offsets 0-4 were paid"
                        + " long ago: a crash now would pay them again. The committed offset can move up to the"
                        + " first payout still running.", whileHeld));
            }

            // and once it is paid, the committed offset reaches the end of the partition
            checked.countDown();
            long afterwards = GroupOffsets.awaitCommitted(group, topic, 10, Duration.ofSeconds(10));
            log.info("Every bet paid: committed offset {}", afterwards);
            if (afterwards != 10) {
                fail(String.format("Every bet up to offset 9 is paid, but the group's committed offset is %d. A"
                        + " restart would start there and pay again whatever lies from it onwards. What does the"
                        + " committed offset name: the last record done, or the next one to read?", afterwards));
            }
        }
    }

    private static List<BetSettled> day() {
        List<BetSettled> bets = new ArrayList<>(Settlements.bets(1, 5, "player-minnow"));
        bets.add(new BetSettled(WHALE_BET, "player-whale", 500_000));
        bets.addAll(Settlements.bets(7, 4, "player-minnow"));
        return bets;
    }

    private static List<String> minnowBets(List<BetSettled> bets) {
        return bets.stream().filter(b -> b.playerId().equals("player-minnow")).map(BetSettled::betId).toList();
    }
}
