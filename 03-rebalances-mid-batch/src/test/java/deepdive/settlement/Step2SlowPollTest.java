package deepdive.settlement;

import deepdive.kafka.DeepdiveKafka;
import deepdive.settlement.messaging.PollBatchSettlementConsumer;
import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

class Step2SlowPollTest {

    private static final Logger log = LoggerFactory.getLogger(Step2SlowPollTest.class);

    /** How long the group waits between two polls before it removes the instance: production's 5 minutes, scaled down. */
    static final int MAX_POLL_INTERVAL_MS = 2_000;

    /** How long one payout takes while the database is busy. */
    static final long MILLIS_PER_PAYOUT = 50;

    @Test
    void aBusyDatabaseStillLetsTheServiceWorkThroughTheBacklogOnce() throws Exception {
        // Given a settlement topic with one partition, holding a backlog of 100 settled bets
        String topic = DeepdiveKafka.uniqueName("bet-settlements");
        String group = DeepdiveKafka.uniqueName("settlement");
        DeepdiveKafka.createTopic(topic, 1);
        List<BetSettled> bets = Settlements.bets("bet", 1, 100, "player-1");
        Settlements.publish(topic, 0, bets);

        // and a busy database: every payout takes 50 ms
        PayoutRepository payouts = new PayoutRepository();
        SettlementService settlements = spy(new SettlementService(payouts));
        doAnswer(call -> {
            Thread.sleep(MILLIS_PER_PAYOUT);
            return call.callRealMethod();
        }).when(settlements).settle(any());

        // and a group that removes an instance which hasn't polled for 2 seconds
        Map<String, Object> settings = new HashMap<>(PollBatchSettlementConsumer.settings(DeepdiveKafka.bootstrapServers(), group));
        settings.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, MAX_POLL_INTERVAL_MS);
        WatchedConsumer watched = new WatchedConsumer("the instance");

        // When the service runs for up to 30 seconds
        long lag = bets.size();
        try (Running service = Running.start(new PollBatchSettlementConsumer(
                watched.wrap(new KafkaConsumer<>(settings)), topic, settlements))) {
            for (int second = 1; second <= 30 && lag > 0; second++) {
                Thread.sleep(1000);
                lag = GroupOffsets.lag(group, topic, 1);
                log.info("After {} s: lag {}, {} payouts, {} rebalances", second, lag, payouts.payoutCount(),
                        watched.rebalances());
            }
        }

        // Then the whole backlog was committed, every bet paid once, with no rebalance after the first assignment
        List<String> twice = payouts.paidMoreThanOnce();
        log.info("Rebalance callbacks: {}", watched.events());
        log.info("At the end: lag {}, {} payouts for 100 bets, {} paid more than once, {} rebalances", lag,
                payouts.payoutCount(), twice.size(), watched.rebalances());
        assertEquals(0, lag, String.format("After 30 seconds, %d of the 100 bets were still not committed, after %d"
                        + " payouts and %d rebalances of a group with a single instance. Each time, the instance was"
                        + " removed from the group before its commit, and paid the same bets again once it rejoined."
                        + " Look at how long the loop works between two polls, against how long the group waits for"
                        + " the next one.", lag, payouts.payoutCount(), watched.rebalances()));
        assertTrue(twice.isEmpty(), String.format("%d bets were paid more than once: %s. The instance was removed"
                + " from the group %d times while paying them.", twice.size(), twice, watched.rebalances() - 1));
        assertEquals(1, watched.rebalances(), "Rebalances of a group with one instance and no failures: the first"
                + " assignment should be the only one");
    }
}
