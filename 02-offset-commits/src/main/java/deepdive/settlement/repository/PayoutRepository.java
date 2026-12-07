package deepdive.settlement.repository;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The payouts table: one row for every payout made. Kept in memory here; it outlives any one
 * instance of the settlement service, the way a database does. Safe to call from several threads.
 */
public class PayoutRepository {

    private final Map<String, Integer> payoutsPerBet = new HashMap<>();
    private int payouts;
    private final Object lock = new Object();

    public void recordPayout(String betId, long winCents) {
        synchronized (lock) {
            payoutsPerBet.merge(betId, 1, Integer::sum);
            payouts++;
        }
    }

    /** How many times the bet has been paid: 1 is right, 0 means never settled, 2 or more paid twice. */
    public int payoutsFor(String betId) {
        synchronized (lock) {
            return payoutsPerBet.getOrDefault(betId, 0);
        }
    }

    /** Every payout made, repeated ones included. */
    public int payoutCount() {
        synchronized (lock) {
            return payouts;
        }
    }

    /** The bets paid more than once, in no particular order. */
    public List<String> paidMoreThanOnce() {
        synchronized (lock) {
            return payoutsPerBet.entrySet().stream()
                    .filter(e -> e.getValue() > 1)
                    .map(Map.Entry::getKey)
                    .sorted()
                    .toList();
        }
    }
}
