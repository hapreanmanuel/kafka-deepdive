package deepdive.settlement;

import deepdive.settlement.repository.PayoutRepository;
import deepdive.settlement.service.SettlementService;

import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/** A settlement service whose process dies after a given number of payouts. */
final class CrashingSettlements {

    private CrashingSettlements() {
    }

    /**
     * Every payout takes {@code millisEach} first, as a busy database would. Once
     * {@code payoutsBeforeCrash} payouts are recorded, the crash happens; every payout after it
     * does nothing, since the process that would have made it is gone.
     */
    static SettlementService crashAfter(int payoutsBeforeCrash, long millisEach, PayoutRepository payouts,
                                        Crash crash) {
        SettlementService settlements = spy(new SettlementService(payouts));
        AtomicInteger recorded = new AtomicInteger();
        doAnswer(call -> {
            if (crash.happened()) {
                return null;
            }
            Thread.sleep(millisEach);
            if (crash.happened()) {
                return null;
            }
            call.callRealMethod();
            if (recorded.incrementAndGet() == payoutsBeforeCrash) {
                crash.now();
            }
            return null;
        }).when(settlements).settle(any());
        return settlements;
    }
}
