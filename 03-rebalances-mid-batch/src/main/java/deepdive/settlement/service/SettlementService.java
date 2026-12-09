package deepdive.settlement.service;

import deepdive.settlement.model.BetSettled;
import deepdive.settlement.repository.PayoutRepository;

/**
 * Pays a settled bet: records the payout, which credits the player's win. Pays every settlement
 * it is given, so a settlement given twice is paid twice. Safe to call from several threads.
 */
public class SettlementService {

    private final PayoutRepository payouts;

    public SettlementService(PayoutRepository payouts) {
        this.payouts = payouts;
    }

    public void settle(BetSettled settlement) {
        payouts.recordPayout(settlement.betId(), settlement.winCents());
    }
}
