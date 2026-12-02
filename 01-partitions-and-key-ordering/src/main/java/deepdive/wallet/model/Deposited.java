package deepdive.wallet.model;

/** The player paid money in: their balance goes up. */
public record Deposited(String eventId, String playerId, long amountCents) implements WalletEvent {
}
