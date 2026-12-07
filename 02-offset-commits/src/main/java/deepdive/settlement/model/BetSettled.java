package deepdive.settlement.model;

/**
 * A round has ended and the bet on it is settled: the player is paid the win (0 for a lost bet).
 * Each bet is settled once.
 */
public record BetSettled(String betId, String playerId, long winCents) {
}
