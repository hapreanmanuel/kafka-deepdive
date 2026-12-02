package deepdive.wallet.model;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Something that changes a player's balance. Every event has its own id and belongs to one
 * player. On the topic it is JSON, with a {@code type} field naming the kind of event.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = Deposited.class, name = "deposited"),
        @JsonSubTypes.Type(value = BetPlaced.class, name = "bet-placed"),
        @JsonSubTypes.Type(value = BetSettled.class, name = "bet-settled")
})
public sealed interface WalletEvent permits Deposited, BetPlaced, BetSettled {

    /** Unique for every event. */
    String eventId();

    String playerId();
}
