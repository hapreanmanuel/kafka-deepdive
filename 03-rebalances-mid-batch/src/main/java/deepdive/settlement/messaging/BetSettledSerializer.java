package deepdive.settlement.messaging;

import deepdive.settlement.model.BetSettled;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.json.JsonMapper;

/** Writes a settlement as JSON bytes: the record's value on the topic. */
public class BetSettledSerializer implements Serializer<BetSettled> {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public byte[] serialize(String topic, BetSettled settlement) {
        return settlement == null ? null : JSON.writeValueAsBytes(settlement);
    }
}
