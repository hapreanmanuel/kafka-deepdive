package deepdive.settlement.messaging;

import deepdive.settlement.model.BetSettled;
import org.apache.kafka.common.serialization.Deserializer;
import tools.jackson.databind.json.JsonMapper;

/** Reads a settlement from the JSON bytes of a record's value. */
public class BetSettledDeserializer implements Deserializer<BetSettled> {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public BetSettled deserialize(String topic, byte[] data) {
        return data == null ? null : JSON.readValue(data, BetSettled.class);
    }
}
