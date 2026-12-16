package com.aegisc2.stream.sinks;

import com.aegisc2.stream.model.RestrictedZoneDefinition;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

/** Deserializes restricted polygon broadcast updates from control.geofence.updates. */
public class RestrictedZoneDeserializationSchema implements DeserializationSchema<RestrictedZoneDefinition> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public RestrictedZoneDefinition deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        return MAPPER.readValue(message, RestrictedZoneDefinition.class);
    }

    @Override
    public boolean isEndOfStream(RestrictedZoneDefinition nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RestrictedZoneDefinition> getProducedType() {
        return TypeInformation.of(RestrictedZoneDefinition.class);
    }
}
