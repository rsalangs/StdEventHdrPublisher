package com.seagate.fis.stdEventPublisher.util;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

/**
 * Parses JSON and serializes it in compact form using Jackson.
 *
 * <p>The Kafka publisher uses this converter to normalize the string key and
 * byte-array payload before sending a record.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class JsonConverter {
    //# private static final ObjectMapper objectMapper = new ObjectMapper();

    private static final ObjectMapper objectMapper = JsonMapper.builder()
            //.enable(JsonReadFeature.ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER)
        .build();

    /** Parse bytes (assumed JSON, typically UTF-8) into a JsonNode. */
    public static JsonNode convertByteArrayToJson(byte[] jsonData) throws Exception {
        return objectMapper.readTree(jsonData);
    }

    /** Parse String (assumed JSON) into a JsonNode. */
    public static JsonNode convertStringToJson(String json) throws Exception {
        return objectMapper.readTree(json);
    }

    /** Convert a JsonNode into a compact JSON String (canonical form). */
    public static String toCompactJson(JsonNode node) throws JsonProcessingException {
        return objectMapper.writeValueAsString(node);
    }

    public JsonNode readJsonFile(String filePath) throws Exception {
        return objectMapper.readTree(new java.io.File(filePath));
    }
}
