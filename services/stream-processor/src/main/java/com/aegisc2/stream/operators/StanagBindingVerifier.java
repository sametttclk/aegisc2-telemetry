package com.aegisc2.stream.operators;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Verifies NATO STANAG 4778 cryptographic metadata-to-payload binding
 * (SHA-256 dataDigest + metadataDigest bound via HMAC-SHA256 signature).
 */
public final class StanagBindingVerifier implements Serializable {

    private static final ObjectMapper COMPACT_MAPPER = new ObjectMapper();
    private final byte[] secretBytes;

    public StanagBindingVerifier(String hmacSecret) {
        if (hmacSecret == null || hmacSecret.isBlank()) {
            throw new IllegalArgumentException("STANAG 4778 HMAC secret must not be blank");
        }
        this.secretBytes = hmacSecret.getBytes(StandardCharsets.UTF_8);
    }

    public boolean verify(JsonNode rootEnvelope) {
        if (rootEnvelope == null || !rootEnvelope.isObject()) {
            return false;
        }
        JsonNode binding = rootEnvelope.get("bindingInformation");
        JsonNode label = rootEnvelope.get("confidentialityLabel");
        JsonNode payload = rootEnvelope.get("payload");

        if (binding == null || !binding.isObject()
                || label == null || !label.isObject()
                || payload == null || !payload.isObject()) {
            return false;
        }

        String providedDataDigest = textOrNull(binding, "dataDigest");
        String providedMetaDigest = textOrNull(binding, "metadataDigest");
        String providedSignature = textOrNull(binding, "signature");
        if (providedDataDigest == null || providedMetaDigest == null || providedSignature == null) {
            return false;
        }

        try {
            String expectedDataDigest = sha256Hex(canonicalJsonBytes(payload));
            String expectedMetaDigest = sha256Hex(canonicalJsonBytes(label));

            if (!constantTimeEquals(expectedDataDigest, providedDataDigest)) {
                return false;
            }
            if (!constantTimeEquals(expectedMetaDigest, providedMetaDigest)) {
                return false;
            }

            String bindingInput = expectedDataDigest + ":" + expectedMetaDigest;
            String expectedSignature = hmacSha256Hex(bindingInput.getBytes(StandardCharsets.US_ASCII));
            return constantTimeEquals(expectedSignature, providedSignature);
        } catch (GeneralSecurityException | JsonProcessingException ex) {
            return false;
        }
    }

    public String computeSignature(JsonNode label, JsonNode payload)
            throws GeneralSecurityException, JsonProcessingException {
        String dataDigest = sha256Hex(canonicalJsonBytes(payload));
        String metaDigest = sha256Hex(canonicalJsonBytes(label));
        return hmacSha256Hex((dataDigest + ":" + metaDigest).getBytes(StandardCharsets.US_ASCII));
    }

    public static byte[] canonicalJsonBytes(JsonNode node) throws JsonProcessingException {
        JsonNode sorted = sortRecursively(node);
        return COMPACT_MAPPER.writeValueAsString(sorted).getBytes(StandardCharsets.UTF_8);
    }

    private static JsonNode sortRecursively(JsonNode node) {
        if (node.isObject()) {
            TreeMap<String, JsonNode> sortedFields = new TreeMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                sortedFields.put(entry.getKey(), sortRecursively(entry.getValue()));
            }
            ObjectNode out = COMPACT_MAPPER.createObjectNode();
            for (Map.Entry<String, JsonNode> entry : sortedFields.entrySet()) {
                out.set(entry.getKey(), entry.getValue());
            }
            return out;
        }
        if (node.isArray()) {
            ArrayNode arr = COMPACT_MAPPER.createArrayNode();
            for (JsonNode child : node) {
                arr.add(sortRecursively(child));
            }
            return arr;
        }
        return node;
    }

    public static String sha256Hex(byte[] data) throws GeneralSecurityException {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return toHex(md.digest(data));
    }

    private String hmacSha256Hex(byte[] data) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secretBytes, "HmacSHA256"));
        return toHex(mac.doFinal(data));
    }

    private static boolean constantTimeEquals(String a, String b) {
        return MessageDigest.isEqual(
                a.getBytes(StandardCharsets.UTF_8),
                b.getBytes(StandardCharsets.UTF_8)
        );
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format("%02x", b & 0xFF));
        }
        return sb.toString();
    }

    private static String textOrNull(JsonNode parent, String field) {
        JsonNode node = parent.get(field);
        return (node != null && node.isTextual()) ? node.asText() : null;
    }
}
