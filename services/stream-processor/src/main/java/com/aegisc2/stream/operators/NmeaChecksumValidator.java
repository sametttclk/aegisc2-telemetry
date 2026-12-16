package com.aegisc2.stream.operators;

/**
 * Validates ITU-R M.1371 / NMEA 0183 sentence 8-bit XOR checksums (e.g., !AIVDM,...*HH).
 */
public final class NmeaChecksumValidator {

    private NmeaChecksumValidator() {
    }

    public static boolean isValid(String sentence) {
        if (sentence == null || sentence.length() < 5) {
            return false;
        }
        char start = sentence.charAt(0);
        if (start != '!' && start != '$') {
            return false;
        }
        int starIdx = sentence.lastIndexOf('*');
        if (starIdx < 2 || starIdx + 3 != sentence.length()) {
            return false;
        }

        int computed = 0;
        for (int i = 1; i < starIdx; i++) {
            computed ^= sentence.charAt(i);
        }

        String provided = sentence.substring(starIdx + 1);
        String expected = String.format("%02X", computed & 0xFF);
        return expected.equalsIgnoreCase(provided);
    }
}
