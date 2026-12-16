package com.aegisc2.core.domain;

/**
 * NATO STANAG 4774 confidentiality classification lattice.
 * Pure domain model with zero external framework dependencies.
 */
public enum ClassificationLevel {
    UNCLASSIFIED((short) 0, "NATO UNCLASSIFIED"),
    NATO_RESTRICTED((short) 1, "NATO RESTRICTED"),
    NATO_CONFIDENTIAL((short) 2, "NATO CONFIDENTIAL"),
    NATO_SECRET((short) 3, "NATO SECRET");

    private final short rank;
    private final String natoMarking;

    ClassificationLevel(short rank, String natoMarking) {
        this.rank = rank;
        this.natoMarking = natoMarking;
    }

    public short rank() {
        return rank;
    }

    public String natoMarking() {
        return natoMarking;
    }

    public boolean dominates(ClassificationLevel target) {
        if (target == null) {
            return false;
        }
        return this.rank >= target.rank;
    }
}
