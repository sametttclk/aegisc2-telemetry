package com.aegisc2.stream.model;

import java.io.Serializable;

public enum ClassificationLevel implements Serializable {
    UNCLASSIFIED((short) 0),
    NATO_RESTRICTED((short) 1),
    NATO_CONFIDENTIAL((short) 2),
    NATO_SECRET((short) 3);

    private final short rank;

    ClassificationLevel(short rank) {
        this.rank = rank;
    }

    public short rank() {
        return rank;
    }
}
