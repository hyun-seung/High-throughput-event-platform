package dev.eventlab;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ProgressTest {
    @Test void observerTargetsIssuedIdsAndSkipsGenerationDeficits() {
        var issued=new BitSet();for(int i:new int[]{0,3,7,100})issued.set(i);
        var progress=LoadExperiment.Progress.parse("7:"+Base64.getEncoder().encodeToString(issued.toByteArray()));
        assertArrayEquals(new int[]{0,3,7},progress.issuedFrom(0).toArray());
        assertArrayEquals(new int[]{7},progress.issuedFrom(4).toArray());
        assertEquals(0,LoadExperiment.Progress.parse("-1:").issuedFrom(0).count());
        assertThrows(IllegalArgumentException.class,()->LoadExperiment.Progress.parse("7"));
    }
}
