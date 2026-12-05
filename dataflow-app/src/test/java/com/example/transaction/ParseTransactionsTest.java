package com.example.transaction;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.Rule;
import org.junit.Test;

public class ParseTransactionsTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void separatesValidAndInvalidJsonWithoutChangingPayloads() {
    byte[] valid = bytes("{\"id\":\"txn-1001\",\"tlog\":{\"items\":[]}}");
    byte[] malformed = bytes("{\"id\":");
    byte[] empty = bytes("   ");
    byte[] trailing = bytes("{} {}");
    byte[] invalidUtf8 = new byte[] {'"', (byte) 0xff, '"'};
    long before = System.currentTimeMillis();

    PCollectionTuple result =
        pipeline
            .apply(Create.of(valid, malformed, empty, trailing, invalidUtf8).withCoder(ByteArrayCoder.of()))
            .apply(new ParseTransactions());

    PAssert.that(result.get(ParseTransactions.VALID))
        .satisfies(
            values -> {
              List<KV<byte[], Long>> rows = new ArrayList<>();
              values.forEach(rows::add);
              assertEquals(1, rows.size());
              assertArrayEquals(valid, rows.get(0).getKey());
              assertTrue(rows.get(0).getValue() >= before);
              assertTrue(rows.get(0).getValue() <= System.currentTimeMillis());
              return null;
            });
    PAssert.that(result.get(ParseTransactions.INVALID))
        .satisfies(
            values -> {
              List<String> rows = new ArrayList<>();
              values.forEach(value -> rows.add(java.util.Base64.getEncoder().encodeToString(value)));
              assertEquals(4, rows.size());
              for (byte[] expected : new byte[][] {malformed, empty, trailing, invalidUtf8}) {
                assertTrue(rows.contains(java.util.Base64.getEncoder().encodeToString(expected)));
              }
              return null;
            });
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void acceptsAnyCompleteJsonValue() {
    PCollectionTuple result =
        pipeline
            .apply(Create.of(bytes("null"), bytes("[1,2]"), bytes("\"text\"")).withCoder(ByteArrayCoder.of()))
            .apply(new ParseTransactions());

    PAssert.that(result.get(ParseTransactions.VALID))
        .satisfies(
            values -> {
              List<String> rows = new ArrayList<>();
              values.forEach(value -> rows.add(new String(value.getKey(), StandardCharsets.UTF_8)));
              assertEquals(3, rows.size());
              assertTrue(rows.contains("null"));
              assertTrue(rows.contains("[1,2]"));
              assertTrue(rows.contains("\"text\""));
              return null;
            });
    PAssert.that(result.get(ParseTransactions.INVALID)).empty();
    pipeline.run().waitUntilFinish();
  }

  private static byte[] bytes(String value) {
    return value.getBytes(StandardCharsets.UTF_8);
  }
}
