package com.ret.trans;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.api.services.bigquery.model.TableRow;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.junit.Rule;
import org.junit.Test;

public class ParseTransactionsTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void routesInvalidPayloadsWithoutLosingTheirBytes() {
    byte[] valid = "{\"id\":\"x\"}".getBytes(StandardCharsets.UTF_8);
    byte[] invalid = "{\"id\":".getBytes(StandardCharsets.UTF_8);
    byte[] invalidUtf8 = new byte[] {(byte) 0xff};
    byte[] invalidTime = "{\"TransactionDateTime\":{\"dateTime\":\"not-a-time\"}}"
        .getBytes(StandardCharsets.UTF_8);
    PCollectionTuple result = pipeline
        .apply(Create.of(valid, invalid, invalidUtf8, invalidTime).withCoder(ByteArrayCoder.of()))
        .apply(new ParseTransactions());
    PAssert.that(result.get(ParseTransactions.VALID)).satisfies(rows -> {
      List<TableRow> values = new ArrayList<>();
      rows.forEach(values::add);
      assertEquals(1, values.size());
      assertEquals(new String(valid, StandardCharsets.UTF_8), values.get(0).get("OriginalMessage"));
      return null;
    });
    PAssert.that(result.get(ParseTransactions.INVALID)).satisfies(rows -> {
      List<TableRow> values = new ArrayList<>();
      rows.forEach(values::add);
      assertEquals(3, values.size());
      assertTrue(values.stream().anyMatch(row -> Base64.getEncoder().encodeToString(invalid)
          .equals(row.get("message")) && "Invalid JSON".equals(row.get("errorReason"))));
      assertTrue(values.stream().anyMatch(row -> Base64.getEncoder().encodeToString(invalidUtf8)
          .equals(row.get("message")) && "Invalid UTF-8".equals(row.get("errorReason"))));
      assertTrue(values.stream().anyMatch(row -> Base64.getEncoder().encodeToString(invalidTime)
          .equals(row.get("message"))
          && row.get("errorReason").toString().contains("TransactionDateTime.dateTime")));
      return null;
    });
    pipeline.run().waitUntilFinish();
  }
}
