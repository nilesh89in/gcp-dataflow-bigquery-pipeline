package com.ret.trans;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.google.api.services.bigquery.model.TableRow;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryStorageApiInsertError;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.OutputBuilder;
import org.joda.time.Instant;
import org.junit.Test;

public class WriteFailureTest {
  @Test
  public void preservesFactWriteFailureForBackup() {
    BigQueryStorageApiInsertError error = new BigQueryStorageApiInsertError(
        new TableRow().set("OriginalMessage", "{\"id\":\"x\"}"), "Rejected");
    CapturingReceiver receiver = new CapturingReceiver();
    new TransactionPipeline.FactFailureFn().process(error, receiver);
    assertEquals("{\"id\":\"x\"}", new String(
        Base64.getDecoder().decode((String) receiver.row.get("message")), StandardCharsets.UTF_8));
    assertEquals("Rejected", receiver.row.get("errorReason"));
  }

  @Test
  public void retriesWhenOriginalCannotBePreserved() {
    BigQueryStorageApiInsertError error =
        new BigQueryStorageApiInsertError(new TableRow(), "Rejected");
    assertThrows(IllegalStateException.class,
        () -> new TransactionPipeline.FactFailureFn().process(error, new CapturingReceiver()));
  }

  private static final class CapturingReceiver implements DoFn.OutputReceiver<TableRow> {
    private TableRow row;

    @Override
    public OutputBuilder<TableRow> builder(TableRow value) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void output(TableRow value) {
      row = value;
    }

    @Override
    public void outputWithTimestamp(TableRow value, Instant timestamp) {
      row = value;
    }
  }
}
