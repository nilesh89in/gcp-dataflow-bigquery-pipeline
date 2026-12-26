package com.ret.trans;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;

public class TransactionPipelineOptionsTest {
  @Test
  public void validatesRequiredOptionsAndWindow() {
    TransactionPipeline.Options options = PipelineOptionsFactory.as(TransactionPipeline.Options.class);
    assertThrows(IllegalArgumentException.class, () -> TransactionPipeline.validate(options));
    options.setSubscription("projects/example-project/subscriptions/transactions");
    options.setFactTable("example-project:retail_gaint.Fact_retail_Transaction");
    assertEquals(Integer.valueOf(15), options.getWindowSeconds());
    assertEquals("gs://backup-ret-trans/", options.getBackupLocation());
    TransactionPipeline.validate(options);
    options.setWindowSeconds(0);
    assertThrows(IllegalArgumentException.class, () -> TransactionPipeline.validate(options));
    options.setWindowSeconds(15);
    options.setFactTable("invalid");
    assertThrows(IllegalArgumentException.class, () -> TransactionPipeline.validate(options));
    options.setFactTable("example-project:retail_gaint.Fact_retail_Transaction");
    options.setBackupLocation("gcs://backup-ret-trans/");
    assertThrows(IllegalArgumentException.class, () -> TransactionPipeline.validate(options));
  }

  @Test
  public void constructsStreamingGraphWithBothBackupPaths() {
    TransactionPipeline.Options options = PipelineOptionsFactory.as(TransactionPipeline.Options.class);
    options.setSubscription("projects/example-project/subscriptions/transactions");
    options.setFactTable("example-project:retail_gaint.Fact_retail_Transaction");
    options.setStreaming(true);
    TransactionPipeline.build(options);
  }
}
