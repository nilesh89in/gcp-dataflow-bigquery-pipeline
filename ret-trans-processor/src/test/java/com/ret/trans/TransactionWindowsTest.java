package com.ret.trans;

import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;

public class TransactionWindowsTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void assignsFifteenSecondWindowsAtTheBoundary() {
    PCollection<String> windows = pipeline.apply(Create.timestamped(
        TimestampedValue.of(new byte[] {1}, new Instant(0)),
        TimestampedValue.of(new byte[] {2}, new Instant(14999)),
        TimestampedValue.of(new byte[] {3}, new Instant(15000))).withCoder(ByteArrayCoder.of()))
        .apply(TransactionPipeline.windows(15))
        .apply(ParDo.of(new DescribeWindow()));
    PAssert.that(windows).containsInAnyOrder("0:15000", "0:15000", "15000:30000");
    pipeline.run().waitUntilFinish();
  }

  private static final class DescribeWindow extends DoFn<byte[], String> {
    @ProcessElement
    public void process(BoundedWindow window, OutputReceiver<String> output) {
      IntervalWindow interval = (IntervalWindow) window;
      output.output(interval.start().getMillis() + ":" + interval.end().getMillis());
    }
  }
}
