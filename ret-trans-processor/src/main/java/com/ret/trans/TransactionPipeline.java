package com.ret.trans;

import com.google.api.services.bigquery.model.TableRow;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.regex.Pattern;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryStorageApiInsertError;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowJsonCoder;
import org.apache.beam.sdk.io.gcp.bigquery.WriteResult;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class TransactionPipeline {
  private static final Pattern TABLE =
      Pattern.compile("[a-z][a-z0-9-]{4,28}[a-z0-9]:[A-Za-z0-9_]+\\.[A-Za-z0-9_]+");
  private static final Logger LOG = LoggerFactory.getLogger(TransactionPipeline.class);

  private TransactionPipeline() {}

  public interface Options extends PipelineOptions, StreamingOptions {
    @Description("Pub/Sub subscription: projects/PROJECT/subscriptions/SUBSCRIPTION")
    @Validation.Required
    String getSubscription();
    void setSubscription(String value);

    @Description("Existing BigQuery fact table: PROJECT:DATASET.TABLE")
    @Validation.Required
    String getFactTable();
    void setFactTable(String value);

    @Description("Fixed window duration in seconds")
    @Default.Integer(15)
    Integer getWindowSeconds();
    void setWindowSeconds(Integer value);

    @Description("Existing Cloud Storage backup location in gs://BUCKET/PREFIX/ format")
    @Default.String("gs://backup-ret-trans/")
    String getBackupLocation();
    void setBackupLocation(String value);
  }

  public static void main(String[] args) {
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    validate(options);
    options.setStreaming(true);
    build(options).run();
  }

  static void validate(Options options) {
    if (options.getSubscription() == null
        || !options.getSubscription().matches("projects/[^/]+/subscriptions/[^/]+")) {
      throw new IllegalArgumentException("subscription must be projects/PROJECT/subscriptions/SUBSCRIPTION");
    }
    if (options.getFactTable() == null || !TABLE.matcher(options.getFactTable()).matches()) {
      throw new IllegalArgumentException("factTable must be PROJECT:DATASET.TABLE");
    }
    if (options.getWindowSeconds() == null || options.getWindowSeconds() <= 0) {
      throw new IllegalArgumentException("windowSeconds must be positive");
    }
    BackupToStorage.validateLocation(options.getBackupLocation());
  }

  static Pipeline build(Options options) {
    validate(options);
    Pipeline pipeline = Pipeline.create(options);
    PCollection<byte[]> input = pipeline
        .apply("Read subscription", PubsubIO.readMessages().fromSubscription(options.getSubscription()))
        .apply("Extract payload", ParDo.of(new DoFn<org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage, byte[]>() {
          @ProcessElement
          public void process(@Element org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage message,
              OutputReceiver<byte[]> output) {
            output.output(message.getPayload());
          }
        }))
        .apply("Assign fixed windows", windows(options.getWindowSeconds()));
    PCollectionTuple parsed = input.apply(new ParseTransactions());

    WriteResult facts = parsed.get(ParseTransactions.VALID)
        .apply("Write fact transactions", writer(options.getFactTable()));
    PCollection<TableRow> failedFacts = facts.getFailedStorageApiInserts()
        .apply("Prepare failed fact rows", ParDo.of(new FactFailureFn()))
        .setCoder(TableRowJsonCoder.of());

    parsed.get(ParseTransactions.INVALID)
        .apply("Store invalid transactions", ParDo.of(new BackupToStorage(options.getBackupLocation())));
    failedFacts
        .apply("Store failed fact transactions", ParDo.of(new BackupToStorage(options.getBackupLocation())));
    return pipeline;
  }

  static Window<byte[]> windows(int seconds) {
    return Window.into(FixedWindows.of(Duration.standardSeconds(seconds)));
  }

  private static BigQueryIO.Write<TableRow> writer(String table) {
    return BigQueryIO.writeTableRows()
        .to(table)
        .withMethod(BigQueryIO.Write.Method.STORAGE_API_AT_LEAST_ONCE)
        .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_NEVER)
        .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_APPEND);
  }

  static final class FactFailureFn extends DoFn<BigQueryStorageApiInsertError, TableRow> {
    @ProcessElement
    public void process(@Element BigQueryStorageApiInsertError failure, OutputReceiver<TableRow> output) {
      Metrics.counter(TransactionPipeline.class, "failed_fact_writes").inc();
      LOG.error("A fact-table write failed; routing the record to Cloud Storage.");
      Object original = failure.getRow().get("OriginalMessage");
      if (!(original instanceof String)) {
        throw new IllegalStateException("Failed fact row has no original message; retrying.");
      }
      String reason = failure.getErrorMessage();
      output.output(ParseTransactions.backup(((String) original).getBytes(StandardCharsets.UTF_8), Instant.now(),
          reason == null ? "BigQuery fact-table write failed" : reason));
    }
  }
}
