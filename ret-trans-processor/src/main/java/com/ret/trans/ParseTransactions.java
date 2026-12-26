package com.ret.trans;

import com.google.api.services.bigquery.model.TableRow;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowJsonCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ParseTransactions extends PTransform<PCollection<byte[]>, PCollectionTuple> {
  private static final Logger LOG = LoggerFactory.getLogger(ParseTransactions.class);
  public static final TupleTag<TableRow> VALID = new TupleTag<>() {};
  public static final TupleTag<TableRow> INVALID = new TupleTag<>() {};

  @Override
  public PCollectionTuple expand(PCollection<byte[]> input) {
    PCollectionTuple output =
        input.apply("Map transactions", ParDo.of(new ParseFn())
            .withOutputTags(VALID, TupleTagList.of(INVALID)));
    output.get(VALID).setCoder(TableRowJsonCoder.of());
    output.get(INVALID).setCoder(TableRowJsonCoder.of());
    return output;
  }

  static TableRow backup(byte[] message, Instant timestamp, String reason) {
    return new TableRow().set("message", Base64.getEncoder().encodeToString(message))
        .set("encoding", "base64")
        .set("dateTime", timestamp.toString()).set("errorReason", reason);
  }

  private static final class ParseFn extends DoFn<byte[], TableRow> {
    private final Counter invalid = Metrics.counter(ParseTransactions.class, "invalid_transactions");

    @ProcessElement
    public void process(@Element byte[] payload, MultiOutputReceiver output) {
      Instant now = Instant.now();
      final String message;
      try {
        message = StandardCharsets.UTF_8.newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
            .decode(ByteBuffer.wrap(payload)).toString();
      } catch (CharacterCodingException e) {
        invalid.inc();
        LOG.error("A transaction is not valid UTF-8; routing it to Cloud Storage.");
        output.get(INVALID).output(backup(payload, now, "Invalid UTF-8"));
        return;
      }
      try {
        output.get(VALID).output(TransactionMapper.map(message, now));
      } catch (InvalidTransactionException e) {
        invalid.inc();
        LOG.error("A transaction is invalid; routing it to Cloud Storage.");
        output.get(INVALID).output(backup(payload, now, e.getMessage()));
      }
    }
  }
}
