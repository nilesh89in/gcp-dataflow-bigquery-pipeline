package com.example.transaction;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

public final class ParseTransactions extends PTransform<PCollection<byte[]>, PCollectionTuple> {
  public static final TupleTag<KV<byte[], Long>> VALID = new TupleTag<>() {};
  public static final TupleTag<byte[]> INVALID = new TupleTag<>() {};

  @Override
  public PCollectionTuple expand(PCollection<byte[]> input) {
    PCollectionTuple result =
        input.apply(
            "Parse JSON",
            ParDo.of(new ParseFn()).withOutputTags(VALID, TupleTagList.of(INVALID)));
    result.get(VALID).setCoder(KvCoder.of(ByteArrayCoder.of(), VarLongCoder.of()));
    result.get(INVALID).setCoder(ByteArrayCoder.of());
    return result;
  }

  private static final class ParseFn extends DoFn<byte[], KV<byte[], Long>> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @ProcessElement
    public void processElement(@Element byte[] payload, MultiOutputReceiver output) {
      try (JsonParser parser = MAPPER.getFactory().createParser(payload)) {
        if (parser.nextToken() == null) {
          output.get(INVALID).output(payload);
          return;
        }
        MAPPER.readTree(parser);
        if (parser.nextToken() != null) {
          output.get(INVALID).output(payload);
          return;
        }
      } catch (IOException e) {
        output.get(INVALID).output(payload);
        return;
      }
      output.get(VALID).output(KV.of(payload, System.currentTimeMillis()));
    }
  }
}
