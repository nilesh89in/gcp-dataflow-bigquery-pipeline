package com.ret.trans;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;
import org.junit.Test;

public class TransactionMapperTest {
  private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

  @Test
  public void mapsTransactionAndRoundsMoneyHalfEven() throws Exception {
    String message = """
        {"id":"abc","modelVersion":1,"transactionNumber":"12","touchPointId":"POS",
         "isTrainingMode":false,"tlog":{"receiptId":"r","transactionType":"Sale",
         "totals":{"grossAmount":{"amount":20.125},"itemCount":1},
         "items":[{"id":"line","quantity":{"quantity":2,"unitOfMeasurement":"EA"},
                   "actualAmount":{"amount":18.25},
                   "itemDiscounts":[{"id":"d","amount":{"amount":1.5}}]}],
         "transactionDiscounts":[{"name":"offer","amount":{"amount":2}}]}}
        """;
    TableRow row = TransactionMapper.map(message, NOW);
    assertEquals("abc", row.get("TransactionId"));
    assertEquals(1L, row.get("ModelVersion"));
    assertEquals("12", row.get("TicketNumber"));
    assertEquals("POS", ((TableRow) row.get("TouchPoint")).get("TouchPointId"));
    assertEquals("20.12", ((TableRow) row.get("Totals")).get("GrossAmount"));
    TableRow item = (TableRow) ((List<?>) row.get("Items")).get(0);
    assertEquals("2", item.get("Quantity"));
    assertEquals("18.25", item.get("ActualAmount"));
    TableRow discount = (TableRow) ((List<?>) item.get("ItemDiscounts")).get(0);
    assertEquals("1.50", discount.get("Amount"));
    assertEquals(message, row.get("OriginalMessage"));
    assertEquals(NOW.toString(), row.get("ProcessingDateTime"));
  }

  @Test
  public void acceptsMissingFieldsWithoutInferringVersionOrRequiredFields() throws Exception {
    TableRow row = TransactionMapper.map("{}", NOW);
    assertFalse(row.containsKey("TransactionId"));
    assertFalse(row.containsKey("TransactionVersion"));
    assertFalse(row.containsKey("TransactionDateTime"));
    assertFalse(row.containsKey("TransactionOffset"));
  }

  @Test
  public void mapsUtcTransactionTimeAndPreservesOriginalOffset() throws Exception {
    TableRow row = TransactionMapper.map("""
        {"TransactionDateTime":{"dateTime":"2025-10-10T20:52:27.492Z",
        "originalOffset":"+01:00"}}
        """, NOW);
    assertEquals("2025-10-10T20:52:27.492Z", row.get("TransactionDateTime"));
    assertEquals("+01:00", row.get("TransactionOffset"));
    assertEquals(NOW.toString(), row.get("ProcessingDateTime"));

    TableRow zeroOffset = TransactionMapper.map("""
        {"TransactionDateTime":{"dateTime":"2025-10-10T20:52:27.123456000+00:00"}}
        """, NOW);
    assertEquals("2025-10-10T20:52:27.123456Z", zeroOffset.get("TransactionDateTime"));
    assertFalse(zeroOffset.containsKey("TransactionOffset"));

    TableRow offsetOnly = TransactionMapper.map(
        "{\"TransactionDateTime\":{\"originalOffset\":\"+05:30\"}}", NOW);
    assertFalse(offsetOnly.containsKey("TransactionDateTime"));
    assertEquals("+05:30", offsetOnly.get("TransactionOffset"));
  }

  @Test
  public void declaresTimestampAndOffsetColumnsInBigQuerySchema() throws Exception {
    try (InputStream schema = getClass().getResourceAsStream("/Fact_Transactions.json")) {
      JsonNode fields = new ObjectMapper().readTree(schema);
      assertEquals("TIMESTAMP", schemaType(fields, "TransactionDateTime"));
      assertEquals("STRING", schemaType(fields, "TransactionOffset"));
    }
  }

  private static String schemaType(JsonNode fields, String name) {
    for (JsonNode field : fields) {
      if (name.equals(field.path("name").asText())) {
        return field.path("type").asText();
      }
    }
    return null;
  }

  @Test
  public void rejectsInvalidNonUtcOrUnrepresentableTransactionTimes() {
    for (String message : List.of(
        "{\"TransactionDateTime\":null}",
        "{\"TransactionDateTime\":{\"dateTime\":null}}",
        "{\"TransactionDateTime\":{\"originalOffset\":3}}",
        "{\"TransactionDateTime\":{\"dateTime\":\"2025-10-10T20:52:27+01:00\"}}",
        "{\"TransactionDateTime\":{\"dateTime\":\"2025-10-10T20:52:27\"}}",
        "{\"TransactionDateTime\":{\"dateTime\":\"2025-02-29T20:52:27Z\"}}",
        "{\"TransactionDateTime\":{\"dateTime\":\"0000-01-01T00:00:00Z\"}}",
        "{\"TransactionDateTime\":{\"dateTime\":\"2025-10-10T20:52:27.1234561Z\"}}")) {
      assertThrows(message, InvalidTransactionException.class,
          () -> TransactionMapper.map(message, NOW));
    }
  }

  @Test
  public void roundsTiesToEvenIncludingNegativeAmounts() throws Exception {
    TableRow row = TransactionMapper.map("""
        {"tlog":{"totals":{"grossAmount":{"amount":1.235},
        "netAmount":{"amount":-1.225}}}}
        """, NOW);
    TableRow totals = (TableRow) row.get("Totals");
    assertEquals("1.24", totals.get("GrossAmount"));
    assertEquals("-1.22", totals.get("NetAmount"));
  }

  @Test
  public void handlesExtremeNumbersWithoutExpandingTheirExponent() throws Exception {
    TableRow row = TransactionMapper.map(
        "{\"tlog\":{\"totals\":{\"grossAmount\":{\"amount\":1e-1000000}}}}", NOW);
    assertEquals("0.00", ((TableRow) row.get("Totals")).get("GrossAmount"));
    assertThrows(InvalidTransactionException.class, () -> TransactionMapper.map(
        "{\"tlog\":{\"totals\":{\"grossAmount\":{\"amount\":1e1000000}}}}", NOW));
    assertThrows(InvalidTransactionException.class, () -> TransactionMapper.map(
        "{\"tlog\":{\"items\":[{\"quantity\":{\"quantity\":1e-1000000}}]}}", NOW));
  }

  @Test
  public void rejectsMalformedTrailingAndWrongTypedValues() {
    for (String message : List.of("{", "{} {}", "[]", "{\"id\":null}",
        "{\"tlog\":{\"items\":[2]}}", "{\"tlog\":{\"totals\":{\"grossAmount\":3}}}")) {
      assertThrows(message, InvalidTransactionException.class,
          () -> TransactionMapper.map(message, NOW));
    }
  }
}
