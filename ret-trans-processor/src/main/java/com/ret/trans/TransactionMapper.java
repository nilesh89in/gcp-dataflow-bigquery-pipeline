package com.ret.trans;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

public final class TransactionMapper {
  private static final BigDecimal NUMERIC_LIMIT = new BigDecimal("1e29");
  private static final BigDecimal HALF_CENT = new BigDecimal("0.005");
  private static final Pattern UTC_TIMESTAMP = Pattern.compile(
      "[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
          + "(\\.[0-9]{1,6}0{0,3})?([Zz]|[+]00:00)");
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

  private TransactionMapper() {}

  public static TableRow map(String message, Instant processedAt) throws InvalidTransactionException {
    final JsonNode root;
    try {
      root = MAPPER.readTree(message);
    } catch (JsonProcessingException e) {
      throw new InvalidTransactionException("Invalid JSON");
    }
    if (root == null || !root.isObject()) {
      throw new InvalidTransactionException("Transaction must be a JSON object");
    }
    TableRow row = new TableRow()
        .set("OriginalMessage", message)
        .set("ProcessingDateTime", processedAt.toString());
    copy(root, "id", row, "TransactionId", "string");
    copy(root, "modelVersion", row, "ModelVersion", "integer");
    copy(root, "transactionNumber", row, "TicketNumber", "string");
    transactionDateTime(root, row);
    copy(root, "isTrainingMode", row, "IsTrainingMode", "boolean");
    JsonNode touchPoint = field(root, "touchPointId");
    if (touchPoint != null) {
      TableRow touch = new TableRow();
      copy(root, "touchPointId", touch, "TouchPointId", "string");
      row.set("TouchPoint", touch);
    }
    JsonNode tlog = object(root, "tlog");
    if (tlog != null) {
      copy(tlog, "receiptId", row, "ReceiptId", "string");
      copy(tlog, "transactionType", row, "TransactionType", "string");
      JsonNode totals = object(tlog, "totals");
      if (totals != null) {
        TableRow values = new TableRow();
        money(totals, "grossAmount", values, "GrossAmount");
        money(totals, "discountAmount", values, "DiscountAmount");
        money(totals, "netAmount", values, "NetAmount");
        money(totals, "grandAmount", values, "GrandAmount");
        copy(totals, "itemCount", values, "ItemCount", "integer");
        row.set("Totals", values);
      }
      JsonNode items = array(tlog, "items");
      if (items != null) {
        List<TableRow> mapped = new ArrayList<>();
        for (JsonNode item : items) {
          requireObject(item, "items[]");
          TableRow value = new TableRow();
          copy(item, "id", value, "Id", "string");
          copy(item, "productId", value, "ProductId", "string");
          copy(item, "productName", value, "ProductName", "string");
          JsonNode quantity = object(item, "quantity");
          if (quantity != null) {
            copy(quantity, "quantity", value, "Quantity", "number");
            copy(quantity, "unitOfMeasurement", value, "UnitOfMeasurement", "string");
          }
          money(item, "regularUnitPrice", value, "RegularUnitPrice");
          money(item, "extendedAmount", value, "ExtendedAmount");
          money(item, "actualAmount", value, "ActualAmount");
          discounts(item, "itemDiscounts", value, "ItemDiscounts");
          mapped.add(value);
        }
        row.set("Items", mapped);
      }
      discounts(tlog, "transactionDiscounts", row, "TransactionDiscounts");
    }
    return row;
  }

  private static void transactionDateTime(JsonNode root, TableRow row)
      throws InvalidTransactionException {
    JsonNode transactionTime = object(root, "TransactionDateTime");
    if (transactionTime == null) {
      return;
    }
    JsonNode value = field(transactionTime, "dateTime");
    if (value != null) {
      String reason = "Invalid TransactionDateTime.dateTime: expected a UTC BigQuery timestamp";
      if (!value.isTextual() || !UTC_TIMESTAMP.matcher(value.textValue()).matches()) {
        throw new InvalidTransactionException(reason);
      }
      try {
        OffsetDateTime parsed = OffsetDateTime.parse(value.textValue());
        if (parsed.getYear() < 1 || parsed.getYear() > 9999) {
          throw new InvalidTransactionException(reason);
        }
        row.set("TransactionDateTime", parsed.toInstant().toString());
      } catch (DateTimeParseException e) {
        throw new InvalidTransactionException(reason);
      }
    }
    copy(transactionTime, "originalOffset", row, "TransactionOffset", "string");
  }

  private static void discounts(JsonNode parent, String source, TableRow row, String destination)
      throws InvalidTransactionException {
    JsonNode input = array(parent, source);
    if (input == null) {
      return;
    }
    List<TableRow> values = new ArrayList<>();
    for (JsonNode discount : input) {
      requireObject(discount, source + "[]");
      TableRow value = new TableRow();
      copy(discount, "id", value, "Id", "string");
      copy(discount, "name", value, "Name", "string");
      copy(discount, "discountType", value, "DiscountType", "string");
      money(discount, "amount", value, "Amount");
      values.add(value);
    }
    row.set(destination, values);
  }

  private static void money(JsonNode parent, String source, TableRow row, String destination)
      throws InvalidTransactionException {
    JsonNode money = object(parent, source);
    if (money != null) {
      copy(money, "amount", row, destination, "money");
    }
  }

  private static JsonNode field(JsonNode parent, String name) {
    return parent.get(name);
  }

  private static JsonNode object(JsonNode parent, String name) throws InvalidTransactionException {
    JsonNode value = field(parent, name);
    if (value != null) {
      requireObject(value, name);
    }
    return value;
  }

  private static void requireObject(JsonNode value, String name) throws InvalidTransactionException {
    if (!value.isObject()) {
      throw new InvalidTransactionException("Expected object: " + name);
    }
  }

  private static JsonNode array(JsonNode parent, String name) throws InvalidTransactionException {
    JsonNode value = field(parent, name);
    if (value != null && !value.isArray()) {
      throw new InvalidTransactionException("Expected array: " + name);
    }
    return value;
  }

  private static void copy(JsonNode parent, String source, TableRow row, String destination, String type)
      throws InvalidTransactionException {
    JsonNode value = field(parent, source);
    if (value == null) {
      return;
    }
    switch (type) {
      case "string":
        if (value.isTextual()) {
          row.set(destination, value.textValue());
          return;
        }
        break;
      case "integer":
        if (value.isIntegralNumber() && value.canConvertToLong()) {
          row.set(destination, value.longValue());
          return;
        }
        break;
      case "number":
        if (value.isNumber()) {
          BigDecimal number = value.decimalValue().stripTrailingZeros();
          long integerDigits = (long) number.precision() - number.scale();
          if (number.scale() > 9 || integerDigits > 29) {
            throw new InvalidTransactionException("Number exceeds BigQuery NUMERIC precision: " + source);
          }
          row.set(destination, number.toPlainString());
          return;
        }
        break;
      case "money":
        if (value.isNumber()) {
          BigDecimal amount = value.decimalValue();
          if (amount.abs().compareTo(NUMERIC_LIMIT) >= 0) {
            throw new InvalidTransactionException("Amount exceeds BigQuery NUMERIC range: " + source);
          }
          BigDecimal rounded = amount.abs().compareTo(HALF_CENT) <= 0
              ? BigDecimal.ZERO.setScale(2)
              : amount.setScale(2, RoundingMode.HALF_EVEN);
          if (rounded.abs().compareTo(NUMERIC_LIMIT) >= 0) {
            throw new InvalidTransactionException("Amount exceeds BigQuery NUMERIC range: " + source);
          }
          row.set(destination, rounded.toPlainString());
          return;
        }
        break;
      case "boolean":
        if (value.isBoolean()) {
          row.set(destination, value.booleanValue());
          return;
        }
        break;
      default:
        throw new IllegalStateException("Unsupported mapping type");
    }
    throw new InvalidTransactionException("Expected " + type + ": " + source);
  }
}
