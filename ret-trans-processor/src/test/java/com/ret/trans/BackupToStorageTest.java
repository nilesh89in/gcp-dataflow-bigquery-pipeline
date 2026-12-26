package com.ret.trans;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.Base64;
import org.junit.Test;

public class BackupToStorageTest {
  @Test
  public void writesRecoverableBytesAndFailureMetadata() throws Exception {
    byte[] original = new byte[] {(byte) 0xff, 1, 2};
    TableRow backup = ParseTransactions.backup(original, Instant.parse("2026-01-01T00:00:00Z"),
        "Invalid UTF-8");
    Object[] captured = new Object[2];
    Storage storage = fakeStorage((args) -> {
      captured[0] = args[0];
      captured[1] = args[1];
      return null;
    });
    BackupToStorage.write(storage, "gs://backup-ret-trans/failures/", backup);
    BlobInfo blob = (BlobInfo) captured[0];
    assertEquals("backup-ret-trans", blob.getBucket());
    assertTrue(blob.getName().startsWith("failures/"));
    JsonNode json = new ObjectMapper().readTree((byte[]) captured[1]);
    assertEquals("base64", json.get("encoding").asText());
    assertEquals("Invalid UTF-8", json.get("errorReason").asText());
    assertArrayEquals(original, Base64.getDecoder().decode(json.get("message").asText()));
  }

  @Test
  public void propagatesStorageFailuresForRetry() {
    Storage storage = fakeStorage((args) -> {
      throw new StorageException(503, "unavailable");
    });
    TableRow backup = ParseTransactions.backup(new byte[] {1}, Instant.EPOCH, "error");
    assertThrows(StorageException.class,
        () -> BackupToStorage.write(storage, "gs://backup-ret-trans/", backup));
  }

  @Test
  public void validatesStorageLocation() {
    BackupToStorage.validateLocation("gs://valid_bucket/prefix/");
    assertThrows(IllegalArgumentException.class,
        () -> BackupToStorage.validateLocation("gs://user@bucket/path"));
    assertThrows(IllegalArgumentException.class,
        () -> BackupToStorage.validateLocation("gs://bucket/path?query=value"));
  }

  private static Storage fakeStorage(CreateCall call) {
    return (Storage) Proxy.newProxyInstance(Storage.class.getClassLoader(),
        new Class<?>[] {Storage.class}, (proxy, method, args) -> {
          if ("create".equals(method.getName())) {
            return call.invoke(args);
          }
          throw new UnsupportedOperationException(method.getName());
        });
  }

  @FunctionalInterface
  private interface CreateCall {
    Object invoke(Object[] args);
  }
}
