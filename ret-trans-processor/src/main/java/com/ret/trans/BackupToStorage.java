package com.ret.trans;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import java.net.URI;
import java.util.UUID;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class BackupToStorage extends DoFn<TableRow, Void> {
  private static final Logger LOG = LoggerFactory.getLogger(BackupToStorage.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private final String location;
  private transient Storage storage;

  BackupToStorage(String location) {
    validateLocation(location);
    this.location = location;
  }

  static void validateLocation(String location) {
    if (location == null) {
      throw new IllegalArgumentException("backupLocation must be a gs://BUCKET/PREFIX/ URI");
    }
    final URI uri;
    try {
      uri = URI.create(location);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("backupLocation must be a gs://BUCKET/PREFIX/ URI", e);
    }
    String bucket = uri.getAuthority();
    if (!"gs".equals(uri.getScheme()) || bucket == null
        || !bucket.matches("[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]")
        || bucket.contains("..") || uri.getQuery() != null || uri.getFragment() != null) {
      throw new IllegalArgumentException("backupLocation must be a gs://BUCKET/PREFIX/ URI");
    }
  }

  @Setup
  public void setup() {
    storage = StorageOptions.getDefaultInstance().getService();
  }

  @ProcessElement
  public void process(@Element TableRow backup) throws JsonProcessingException {
    try {
      write(storage, location, backup);
    } catch (StorageException e) {
      Metrics.counter(BackupToStorage.class, "failed_backup_writes").inc();
      LOG.error("A Cloud Storage backup write failed; retrying the bundle.");
      throw e;
    } catch (JsonProcessingException e) {
      Metrics.counter(BackupToStorage.class, "failed_backup_writes").inc();
      LOG.error("A backup record could not be encoded; retrying the bundle.");
      throw e;
    }
  }

  static void write(Storage storage, String location, TableRow backup) throws JsonProcessingException {
    URI uri = URI.create(location);
    String prefix = uri.getPath();
    prefix = prefix == null ? "" : prefix.replaceFirst("^/", "");
    if (!prefix.isEmpty() && !prefix.endsWith("/")) {
      prefix += "/";
    }
    BlobInfo object = BlobInfo.newBuilder(uri.getAuthority(), prefix + UUID.randomUUID() + ".json")
        .setContentType("application/json").build();
    storage.create(object, MAPPER.writeValueAsBytes(backup), Storage.BlobTargetOption.doesNotExist());
  }
}
