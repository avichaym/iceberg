/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.source;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.source.metrics.EqualityDeleteFiles;
import org.apache.iceberg.spark.source.metrics.IndexedDeleteFiles;
import org.apache.iceberg.spark.source.metrics.NumDeletes;
import org.apache.iceberg.spark.source.metrics.NumSplits;
import org.apache.iceberg.spark.source.metrics.PositionalDeleteFiles;
import org.apache.iceberg.spark.source.metrics.ResultDataFiles;
import org.apache.iceberg.spark.source.metrics.ResultDeleteFiles;
import org.apache.iceberg.spark.source.metrics.ScannedDataManifests;
import org.apache.iceberg.spark.source.metrics.ScannedDeleteManifests;
import org.apache.iceberg.spark.source.metrics.SkippedDataFiles;
import org.apache.iceberg.spark.source.metrics.SkippedDataManifests;
import org.apache.iceberg.spark.source.metrics.SkippedDeleteFiles;
import org.apache.iceberg.spark.source.metrics.SkippedDeleteManifests;
import org.apache.iceberg.spark.source.metrics.TaskEqualityDeleteFiles;
import org.apache.iceberg.spark.source.metrics.TaskIndexedDeleteFiles;
import org.apache.iceberg.spark.source.metrics.TaskPositionalDeleteFiles;
import org.apache.iceberg.spark.source.metrics.TaskResultDataFiles;
import org.apache.iceberg.spark.source.metrics.TaskResultDeleteFiles;
import org.apache.iceberg.spark.source.metrics.TaskScannedDataManifests;
import org.apache.iceberg.spark.source.metrics.TaskScannedDeleteManifests;
import org.apache.iceberg.spark.source.metrics.TaskSkippedDataFiles;
import org.apache.iceberg.spark.source.metrics.TaskSkippedDataManifests;
import org.apache.iceberg.spark.source.metrics.TaskSkippedDeleteFiles;
import org.apache.iceberg.spark.source.metrics.TaskSkippedDeleteManifests;
import org.apache.iceberg.spark.source.metrics.TaskTotalDataFileSize;
import org.apache.iceberg.spark.source.metrics.TaskTotalDataManifests;
import org.apache.iceberg.spark.source.metrics.TaskTotalDeleteFileSize;
import org.apache.iceberg.spark.source.metrics.TaskTotalDeleteManifests;
import org.apache.iceberg.spark.source.metrics.TaskTotalPlanningDuration;
import org.apache.iceberg.spark.source.metrics.TotalDataFileSize;
import org.apache.iceberg.spark.source.metrics.TotalDataManifests;
import org.apache.iceberg.spark.source.metrics.TotalDeleteFileSize;
import org.apache.iceberg.spark.source.metrics.TotalDeleteManifests;
import org.apache.iceberg.spark.source.metrics.TotalPlanningDuration;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.TableScanUtil;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.metric.CustomMetric;
import org.apache.spark.sql.connector.metric.CustomTaskMetric;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics;
import org.apache.spark.sql.connector.read.streaming.MicroBatchStream;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

abstract class SparkScan implements Scan, SupportsReportStatistics {
  private static final Logger LOG = LoggerFactory.getLogger(SparkScan.class);
  private static final String NDV_KEY = "ndv";

  private final JavaSparkContext sparkContext;
  private final Table table;
  private final Supplier<FileIO> fileIO;
  private final SparkSession spark;
  private final SparkReadConf readConf;
  private final boolean caseSensitive;
  private final Schema expectedSchema;
  private final List<Expression> filterExpressions;
  private final String branch;
  private final Supplier<ScanReport> scanReportSupplier;

  // lazy variables
  private StructType readSchema;

  SparkScan(
      SparkSession spark,
      Table table,
      Supplier<FileIO> fileIO,
      SparkReadConf readConf,
      Schema expectedSchema,
      List<Expression> filters,
      Supplier<ScanReport> scanReportSupplier) {
    Schema snapshotSchema = SnapshotUtil.schemaFor(table, readConf.branch());
    SparkSchemaUtil.validateMetadataColumnReferences(snapshotSchema, expectedSchema);

    this.spark = spark;
    this.sparkContext = JavaSparkContext.fromSparkContext(spark.sparkContext());
    this.table = table;
    this.fileIO = fileIO;
    this.readConf = readConf;
    this.caseSensitive = readConf.caseSensitive();
    this.expectedSchema = expectedSchema;
    this.filterExpressions = filters != null ? filters : Collections.emptyList();
    this.branch = readConf.branch();
    this.scanReportSupplier = scanReportSupplier;
  }

  protected Table table() {
    return table;
  }

  protected String branch() {
    return branch;
  }

  protected boolean caseSensitive() {
    return caseSensitive;
  }

  protected Schema expectedSchema() {
    return expectedSchema;
  }

  protected List<Expression> filterExpressions() {
    return filterExpressions;
  }

  protected Types.StructType groupingKeyType() {
    return Types.StructType.of();
  }

  protected abstract List<? extends ScanTaskGroup<?>> taskGroups();

  @Override
  public Batch toBatch() {
    return new SparkBatch(
        sparkContext,
        table,
        fileIO,
        readConf,
        groupingKeyType(),
        taskGroups(),
        expectedSchema,
        hashCode());
  }

  @Override
  public MicroBatchStream toMicroBatchStream(String checkpointLocation) {
    return new SparkMicroBatchStream(
        sparkContext, table, fileIO, readConf, expectedSchema, checkpointLocation);
  }

  @Override
  public StructType readSchema() {
    if (readSchema == null) {
      this.readSchema = SparkSchemaUtil.convert(expectedSchema);
    }
    return readSchema;
  }

  @Override
  public Statistics estimateStatistics() {
    return estimateStatistics(SnapshotUtil.latestSnapshot(table, branch));
  }

  protected Statistics estimateStatistics(Snapshot snapshot) {
    // its a fresh table, no data
    if (snapshot == null) {
      return new Stats(0L, 0L, Collections.emptyMap());
    }

    boolean cboEnabled =
        Boolean.parseBoolean(spark.conf().get(SQLConf.CBO_ENABLED().key(), "false"));
    Map<NamedReference, ColumnStatistics> colStatsMap = Collections.emptyMap();
    if (readConf.reportColumnStats() && cboEnabled) {
      colStatsMap = Maps.newHashMap();

      // Step 1: Extract NDV from Puffin statistics files (existing logic)
      Map<Integer, Long> ndvByFieldId = Maps.newHashMap();
      List<StatisticsFile> files = table.statisticsFiles();
      Optional<StatisticsFile> file =
          files.stream().filter(f -> f.snapshotId() == snapshot.snapshotId()).findFirst();
      if (file.isPresent()) {
        List<BlobMetadata> metadataList = file.get().blobMetadata();
        Map<Integer, List<BlobMetadata>> groupedByField =
            metadataList.stream()
                .collect(
                    Collectors.groupingBy(
                        metadata -> metadata.fields().get(0), Collectors.toList()));

        for (Map.Entry<Integer, List<BlobMetadata>> entry : groupedByField.entrySet()) {
          for (BlobMetadata blobMetadata : entry.getValue()) {
            if (blobMetadata
                .type()
                .equals(
                    org.apache.iceberg.puffin.StandardBlobTypes
                        .APACHE_DATASKETCHES_THETA_V1)) {
              String ndvStr = blobMetadata.properties().get(NDV_KEY);
              if (!Strings.isNullOrEmpty(ndvStr)) {
                ndvByFieldId.put(entry.getKey(), Long.parseLong(ndvStr));
              }
            }
          }
        }
      }

      // Step 2: Aggregate min/max/nullCount from manifest entries
      Map<Integer, Object> minByFieldId = Maps.newHashMap();
      Map<Integer, Object> maxByFieldId = Maps.newHashMap();
      Map<Integer, Long> nullCountByFieldId = Maps.newHashMap();
      try {
        aggregateManifestStats(
            snapshot, minByFieldId, maxByFieldId, nullCountByFieldId);
      } catch (Exception e) {
        LOG.debug("Failed to aggregate manifest stats for CBO", e);
      }

      // Step 3: Build column stats combining NDV + min/max/nullCount
      Schema tableSchema = table.schema();
      for (org.apache.iceberg.types.Types.NestedField field : tableSchema.columns()) {
        int fieldId = field.fieldId();
        String colName = field.name();
        NamedReference ref = FieldReference.column(colName);

        Long ndv = ndvByFieldId.get(fieldId);
        Object min = minByFieldId.get(fieldId);
        Object max = maxByFieldId.get(fieldId);
        Long nullCount = nullCountByFieldId.get(fieldId);

        // Only include if we have at least some stats
        if (ndv != null || min != null || max != null || nullCount != null) {
          colStatsMap.put(
              ref, new SparkColumnStatistics(ndv, min, max, nullCount, null, null, null));
        }
      }
    }

    // estimate stats using snapshot summary only for partitioned tables
    // (metadata tables are unpartitioned)
    if (!table.spec().isUnpartitioned() && filterExpressions.isEmpty()) {
      LOG.debug(
          "Using snapshot {} metadata to estimate statistics for table {}",
          snapshot.snapshotId(),
          table.name());
      long totalRecords = totalRecords(snapshot);
      return new Stats(
          SparkSchemaUtil.estimateSize(readSchema(), totalRecords), totalRecords, colStatsMap);
    }

    long rowsCount = taskGroups().stream().mapToLong(ScanTaskGroup::estimatedRowsCount).sum();
    long sizeInBytes = SparkSchemaUtil.estimateSize(readSchema(), rowsCount);
    return new Stats(sizeInBytes, rowsCount, colStatsMap);
  }

  /**
   * Aggregates min, max, and null count across all manifest entries for the current snapshot.
   *
   * <p>For each column, min is the minimum of all per-file lower bounds, max is the maximum of all
   * per-file upper bounds, and null count is the sum of all per-file null value counts.
   *
   * <p>Values are converted to Spark-compatible types (e.g., ByteBuffer to appropriate Java
   * objects) using the column's Iceberg type for proper comparison.
   */
  private void aggregateManifestStats(
      Snapshot snapshot,
      Map<Integer, Object> minByFieldId,
      Map<Integer, Object> maxByFieldId,
      Map<Integer, Long> nullCountByFieldId) {
    Schema tableSchema = table.schema();

    for (org.apache.iceberg.ManifestFile manifest : snapshot.dataManifests(table.io())) {
      try (org.apache.iceberg.ManifestReader<org.apache.iceberg.DataFile> reader =
          org.apache.iceberg.ManifestFiles.read(manifest, table.io())) {
        for (org.apache.iceberg.DataFile dataFile : reader) {
          // Null value counts
          Map<Integer, Long> nullCounts = dataFile.nullValueCounts();
          if (nullCounts != null) {
            for (Map.Entry<Integer, Long> entry : nullCounts.entrySet()) {
              nullCountByFieldId.merge(entry.getKey(), entry.getValue(), Long::sum);
            }
          }

          // Lower bounds
          Map<Integer, java.nio.ByteBuffer> lowerBounds = dataFile.lowerBounds();
          if (lowerBounds != null) {
            for (Map.Entry<Integer, java.nio.ByteBuffer> entry : lowerBounds.entrySet()) {
              int fieldId = entry.getKey();
              org.apache.iceberg.types.Types.NestedField field =
                  tableSchema.findField(fieldId);
              if (field == null) {
                continue;
              }
              Object value =
                  org.apache.iceberg.types.Conversions.fromByteBuffer(
                      field.type(), entry.getValue());
              Object sparkValue = toSparkValue(value, field.type());
              if (sparkValue != null) {
                minByFieldId.merge(
                    fieldId,
                    sparkValue,
                    (a, b) -> compareValues(a, b) <= 0 ? a : b);
              }
            }
          }

          // Upper bounds
          Map<Integer, java.nio.ByteBuffer> upperBounds = dataFile.upperBounds();
          if (upperBounds != null) {
            for (Map.Entry<Integer, java.nio.ByteBuffer> entry : upperBounds.entrySet()) {
              int fieldId = entry.getKey();
              org.apache.iceberg.types.Types.NestedField field =
                  tableSchema.findField(fieldId);
              if (field == null) {
                continue;
              }
              Object value =
                  org.apache.iceberg.types.Conversions.fromByteBuffer(
                      field.type(), entry.getValue());
              Object sparkValue = toSparkValue(value, field.type());
              if (sparkValue != null) {
                maxByFieldId.merge(
                    fieldId,
                    sparkValue,
                    (a, b) -> compareValues(a, b) >= 0 ? a : b);
              }
            }
          }
        }
      } catch (java.io.IOException e) {
        LOG.debug("Failed to read manifest for column stats aggregation", e);
      }
    }
  }

  /**
   * Converts an Iceberg value to a Spark-compatible value for column statistics. Spark's CBO
   * expects Java types it can compare: Integer, Long, Float, Double, BigDecimal, String, etc.
   */
  @SuppressWarnings("unchecked")
  private static Object toSparkValue(
      Object value, org.apache.iceberg.types.Type icebergType) {
    if (value == null) {
      return null;
    }
    switch (icebergType.typeId()) {
      case INTEGER:
        return value;
      case LONG:
        return value;
      case FLOAT:
        return value;
      case DOUBLE:
        return value;
      case DECIMAL:
        return value;
      case DATE:
        // Iceberg stores dates as int (days since epoch), Spark expects the same
        return value;
      case TIMESTAMP:
      case TIMESTAMP_NANO:
        return value;
      case STRING:
        return value instanceof CharSequence ? value.toString() : value;
      default:
        // Skip complex types (binary, struct, list, map) for CBO
        return null;
    }
  }

  /**
   * Compares two values of the same type for min/max aggregation. Both values must be Comparable.
   */
  @SuppressWarnings({"unchecked", "rawtypes"})
  private static int compareValues(Object a, Object b) {
    if (a instanceof Comparable && b instanceof Comparable) {
      return ((Comparable) a).compareTo(b);
    }
    return 0;
  }

  private long totalRecords(Snapshot snapshot) {
    Map<String, String> summary = snapshot.summary();
    return PropertyUtil.propertyAsLong(summary, SnapshotSummary.TOTAL_RECORDS_PROP, Long.MAX_VALUE);
  }

  @Override
  public String description() {
    String groupingKeyFieldNamesAsString =
        groupingKeyType().fields().stream()
            .map(Types.NestedField::name)
            .collect(Collectors.joining(", "));

    return String.format(
        "%s (branch=%s) [filters=%s, groupedBy=%s]",
        table(), branch(), Spark3Util.describe(filterExpressions), groupingKeyFieldNamesAsString);
  }

  @Override
  public CustomTaskMetric[] reportDriverMetrics() {
    ScanReport scanReport = scanReportSupplier != null ? scanReportSupplier.get() : null;

    if (scanReport == null) {
      return new CustomTaskMetric[0];
    }

    List<CustomTaskMetric> driverMetrics = Lists.newArrayList();

    // common
    driverMetrics.add(TaskTotalPlanningDuration.from(scanReport));

    // data manifests
    driverMetrics.add(TaskTotalDataManifests.from(scanReport));
    driverMetrics.add(TaskScannedDataManifests.from(scanReport));
    driverMetrics.add(TaskSkippedDataManifests.from(scanReport));

    // data files
    driverMetrics.add(TaskResultDataFiles.from(scanReport));
    driverMetrics.add(TaskSkippedDataFiles.from(scanReport));
    driverMetrics.add(TaskTotalDataFileSize.from(scanReport));

    // delete manifests
    driverMetrics.add(TaskTotalDeleteManifests.from(scanReport));
    driverMetrics.add(TaskScannedDeleteManifests.from(scanReport));
    driverMetrics.add(TaskSkippedDeleteManifests.from(scanReport));

    // delete files
    driverMetrics.add(TaskTotalDeleteFileSize.from(scanReport));
    driverMetrics.add(TaskResultDeleteFiles.from(scanReport));
    driverMetrics.add(TaskEqualityDeleteFiles.from(scanReport));
    driverMetrics.add(TaskIndexedDeleteFiles.from(scanReport));
    driverMetrics.add(TaskPositionalDeleteFiles.from(scanReport));
    driverMetrics.add(TaskSkippedDeleteFiles.from(scanReport));

    return driverMetrics.toArray(new CustomTaskMetric[0]);
  }

  @Override
  public CustomMetric[] supportedCustomMetrics() {
    return new CustomMetric[] {
      // task metrics
      new NumSplits(),
      new NumDeletes(),

      // common
      new TotalPlanningDuration(),

      // data manifests
      new TotalDataManifests(),
      new ScannedDataManifests(),
      new SkippedDataManifests(),

      // data files
      new ResultDataFiles(),
      new SkippedDataFiles(),
      new TotalDataFileSize(),

      // delete manifests
      new TotalDeleteManifests(),
      new ScannedDeleteManifests(),
      new SkippedDeleteManifests(),

      // delete files
      new TotalDeleteFileSize(),
      new ResultDeleteFiles(),
      new EqualityDeleteFiles(),
      new IndexedDeleteFiles(),
      new PositionalDeleteFiles(),
      new SkippedDeleteFiles()
    };
  }

  protected long adjustSplitSize(List<? extends ScanTask> tasks, long splitSize) {
    if (readConf.splitSizeOption() == null && readConf.adaptiveSplitSizeEnabled()) {
      long scanSize = tasks.stream().mapToLong(ScanTask::sizeBytes).sum();
      int parallelism = readConf.parallelism();
      return TableScanUtil.adjustSplitSize(scanSize, parallelism, splitSize);
    } else {
      return splitSize;
    }
  }
}
