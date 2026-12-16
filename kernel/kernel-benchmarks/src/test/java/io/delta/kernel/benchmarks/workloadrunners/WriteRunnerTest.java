/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.kernel.benchmarks.workloadrunners;

import static io.delta.kernel.internal.util.FileNames.deltaFile;
import static io.delta.kernel.utils.CloseableIterable.emptyIterable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.benchmarks.models.TableInfo;
import io.delta.kernel.benchmarks.models.WorkloadSpec;
import io.delta.kernel.benchmarks.models.WriteSpec;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.openjdk.jmh.infra.Blackhole;

class WriteRunnerTest {

  @Test
  void deserializesLegacyWriteSpec() throws Exception {
    ObjectMapper mapper = new ObjectMapper();
    for (String domainMetadata :
        List.of(
            "",
            ",\"domain_metadata_added\":null,\"domain_metadata_removed\":null",
            ",\"domain_metadata_added\":[],\"domain_metadata_removed\":[]")) {
      WriteSpec spec =
          (WriteSpec)
              WorkloadSpec.fromJsonString(
                  "{\"type\":\"write\",\"table_info\":{\"name\":\"test\"},"
                      + "\"commits\":[{\"data_files_path\":\"append.json\""
                      + domainMetadata
                      + "}]}");

      assertEquals(1, spec.getCommits().size());
      assertEquals("append.json", spec.getCommits().get(0).getDataFilesPath());
      JsonNode commit = mapper.readTree(spec.toJsonString()).path("commits").path(0);
      assertFalse(commit.has("domain_metadata_added"));
      assertFalse(commit.has("domain_metadata_removed"));
    }
  }

  @Test
  void preservesDomainMetadataThroughBenchmarkJson() throws Exception {
    WorkloadSpec spec =
        WorkloadSpec.fromJsonString(
            "{\"type\":\"write\",\"table_info\":{\"name\":\"test\"},\"commits\":[{"
                + "\"domain_metadata_added\":[{\"domain\":\"new\",\"configuration\":\"config\"}],"
                + "\"domain_metadata_removed\":[\"old\"]}]}");

    JsonNode commit = new ObjectMapper().readTree(spec.toJsonString()).path("commits").path(0);
    JsonNode addition = commit.path("domain_metadata_added").path(0);
    assertEquals("new", addition.path("domain").asText());
    assertEquals("config", addition.path("configuration").asText());
    assertEquals("old", commit.path("domain_metadata_removed").path(0).asText());
  }

  @Test
  void rejectsMalformedDomainMetadataAtParseTime() {
    for (String commit :
        List.of(
            "{\"domain_metadata_added\":[{\"configuration\":\"config\"}]}",
            "{\"domain_metadata_added\":[{\"domain\":null,\"configuration\":\"config\"}]}",
            "{\"domain_metadata_added\":[{\"domain\":\"test\"}]}",
            "{\"domain_metadata_added\":[{\"domain\":\"test\",\"configuration\":null}]}",
            "{\"domain_metadata_added\":[null]}",
            "{\"domain_metadata_removed\":[null]}")) {
      String spec = "{\"type\":\"write\",\"commits\":[" + commit + "]}";
      JsonMappingException error =
          assertThrows(JsonMappingException.class, () -> WorkloadSpec.fromJsonString(spec), commit);
      // An unknown field also raises a JsonMappingException; require a real validation failure.
      assertFalse(error instanceof UnrecognizedPropertyException, commit);
    }
  }

  @Test
  void rejectsDomainMetadataOnUnsupportedTableDuringSetup(@TempDir Path tempDir) throws Exception {
    TableInfo table = new TableInfo();
    table.name = "test";
    table.setTableInfoPath(tempDir.toString());
    String tableRoot = table.getResolvedTableRoot();
    Engine engine = DefaultEngine.create(new Configuration());
    TableManager.buildCreateTableTransaction(
            tableRoot, new StructType().add("letter", StringType.STRING), "test")
        .build(engine)
        .commit(engine, emptyIterable());
    Path logDir = Path.of(tableRoot, "_delta_log");

    for (String commit :
        List.of(
            "{\"domain_metadata_added\":[{\"domain\":\"test\",\"configuration\":\"config\"}]}",
            "{\"domain_metadata_removed\":[\"test\"]}")) {
      WorkloadSpec spec =
          WorkloadSpec.fromJsonString("{\"type\":\"write\",\"commits\":[" + commit + "]}");
      spec.setTableInfo(table);
      IllegalStateException error =
          assertThrows(IllegalStateException.class, spec.getRunner(engine)::setup, commit);
      assertTrue(
          error
              .getMessage()
              .contains("domainMetadata table feature required by the write benchmark spec"));
      try (Stream<Path> logFiles = Files.list(logDir)) {
        assertEquals(
            List.of(Path.of(deltaFile(logDir.toString(), 0))),
            logFiles
                .filter(file -> file.getFileName().toString().endsWith(".json"))
                .collect(Collectors.toList()));
      }
    }
  }

  @Test
  void commitsDomainMetadataAndDataFiles(@TempDir Path tempDir) throws Exception {
    TableInfo table = new TableInfo();
    table.name = "test";
    table.setTableInfoPath(tempDir.toString());
    String tableRoot = table.getResolvedTableRoot();
    Engine engine = DefaultEngine.create(new Configuration());
    StructType schema =
        new StructType()
            .add("letter", StringType.STRING)
            .add("number", LongType.LONG)
            .add("a_float", DoubleType.DOUBLE);
    TableManager.buildCreateTableTransaction(tableRoot, schema, "test")
        .withTableProperties(
            Map.of(
                TableFeatures.DOMAIN_METADATA_W_FEATURE.getTableFeatureSupportKey(),
                TableFeatures.SET_TABLE_FEATURE_SUPPORTED_VALUE))
        .build(engine)
        .commit(engine, emptyIterable());

    Path dataFile = Path.of(tableRoot, "appended.parquet");
    try (InputStream parquet =
        getClass()
            .getResourceAsStream(
                "/workload_specs/basic_append/delta/"
                    + "part-00000-c9f44819-b06d-45dd-b33d-ae9aa1b96909-c000.snappy.parquet")) {
      Files.copy(parquet, dataFile);
    }
    Path specDir = Files.createDirectories(tempDir.resolve("specs/test"));
    Files.writeString(
        specDir.resolve("append.json"),
        "{\"adds\":[{\"path\":\"appended.parquet\",\"size\":"
            + Files.size(dataFile)
            + ",\"modification_time\":1}]}");
    Files.writeString(
        specDir.resolve("spec.json"),
        "{\"type\":\"write\",\"commits\":[{"
            + "\"data_files_path\":\"append.json\","
            + "\"domain_metadata_added\":[{\"domain\":\"temporary\",\"configuration\":\"first\"},"
            + "{\"domain\":\"retained\",\"configuration\":\"first\"}],"
            + "\"domain_metadata_removed\":null},{"
            + "\"domain_metadata_added\":[{\"domain\":\"retained\",\"configuration\":\"second\"}],"
            + "\"domain_metadata_removed\":[\"temporary\"]}]}");
    WorkloadSpec spec =
        WorkloadSpec.fromJsonPath(specDir.resolve("spec.json").toString(), "test", table);
    WorkloadRunner runner = WorkloadSpec.fromJsonString(spec.toJsonString()).getRunner(engine);
    Blackhole blackhole =
        new Blackhole(
            "Today's password is swordfish. "
                + "I understand instantiating Blackholes directly is dangerous.");
    ObjectMapper mapper = new ObjectMapper();
    String logDir = Path.of(tableRoot, "_delta_log").toString();
    for (int invocation = 0; invocation < 2; invocation++) {
      runner.setup();
      try {
        runner.executeAsBenchmark(blackhole);

        Snapshot first = TableManager.loadSnapshot(tableRoot).atVersion(1).build(engine);
        assertEquals(Optional.of("first"), first.getDomainMetadata("temporary"));
        assertEquals(Optional.of("first"), first.getDomainMetadata("retained"));
        Snapshot latest = TableManager.loadSnapshot(tableRoot).build(engine);
        assertEquals(2, latest.getVersion());
        assertEquals(Optional.empty(), latest.getDomainMetadata("temporary"));
        assertEquals(Optional.of("second"), latest.getDomainMetadata("retained"));
        assertEquals(List.of("appended.parquet"), scanFilePaths(latest, engine));
        for (long version : List.of(1L, 2L)) {
          for (String line : Files.readAllLines(Path.of(deltaFile(logDir, version)))) {
            JsonNode action = mapper.readTree(line);
            assertFalse(action.has("protocol"), line);
            assertFalse(action.has("metaData"), line);
          }
        }
      } finally {
        runner.cleanup();
      }

      Snapshot reverted = TableManager.loadSnapshot(tableRoot).build(engine);
      assertEquals(0, reverted.getVersion());
      assertTrue(scanFilePaths(reverted, engine).isEmpty());
      assertTrue(Files.isRegularFile(dataFile));
    }
  }

  private static List<String> scanFilePaths(Snapshot snapshot, Engine engine) throws Exception {
    List<String> paths = new ArrayList<>();
    try (CloseableIterator<FilteredColumnarBatch> batches =
        snapshot.getScanBuilder().build().getScanFiles(engine)) {
      while (batches.hasNext()) {
        try (CloseableIterator<Row> rows = batches.next().getRows()) {
          rows.forEachRemaining(row -> paths.add(InternalScanFileUtils.getFilePath(row)));
        }
      }
    }
    return paths;
  }
}
