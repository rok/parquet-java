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
package org.apache.parquet.hadoop;

import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.filter2.predicate.FilterApi.eq;
import static org.apache.parquet.filter2.predicate.FilterApi.longColumn;
import static org.apache.parquet.filter2.predicate.FilterApi.or;
import static org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER;
import static org.apache.parquet.hadoop.ParquetFileReader.readFooter;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.LogicalTypeAnnotation.vectorType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** End-to-end write/read round-trip for the experimental 3-level VECTOR encoding. */
public class TestVectorReadWrite {

  private static final int VECTOR_LENGTH = 3;
  private static final int ROWS = 1000;
  private static final String VECTOR_COLUMN = "v.list.element";

  @Rule
  public TemporaryFolder temp = new TemporaryFolder();

  private static MessageType schema() {
    return Types.buildMessage()
        .vector(FLOAT, VECTOR_LENGTH)
        .named("v")
        .required(INT64)
        .named("id")
        .named("vectors");
  }

  private Path writeFile(Configuration conf, int pageSize, int rowGroupSize) throws IOException {
    return writeFile(conf, pageSize, rowGroupSize, PARQUET_1_0);
  }

  private Path writeFile(Configuration conf, int pageSize, int rowGroupSize, WriterVersion writerVersion)
      throws IOException {
    MessageType schema = schema();
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);

    Path file = new Path(new File(temp.getRoot(), "vectors.parquet").getAbsolutePath());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withRowGroupSize((long) rowGroupSize)
        .withPageSize(pageSize)
        .withWriterVersion(writerVersion)
        .withValidation(false)
        .build()) {
      for (int i = 0; i < ROWS; i++) {
        Group g = factory.newGroup();
        addVector(g, "v", i);
        g.add("id", (long) i);
        writer.write(g);
      }
    }
    return file;
  }

  private static void addVector(Group parent, String field, int row) {
    Group vector = parent.addGroup(field);
    for (int j = 0; j < VECTOR_LENGTH; j++) {
      vector.addGroup("list").add("element", elementValue(row, j));
    }
  }

  private static float getVectorElement(Group parent, String field, int element) {
    return parent.getGroup(field, 0).getGroup("list", element).getFloat("element", 0);
  }

  private static int getVectorElementCount(Group parent, String field) {
    return parent.getGroup(field, 0).getFieldRepetitionCount("list");
  }

  private static float elementValue(int row, int element) {
    return row * 10.0f + element;
  }

  private static void assertVector(Group g, String field, int row) {
    assertEquals("row " + row + " element count", VECTOR_LENGTH, getVectorElementCount(g, field));
    for (int j = 0; j < VECTOR_LENGTH; j++) {
      assertEquals("row " + row + " element " + j, elementValue(row, j), getVectorElement(g, field, j), 0.0f);
    }
  }

  @Test
  public void testRoundTrip() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(conf, 1024, 64 * 1024 * 1024);

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build()) {
      for (int i = 0; i < ROWS; i++) {
        Group g = reader.read();
        assertVector(g, "v", i);
        assertEquals((long) i, g.getLong("id", 0));
      }
      assertNull("no extra records expected", reader.read());
    }

    ParquetMetadata footer = readFooter(conf, file, NO_FILTER);
    MessageType readSchema = footer.getFileMetaData().getSchema();
    assertEquals(vectorType(), readSchema.getType("v").getLogicalTypeAnnotation());
    assertEquals(Repetition.VECTOR, readSchema.getType("v", "list").getRepetition());
    assertEquals(
        VECTOR_LENGTH, readSchema.getType("v", "list").asGroupType().getVectorLength());

    long blockRows = 0;
    for (BlockMetaData block : footer.getBlocks()) {
      blockRows += block.getRowCount();
      for (ColumnChunkMetaData column : block.getColumns()) {
        if (column.getPath().toDotString().equals(VECTOR_COLUMN)) {
          assertEquals(block.getRowCount() * VECTOR_LENGTH, column.getValueCount());
          assertTrue(
              "VECTOR statistics are element-level",
              column.getStatistics().hasNonNullValue());
        } else if (column.getPath().toDotString().equals("id")) {
          assertEquals(block.getRowCount(), column.getValueCount());
        }
      }
    }
    assertEquals(ROWS, blockRows);
  }

  @Test
  public void testRoundTripV2Pages() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(conf, 1024, 64 * 1024 * 1024, PARQUET_2_0);

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build()) {
      for (int i = 0; i < ROWS; i++) {
        Group g = reader.read();
        assertVector(g, "v", i);
        assertEquals((long) i, g.getLong("id", 0));
      }
      assertNull(reader.read());
    }

    ParquetMetadata footer = readFooter(conf, file, NO_FILTER);
    long blockRows = 0;
    for (BlockMetaData block : footer.getBlocks()) {
      blockRows += block.getRowCount();
      for (ColumnChunkMetaData column : block.getColumns()) {
        if (column.getPath().toDotString().equals(VECTOR_COLUMN)) {
          assertEquals(block.getRowCount() * VECTOR_LENGTH, column.getValueCount());
        }
      }
    }
    assertEquals(ROWS, blockRows);
  }

  @Test
  public void testNullableVectorAndElementsRoundTrip() throws IOException {
    Configuration conf = new Configuration();
    MessageType schema = Types.buildMessage()
        .optionalVector(FLOAT, VECTOR_LENGTH)
        .optionalElement()
        .named("v")
        .required(INT64)
        .named("id")
        .named("nullable_vectors");
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);

    Path file = new Path(new File(temp.getRoot(), "nullable_vectors.parquet").getAbsolutePath());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withValidation(false)
        .build()) {
      Group present = factory.newGroup();
      addVector(present, "v", 0);
      present.add("id", 0L);
      writer.write(present);

      Group nullVector = factory.newGroup();
      nullVector.add("id", 1L);
      writer.write(nullVector);

      Group nullElement = factory.newGroup();
      Group vector = nullElement.addGroup("v");
      vector.addGroup("list").add("element", elementValue(2, 0));
      vector.addGroup("list");
      vector.addGroup("list").add("element", elementValue(2, 2));
      nullElement.add("id", 2L);
      writer.write(nullElement);
    }

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build()) {
      assertVector(reader.read(), "v", 0);

      Group nullVector = reader.read();
      assertEquals(0, nullVector.getFieldRepetitionCount("v"));
      assertEquals(1L, nullVector.getLong("id", 0));

      Group nullElement = reader.read();
      Group vector = nullElement.getGroup("v", 0);
      assertEquals(VECTOR_LENGTH, vector.getFieldRepetitionCount("list"));
      assertEquals(elementValue(2, 0), vector.getGroup("list", 0).getFloat("element", 0), 0.0f);
      assertEquals(0, vector.getGroup("list", 1).getFieldRepetitionCount("element"));
      assertEquals(elementValue(2, 2), vector.getGroup("list", 2).getFloat("element", 0), 0.0f);
      assertEquals(2L, nullElement.getLong("id", 0));
      assertNull(reader.read());
    }
  }

  @Test
  public void testPartialVectorRecordRejectedWithoutValidation() throws IOException {
    Configuration conf = new Configuration();
    MessageType schema = schema();
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    Path file = new Path(new File(temp.getRoot(), "partial_vector.parquet").getAbsolutePath());

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withValidation(false)
        .build()) {
      Group g = factory.newGroup();
      Group vector = g.addGroup("v");
      vector.addGroup("list").add("element", 1.0f);
      vector.addGroup("list").add("element", 2.0f);
      g.add("id", 0L);
      try {
        writer.write(g);
        fail("expected a partial VECTOR record to be rejected even without validation");
      } catch (RuntimeException e) {
        // expected
      }
    }
  }

  @Test
  public void testEmptyVectorRecordRejectedWithoutValidation() throws IOException {
    Configuration conf = new Configuration();
    MessageType schema = schema();
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);
    Path file = new Path(new File(temp.getRoot(), "empty_vector.parquet").getAbsolutePath());

    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withValidation(false)
        .build()) {
      Group g = factory.newGroup();
      g.addGroup("v");
      g.add("id", 0L);
      try {
        writer.write(g);
        fail("expected an empty present VECTOR record to be rejected even without validation");
      } catch (RuntimeException e) {
        // expected
      }
    }
  }

  @Test
  public void testPagesAreVectorAligned() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(conf, 512, 64 * 1024 * 1024);

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(file, conf))) {
      ColumnDescriptor vectorColumn = null;
      for (ColumnDescriptor descriptor :
          reader.getFileMetaData().getSchema().getColumns()) {
        if (descriptor.getPath()[0].equals("v")) {
          vectorColumn = descriptor;
        }
      }
      assertNotNull(vectorColumn);
      assertEquals(VECTOR_LENGTH, vectorColumn.getVectorLength());

      int pageCount = 0;
      PageReadStore rowGroup;
      while ((rowGroup = reader.readNextRowGroup()) != null) {
        PageReader pages = rowGroup.getPageReader(vectorColumn);
        DataPage page;
        while ((page = pages.readPage()) != null) {
          assertEquals(
              "page value count must be a whole multiple of vector_length",
              0,
              page.getValueCount() % VECTOR_LENGTH);
          pageCount++;
        }
      }
      assertTrue("expected multiple pages for the vector column", pageCount > 1);
    }
  }

  @Test
  public void testVectorColumnHasOffsetIndex() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(conf, 512, 64 * 1024 * 1024);

    try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(file, conf))) {
      boolean checkedVectorColumn = false;
      for (BlockMetaData block : reader.getFooter().getBlocks()) {
        for (ColumnChunkMetaData column : block.getColumns()) {
          if (column.getPath().toDotString().equals(VECTOR_COLUMN)) {
            assertNotNull("VECTOR column chunk must have an OffsetIndex", reader.readOffsetIndex(column));
            checkedVectorColumn = true;
          }
        }
      }
      assertTrue("expected to find the VECTOR column chunk", checkedVectorColumn);
    }
  }

  @Test
  public void testScatteredFilteredReadKeepsVectorsAligned() throws IOException {
    Configuration conf = new Configuration();
    Path file = writeFile(conf, 512, 64 * 1024 * 1024);

    long[] wanted = {0L, 250L, 999L};
    FilterPredicate predicate = or(
        or(eq(longColumn("id"), wanted[0]), eq(longColumn("id"), wanted[1])), eq(longColumn("id"), wanted[2]));
    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .withFilter(FilterCompat.get(predicate))
        .build()) {
      for (long id : wanted) {
        Group g = reader.read();
        assertEquals(id, g.getLong("id", 0));
        assertVector(g, "v", (int) id);
      }
      assertNull(reader.read());
    }
  }

  @Test
  public void testVectorUnderRequiredGroupRoundTrip() throws IOException {
    Configuration conf = new Configuration();
    MessageType schema = Types.buildMessage()
        .requiredGroup()
        .vector(FLOAT, VECTOR_LENGTH)
        .named("v")
        .named("g")
        .required(INT64)
        .named("id")
        .named("nested_vectors");
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);

    Path file = new Path(new File(temp.getRoot(), "nested_vectors.parquet").getAbsolutePath());
    int rows = 200;
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withValidation(false)
        .build()) {
      for (int i = 0; i < rows; i++) {
        Group g = factory.newGroup();
        Group inner = g.addGroup("g");
        addVector(inner, "v", i);
        g.add("id", (long) i);
        writer.write(g);
      }
    }

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build()) {
      for (int i = 0; i < rows; i++) {
        Group g = reader.read();
        Group inner = g.getGroup("g", 0);
        assertVector(inner, "v", i);
        assertEquals((long) i, g.getLong("id", 0));
      }
      assertNull(reader.read());
    }
  }

  @Test
  public void testFixedLenByteArrayVector() throws IOException {
    Configuration conf = new Configuration();
    MessageType schema = Types.buildMessage()
        .vector(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, 2)
        .length(4)
        .named("v")
        .named("flba_vectors");
    GroupWriteSupport.setSchema(schema, conf);
    SimpleGroupFactory factory = new SimpleGroupFactory(schema);

    Path file = new Path(new File(temp.getRoot(), "flba_vectors.parquet").getAbsolutePath());
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
        .withConf(conf)
        .withCompressionCodec(UNCOMPRESSED)
        .withValidation(false)
        .build()) {
      for (int i = 0; i < 10; i++) {
        Group g = factory.newGroup();
        Group vector = g.addGroup("v");
        Group first = vector.addGroup("list");
        first.add("element", Binary.fromConstantByteArray(new byte[] {(byte) i, 0, 0, 0}));
        Group second = vector.addGroup("list");
        second.add("element", Binary.fromConstantByteArray(new byte[] {0, (byte) i, 0, 0}));
        writer.write(g);
      }
    }

    try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file)
        .withConf(conf)
        .build()) {
      for (int i = 0; i < 10; i++) {
        Group g = reader.read();
        Group vector = g.getGroup("v", 0);
        assertEquals(2, vector.getFieldRepetitionCount("list"));
        assertEquals(
            (byte) i,
            vector.getGroup("list", 0).getBinary("element", 0).getBytes()[0]);
        assertEquals(
            (byte) i,
            vector.getGroup("list", 1).getBinary("element", 0).getBytes()[1]);
      }
      assertNull(reader.read());
    }
  }
}
