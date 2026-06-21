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
package org.apache.parquet.io;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.column.ColumnWriter;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.impl.ColumnWriteStoreV1;
import org.apache.parquet.column.page.mem.MemPageStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.GroupWriter;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.Test;

/** Validates that {@link ValidatingRecordConsumer} enforces VECTOR fixed cardinality. */
public class TestVectorValidation {

  /** A delegate that ignores every event; the test only exercises the validation wrapper. */
  private static final class NoOpRecordConsumer extends RecordConsumer {
    @Override
    public void startMessage() {}

    @Override
    public void endMessage() {}

    @Override
    public void startField(String field, int index) {}

    @Override
    public void endField(String field, int index) {}

    @Override
    public void startGroup() {}

    @Override
    public void endGroup() {}

    @Override
    public void addInteger(int value) {}

    @Override
    public void addLong(long value) {}

    @Override
    public void addBoolean(boolean value) {}

    @Override
    public void addBinary(Binary value) {}

    @Override
    public void addFloat(float value) {}

    @Override
    public void addDouble(double value) {}
  }

  private static final class NoOpColumnWriteStore implements ColumnWriteStore {
    @Override
    public ColumnWriter getColumnWriter(ColumnDescriptor path) {
      return new ColumnWriter() {
        @Override
        public void writeNull(int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(Binary value, int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(boolean value, int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(float value, int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(double value, int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(int value, int repetitionLevel, int definitionLevel) {}

        @Override
        public void write(long value, int repetitionLevel, int definitionLevel) {}

        @Override
        public long getBufferedSizeInMemory() {
          return 0;
        }

        @Override
        public void close() {}
      };
    }

    @Override
    public void endRecord() {}

    @Override
    public void flush() {}

    @Override
    public long getAllocatedSize() {
      return 0;
    }

    @Override
    public long getBufferedSize() {
      return 0;
    }

    @Override
    public String memUsageString() {
      return "";
    }

    @Override
    public void close() {}
  }

  private static final MessageType SCHEMA =
      Types.buildMessage().vector(FLOAT, 3).named("v").named("m");

  private static ValidatingRecordConsumer consumer() {
    return new ValidatingRecordConsumer(new NoOpRecordConsumer(), SCHEMA);
  }

  private static ColumnWriteStore columnStore() {
    return columnStore(SCHEMA);
  }

  private static ColumnWriteStore columnStore(MessageType schema) {
    return columnStore(schema, new MemPageStore(0));
  }

  private static ColumnWriteStore columnStore(MessageType schema, MemPageStore pages) {
    return new ColumnWriteStoreV1(schema, pages, ParquetProperties.builder().build());
  }

  private static ColumnWriter vectorColumnWriter(ColumnWriteStore columnStore) {
    return columnStore.getColumnWriter(SCHEMA.getColumns().get(0));
  }

  private static void writeVector(ColumnWriter writer) {
    for (int i = 0; i < 3; i++) {
      writer.write((float) i, 0, 0);
    }
  }

  private static void writeVectorElement(RecordConsumer c, float value) {
    c.startGroup();
    c.startField("element", 0);
    c.addFloat(value);
    c.endField("element", 0);
    c.endGroup();
  }

  private static void startVector(RecordConsumer c) {
    c.startField("v", 0);
    c.startGroup();
    c.startField("list", 0);
  }

  private static void endVector(RecordConsumer c) {
    c.endField("list", 0);
    c.endGroup();
    c.endField("v", 0);
  }

  private static Group readOne(MessageType schema, MemPageStore pages) {
    MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
    RecordMaterializer<Group> recordConverter = new GroupRecordConverter(schema);
    return columnIO.getRecordReader(pages, recordConverter).read();
  }

  @Test
  public void testExactVectorLengthIsAccepted() {
    ValidatingRecordConsumer c = consumer();
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    endVector(c);
    c.endMessage();
  }

  @Test
  public void testMissingRequiredVectorRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    try {
      c.endMessage();
      fail("expected ParquetEncodingException for a missing required VECTOR without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testMissingOptionalVectorAcceptedWithoutValidation() {
    MessageType schema =
        Types.buildMessage().optionalVector(FLOAT, 3).named("v").named("m");
    ColumnWriteStore columns = columnStore(schema);
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(schema).getRecordWriter(columns);
    c.startMessage();
    c.endMessage();
    columns.close();
  }

  @Test
  public void testTooManyValuesRejected() {
    ValidatingRecordConsumer c = consumer();
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    try {
      writeVectorElement(c, 4.0f);
      fail("expected InvalidRecordException for more than vector_length elements");
    } catch (InvalidRecordException e) {
      // expected
    }
  }

  @Test
  public void testTooManyValuesRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    try {
      writeVectorElement(c, 4.0f);
      fail("expected ParquetEncodingException for more than vector_length elements without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testDuplicateOuterVectorFieldRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    endVector(c);
    try {
      c.startField("v", 0);
      fail("expected ParquetEncodingException for duplicate VECTOR field without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testDuplicateInnerVectorListFieldRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    c.startField("v", 0);
    c.startGroup();
    c.startField("list", 0);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    c.endField("list", 0);
    try {
      c.startField("list", 0);
      fail("expected ParquetEncodingException for duplicate VECTOR list field without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testMultipleVectorValuesRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    c.startField("v", 0);
    c.startGroup();
    c.startField("list", 0);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    writeVectorElement(c, 3.0f);
    c.endField("list", 0);
    c.endGroup();
    try {
      c.startGroup();
      fail("expected ParquetEncodingException for multiple vector values without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testMissingRequiredVectorElementRejectedWithoutValidation() {
    RecordConsumer c = new ColumnIOFactory(false).getColumnIO(SCHEMA).getRecordWriter(new NoOpColumnWriteStore());
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    c.startGroup();
    try {
      c.endGroup();
      fail("expected ParquetEncodingException for a missing required VECTOR element without validation");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testTooFewValuesRejected() {
    ValidatingRecordConsumer c = consumer();
    c.startMessage();
    startVector(c);
    writeVectorElement(c, 1.0f);
    writeVectorElement(c, 2.0f);
    try {
      c.endField("list", 0);
      fail("expected InvalidRecordException for fewer than vector_length elements");
    } catch (InvalidRecordException e) {
      // expected
    }
  }

  @Test
  public void testMissingVectorFieldRejected() {
    ValidatingRecordConsumer c = consumer();
    c.startMessage();
    try {
      c.endMessage();
      fail("expected InvalidRecordException for a missing VECTOR field");
    } catch (InvalidRecordException e) {
      // expected
    }
  }

  @Test
  public void testLowLevelColumnWriterAcceptsOneVectorPerRecord() {
    ColumnWriteStore columns = columnStore();
    writeVector(vectorColumnWriter(columns));
    columns.endRecord();
    columns.close();
  }

  @Test
  public void testLowLevelColumnWriterRejectsMissingVectorForRecord() {
    ColumnWriteStore columns = columnStore();
    try {
      columns.endRecord();
      fail("expected ParquetEncodingException for no vector values in a record");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testLowLevelColumnWriterRejectsMultipleVectorsForRecord() {
    ColumnWriteStore columns = columnStore();
    ColumnWriter writer = vectorColumnWriter(columns);
    writeVector(writer);
    writeVector(writer);
    try {
      columns.endRecord();
      fail("expected ParquetEncodingException for multiple vectors in a record");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testLowLevelColumnWriterRejectsNullRequiredVectorElement() {
    ColumnWriteStore columns = columnStore();
    ColumnWriter writer = vectorColumnWriter(columns);
    try {
      writer.writeNull(0, 0);
      fail("expected ParquetEncodingException for a null required VECTOR element");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testLowLevelColumnWriterRejectsNonZeroVectorRepetitionLevel() {
    ColumnWriteStore columns = columnStore();
    ColumnWriter writer = vectorColumnWriter(columns);
    try {
      writer.write(1.0f, 1, 0);
      fail("expected ParquetEncodingException for a non-zero VECTOR repetition level");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testNullableVectorElementMaterializesVectorSlot() {
    MessageType schema = Types.buildMessage()
        .vector(FLOAT, 3)
        .optionalElement()
        .named("v")
        .named("m");
    MemPageStore pages = new MemPageStore(1);
    ColumnWriteStoreV1 columns = new ColumnWriteStoreV1(
        schema, pages, ParquetProperties.builder().build());
    RecordConsumer recordWriter =
        new ColumnIOFactory(false).getColumnIO(schema).getRecordWriter(columns);

    Group g = new SimpleGroupFactory(schema).newGroup();
    Group vector = g.addGroup("v");
    vector.addGroup("list").add("element", 1.0f);
    vector.addGroup("list");
    vector.addGroup("list").add("element", 3.0f);
    new GroupWriter(recordWriter, schema).write(g);
    recordWriter.flush();
    columns.flush();

    Group read = readOne(schema, pages);
    Group readVector = read.getGroup("v", 0);
    assertEquals(3, readVector.getFieldRepetitionCount("list"));
    assertEquals(1.0f, readVector.getGroup("list", 0).getFloat("element", 0), 0.0f);
    assertEquals(0, readVector.getGroup("list", 1).getFieldRepetitionCount("element"));
    assertEquals(3.0f, readVector.getGroup("list", 2).getFloat("element", 0), 0.0f);
  }

  @Test
  public void testLowLevelColumnWriterAcceptsNullOptionalVector() {
    MessageType schema =
        Types.buildMessage().optionalVector(FLOAT, 3).named("v").named("m");
    ColumnWriteStore columns = columnStore(schema);
    ColumnWriter writer = columns.getColumnWriter(schema.getColumns().get(0));
    writer.writeNull(0, 0);
    writer.writeNull(0, 0);
    writer.writeNull(0, 0);
    columns.endRecord();
    columns.close();
  }

  @Test
  public void testLowLevelColumnWriterRejectsMixedNullAndPresentVectorSlots() {
    MessageType schema =
        Types.buildMessage().optionalVector(FLOAT, 3).named("v").named("m");
    ColumnWriteStore columns = columnStore(schema);
    ColumnWriter writer = columns.getColumnWriter(schema.getColumns().get(0));
    writer.writeNull(0, 0);
    try {
      writer.write(1.0f, 0, 1);
      fail("expected ParquetEncodingException for mixed null and present VECTOR slots");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testLowLevelColumnWriterRejectsNonNullVectorValueBelowMaxDefinitionLevel() {
    MessageType schema = Types.buildMessage()
        .vector(FLOAT, 3)
        .optionalElement()
        .named("v")
        .named("m");
    ColumnWriteStore columns = columnStore(schema);
    ColumnWriter writer = columns.getColumnWriter(schema.getColumns().get(0));
    try {
      writer.write(1.0f, 0, 0);
      fail("expected ParquetEncodingException for a non-null VECTOR element below max definition level");
    } catch (ParquetEncodingException e) {
      // expected
    }
  }

  @Test
  public void testVectorUnderOptionalAncestorAllowed() {
    MessageType schema = Types.buildMessage()
        .optionalGroup()
        .addField(Types.vector(FLOAT, 4).named("v"))
        .named("g")
        .named("m");
    new ColumnIOFactory().getColumnIO(schema);
  }

  @Test
  public void testVectorUnderRepeatedAncestorRejectedForNow() {
    MessageType schema = Types.buildMessage()
        .repeatedGroup()
        .addField(Types.vector(FLOAT, 4).named("v"))
        .named("g")
        .named("m");
    try {
      new ColumnIOFactory().getColumnIO(schema);
      fail("expected InvalidRecordException for a VECTOR under a repeated ancestor");
    } catch (InvalidRecordException e) {
      // expected
    }
  }

  @Test
  public void testColumnIORejectsRequestedVectorLengthMismatch() {
    MessageType fileSchema =
        Types.buildMessage().vector(FLOAT, 3).named("v").named("m");
    MessageType requestedSchema =
        Types.buildMessage().vector(FLOAT, 4).named("v").named("m");
    try {
      new ColumnIOFactory().getColumnIO(requestedSchema, fileSchema);
      fail("expected ParquetDecodingException for mismatched requested/file vector lengths");
    } catch (ParquetDecodingException e) {
      // expected
    }
  }
}
