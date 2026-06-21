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
package org.apache.parquet.column.impl;

import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.junit.Assert.fail;

import java.util.Collections;
import org.apache.parquet.Version;
import org.apache.parquet.VersionParser;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.mem.MemPageReader;
import org.apache.parquet.column.page.mem.MemPageWriter;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.Types;
import org.junit.Test;

/**
 * Exercises the read-time guards that reject a malformed VECTOR column chunk whose value counts are not whole
 * multiples of {@code vector_length}.
 */
public class TestVectorCorruptionGuards {

  private static final int VECTOR_LENGTH = 3;

  private static ColumnDescriptor vectorColumn() {
    return Types.buildMessage()
        .vector(FLOAT, VECTOR_LENGTH)
        .named("v")
        .named("m")
        .getColumns()
        .get(0);
  }

  private static ColumnReaderImpl reader(ColumnDescriptor col, MemPageReader pageReader) throws Exception {
    return reader(col, pageReader, -1L);
  }

  private static ColumnReaderImpl reader(ColumnDescriptor col, MemPageReader pageReader, long rowCount)
      throws Exception {
    return new ColumnReaderImpl(
        col, pageReader, new PrimitiveConverter() {}, VersionParser.parse(Version.FULL_VERSION), rowCount);
  }

  @Test
  public void testChunkValueCountNotMultipleRejected() throws Exception {
    ColumnDescriptor col = vectorColumn();
    // 7 is not a whole multiple of vector_length 3.
    MemPageReader pageReader = new MemPageReader(7L, Collections.<DataPage>emptyIterator(), null);
    try {
      reader(col, pageReader);
      fail("expected ParquetDecodingException for a chunk value count that is not a multiple of vector_length");
    } catch (ParquetDecodingException e) {
      // expected
    }
  }

  @Test
  public void testChunkValueCountInconsistentWithRowCountRejected() throws Exception {
    ColumnDescriptor col = vectorColumn();
    // 6 is a whole multiple of 3, but row_count 3 requires 9 element slots.
    MemPageReader pageReader = new MemPageReader(6L, Collections.<DataPage>emptyIterator(), null);
    try {
      reader(col, pageReader, 3L);
      fail("expected ParquetDecodingException for a chunk value count inconsistent with row_count");
    } catch (ParquetDecodingException e) {
      // expected
    }
  }

  @Test
  public void testPageValueCountNotMultipleRejected() throws Exception {
    ColumnDescriptor col = vectorColumn();
    // Two pages whose total (4 + 2 = 6) is a multiple of 3, but the first page (4) is not: the per-page guard
    // must reject it even though the chunk total passes.
    MemPageWriter pageWriter = new MemPageWriter();
    ColumnWriterV2 writer = new ColumnWriterV2(
        col,
        pageWriter,
        ParquetProperties.builder().withWriterVersion(PARQUET_2_0).build());
    for (int i = 0; i < 4; i++) {
      writer.write((float) i, 0, 0);
    }
    writer.writePage();
    for (int i = 0; i < 2; i++) {
      writer.write((float) i, 0, 0);
    }
    writer.writePage();
    writer.finalizeColumnChunk();

    MemPageReader pageReader =
        new MemPageReader(6L, pageWriter.getPages().iterator(), pageWriter.getDictionaryPage());
    try {
      // The first page is read during construction (consume()), so the guard fires here.
      reader(col, pageReader);
      fail("expected ParquetDecodingException for a page value count that is not a multiple of vector_length");
    } catch (ParquetDecodingException e) {
      // expected
    }
  }
}
