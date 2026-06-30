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
package org.apache.parquet.format.converter;

import static org.apache.parquet.schema.LogicalTypeAnnotation.vectorType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.List;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.VectorType;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.Test;

/** Round-trip tests for the experimental VECTOR logical/repetition type. */
public class TestVectorMetadataConverter {

  private final ParquetMetadataConverter converter = new ParquetMetadataConverter();

  @Test
  public void testVectorSchemaElementsCarryLogicalTypeAndVectorLength() {
    MessageType schema = Types.buildMessage()
        .vector(FLOAT, 768)
        .named("embedding")
        .required(INT64)
        .named("id")
        .named("m");

    List<SchemaElement> elements = converter.toParquetSchema(schema);
    SchemaElement embedding = null;
    SchemaElement list = null;
    for (SchemaElement element : elements) {
      if ("embedding".equals(element.getName())) {
        embedding = element;
      } else if ("list".equals(element.getName())) {
        list = element;
      }
    }
    assertNotNull("embedding element not found", embedding);
    assertTrue(embedding.isSetLogicalType());
    assertFalse(embedding.isSetVector_length());

    assertNotNull("list element not found", list);
    assertEquals(FieldRepetitionType.VECTOR, list.getRepetition_type());
    assertTrue(list.isSetVector_length());
    assertEquals(768, list.getVector_length());
  }

  @Test
  public void testVectorRoundTrip() {
    MessageType expected = Types.buildMessage()
        .vector(FLOAT, 4)
        .named("v")
        .required(INT64)
        .named("id")
        .named("m");

    List<SchemaElement> elements = converter.toParquetSchema(expected);
    MessageType actual = converter.fromParquetSchema(elements, null);

    assertEquals(expected, actual);
    assertEquals(vectorType(), actual.getType("v").getLogicalTypeAnnotation());
    assertEquals(Repetition.VECTOR, actual.getType("v", "list").getRepetition());
    assertEquals(4, actual.getType("v", "list").asGroupType().getVectorLength());
  }

  @Test
  public void testRejectsVectorLogicalTypeOnPrimitiveSchemaElement() {
    SchemaElement root = new SchemaElement("m");
    root.setNum_children(1);

    SchemaElement primitive = new SchemaElement("v");
    primitive.setRepetition_type(FieldRepetitionType.REQUIRED);
    primitive.setType(org.apache.parquet.format.Type.FLOAT);
    primitive.setLogicalType(LogicalType.VECTOR(new VectorType()));

    try {
      converter.fromParquetSchema(List.of(root, primitive), null);
      fail("expected ParquetDecodingException for primitive VECTOR logical type");
    } catch (ParquetDecodingException e) {
      // expected
    }
  }

  @Test
  public void testNonVectorHasNoVectorLength() {
    MessageType schema = Types.buildMessage().required(FLOAT).named("f").named("m");
    SchemaElement element = converter.toParquetSchema(schema).get(1);
    assertEquals("f", element.getName());
    assertFalse(element.isSetVector_length());
  }
}
