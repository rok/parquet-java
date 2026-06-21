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
package org.apache.parquet.arrow.schema;

import static java.util.Arrays.asList;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.vectorType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;
import org.junit.Test;

/**
 * Tests for the experimental opt-in conversion between an Arrow {@code FixedSizeList} and a Parquet VECTOR group.
 */
public class TestVectorSchemaConverter {

  private static final ArrowType FLOAT32 = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);

  private final SchemaConverter vectorConverter = new SchemaConverter(false, true);
  private final SchemaConverter defaultConverter = new SchemaConverter();

  private static Field field(String name, boolean nullable, ArrowType type, Field... children) {
    return new Field(name, nullable ? FieldType.nullable(type) : FieldType.notNullable(type), asList(children));
  }

  private static Schema schemaOf(Field... fields) {
    return new Schema(asList(fields));
  }

  private static Field fixedSizeList(String name, boolean nullable, int size, Field element) {
    return field(name, nullable, new ArrowType.FixedSizeList(size), element);
  }

  private static void assertFallbackToList(MessageType parquet) {
    Type v = parquet.getType("v");
    assertFalse(v.isPrimitive());
    assertEquals(listType(), v.getLogicalTypeAnnotation());
    assertFalse(vectorType().equals(v.getLogicalTypeAnnotation()));
    assertEquals(Repetition.REPEATED, parquet.getType("v", "list").getRepetition());
  }

  @Test
  public void testEligibleFixedSizeListBecomesVector() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", false, FLOAT32)));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();

    Type v = parquet.getType("v");
    assertFalse(v.isPrimitive());
    assertEquals(vectorType(), v.getLogicalTypeAnnotation());
    GroupType list = parquet.getType("v", "list").asGroupType();
    assertEquals(Repetition.VECTOR, list.getRepetition());
    assertEquals(4, list.getVectorLength());
    assertEquals(
        FLOAT, parquet.getType("v", "list", "element").asPrimitiveType().getPrimitiveTypeName());
  }

  @Test
  public void testDefaultConverterKeepsFixedSizeListAsList() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", false, FLOAT32)));
    MessageType parquet = defaultConverter.fromArrow(arrow).getParquetSchema();
    // Without the opt-in flag the FixedSizeList maps to the standard 3-level LIST.
    assertFallbackToList(parquet);
  }

  @Test
  public void testNullableOuterFallsBackToList() {
    Schema arrow = schemaOf(fixedSizeList("v", true, 4, field("element", false, FLOAT32)));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();
    assertFallbackToList(parquet);
  }

  @Test
  public void testNullableElementFallsBackToList() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", true, FLOAT32)));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();
    assertFallbackToList(parquet);
  }

  @Test
  public void testVariableWidthElementFallsBackToList() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", false, new ArrowType.Utf8())));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();
    assertFallbackToList(parquet);
  }

  @Test
  public void testParquetVectorBecomesFixedSizeList() {
    MessageType parquet = Types.buildMessage().vector(FLOAT, 4).named("v").named("m");
    Schema arrow = vectorConverter.fromParquet(parquet).getArrowSchema();

    Field v = arrow.findField("v");
    assertTrue(v.getType() instanceof ArrowType.FixedSizeList);
    assertEquals(4, ((ArrowType.FixedSizeList) v.getType()).getListSize());
    assertFalse("vector value should be non-nullable", v.isNullable());
    assertEquals(1, v.getChildren().size());
    Field element = v.getChildren().get(0);
    assertFalse("vector element should be non-nullable", element.isNullable());
    assertTrue(element.getType() instanceof ArrowType.FloatingPoint);
  }

  @Test
  public void testExplicitMapSupportsVector() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", false, FLOAT32)));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();

    SchemaMapping mapping = vectorConverter.map(arrow, parquet);
    assertEquals(1, mapping.getChildren().size());
    SchemaMapping.TypeMapping vector = mapping.getChildren().get(0);
    assertEquals(parquet.getType("v"), vector.getParquetType());
    assertEquals(1, vector.getChildren().size());
    assertEquals(parquet.getType("v", "list"), vector.getChildren().get(0).getParquetType());
    assertEquals(
        parquet.getType("v", "list", "element"),
        vector.getChildren().get(0).getChildren().get(0).getParquetType());
  }

  @Test
  public void testRoundTripArrowToParquetToArrow() {
    Schema arrow = schemaOf(fixedSizeList("v", false, 4, field("element", false, FLOAT32)));
    MessageType parquet = vectorConverter.fromArrow(arrow).getParquetSchema();
    assertEquals(Repetition.VECTOR, parquet.getType("v", "list").getRepetition());

    Schema back = vectorConverter.fromParquet(parquet).getArrowSchema();
    Field roundTripped = back.findField("v");
    assertTrue(roundTripped.getType() instanceof ArrowType.FixedSizeList);
    assertEquals(4, ((ArrowType.FixedSizeList) roundTripped.getType()).getListSize());
  }
}
