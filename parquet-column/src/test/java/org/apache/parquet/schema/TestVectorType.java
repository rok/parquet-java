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
package org.apache.parquet.schema;

import static org.apache.parquet.schema.LogicalTypeAnnotation.vectorType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.Type.Repetition;
import org.junit.Test;

/** Tests for the experimental 3-level VECTOR logical/repetition type. */
public class TestVectorType {

  private static GroupType vectorGroup(int n) {
    return Types.vector(FLOAT, n).named("v");
  }

  @Test
  public void testBuildVectorGroup() {
    GroupType v = vectorGroup(768);
    assertEquals(Repetition.REQUIRED, v.getRepetition());
    assertEquals(vectorType(), v.getLogicalTypeAnnotation());

    GroupType list = v.getType("list").asGroupType();
    assertEquals(Repetition.VECTOR, list.getRepetition());
    assertEquals(768, list.getVectorLength());
    assertEquals("element", list.getType(0).getName());
    assertEquals(FLOAT, list.getType("element").asPrimitiveType().getPrimitiveTypeName());
  }

  @Test
  public void testVectorAddsNoLevels() {
    MessageType schema = Types.buildMessage().vector(FLOAT, 4).named("v").named("m");
    String[] path = {"v", "list", "element"};
    assertEquals(0, schema.getMaxRepetitionLevel(path));
    assertEquals(0, schema.getMaxDefinitionLevel(path));
    assertEquals(4, schema.getColumnDescription(path).getVectorLength());
  }

  @Test
  public void testNullableVectorAndElementsDefinitionLevels() {
    MessageType schema = Types.buildMessage()
        .optionalVector(FLOAT, 4)
        .optionalElement()
        .named("v")
        .named("m");
    String[] path = {"v", "list", "element"};
    assertEquals(0, schema.getMaxRepetitionLevel(path));
    assertEquals(2, schema.getMaxDefinitionLevel(path));
    assertEquals(4, schema.getColumnDescription(path).getVectorLength());
  }

  @Test
  public void testParsePrintRoundTrip() {
    MessageType built = Types.buildMessage()
        .vector(FLOAT, 4)
        .named("v")
        .required(INT32)
        .named("id")
        .named("m");
    assertTrue(built.toString().contains("required group v (VECTOR)"));
    assertTrue(built.toString().contains("vector group list [4]"));

    MessageType parsed = MessageTypeParser.parseMessageType(built.toString());
    assertEquals(built, parsed);
    assertEquals(4, parsed.getType("v", "list").asGroupType().getVectorLength());
    assertEquals(Repetition.VECTOR, parsed.getType("v", "list").getRepetition());
  }

  @Test
  public void testParseToleratesGluedVectorLength() {
    MessageType schema = MessageTypeParser.parseMessageType(
        "message m { required group v (VECTOR) { vector group list[4] { required float element; } } }");
    GroupType list = schema.getType("v", "list").asGroupType();
    assertEquals(Repetition.VECTOR, list.getRepetition());
    assertEquals(4, list.getVectorLength());
  }

  @Test
  public void testParseRejectsMissingVectorLength() {
    try {
      MessageTypeParser.parseMessageType(
          "message m { required group v (VECTOR) { vector group list { required float element; } } }");
      fail("expected IllegalArgumentException for a VECTOR group with no [N] suffix");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testParseRejectsNonNumericVectorLength() {
    try {
      MessageTypeParser.parseMessageType(
          "message m { required group v (VECTOR) { vector group list [abc] { required float element; } } }");
      fail("expected IllegalArgumentException for a non-numeric vector length");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testParseRejectsEmptyVectorLength() {
    try {
      MessageTypeParser.parseMessageType(
          "message m { required group v (VECTOR) { vector group list [] { required float element; } } }");
      fail("expected IllegalArgumentException for an empty vector length suffix");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testParsePrintRoundTripFlba() {
    MessageType built = Types.buildMessage()
        .vector(FIXED_LEN_BYTE_ARRAY, 4)
        .length(16)
        .named("ids")
        .named("m");
    MessageType parsed = MessageTypeParser.parseMessageType(built.toString());
    assertEquals(built, parsed);
    assertEquals(4, parsed.getType("ids", "list").asGroupType().getVectorLength());
    assertEquals(
        16, parsed.getType("ids", "list", "element").asPrimitiveType().getTypeLength());
  }

  @Test
  public void testEqualsHonoursVectorLength() {
    GroupType v4 = vectorGroup(4);
    GroupType v4b = vectorGroup(4);
    GroupType v8 = vectorGroup(8);
    assertEquals(v4, v4b);
    assertFalse(v4.equals(v8));
  }

  @Test
  public void testRejectsNonPositiveVectorLength() {
    try {
      vectorGroup(0);
      fail("expected IllegalArgumentException for vectorLength 0");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsBinaryVectorHelper() {
    try {
      Types.vector(BINARY, 4).named("v");
      fail("expected IllegalArgumentException for a variable-width BINARY vector helper");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsVectorLengthOnNonVectorGroup() {
    try {
      Types.requiredGroup().vectorLength(4).required(FLOAT).named("x").named("g");
      fail("expected IllegalArgumentException for vectorLength on a non-VECTOR group");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsVectorPrimitive() {
    try {
      Types.primitive(FLOAT, Repetition.VECTOR).named("v");
      fail("expected IllegalArgumentException for a VECTOR primitive");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsVectorLogicalTypeOnPrimitive() {
    try {
      Types.required(FLOAT).as(vectorType()).named("v");
      fail("expected IllegalArgumentException for a primitive annotated as VECTOR");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsGroupElementForNow() {
    GroupType element = Types.requiredGroup().required(FLOAT).named("x").named("element");
    try {
      new GroupType(
          Repetition.VECTOR,
          "list",
          (LogicalTypeAnnotation) null,
          java.util.Collections.singletonList(element),
          null,
          4);
      fail("expected IllegalArgumentException for a non-primitive VECTOR element");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsVectorGroupOutsideVectorLogicalType() {
    GroupType list = Types.buildGroup(Repetition.VECTOR)
        .vectorLength(4)
        .required(FLOAT)
        .named("element")
        .named("list");
    try {
      Types.buildMessage().addField(list).named("m");
      fail("expected IllegalArgumentException for a VECTOR repetition group outside a VECTOR logical type");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testSimpleGroupRejectsPrimitiveValueForVectorListGroup() {
    MessageType schema = Types.buildMessage().vector(FLOAT, 2).named("v").named("m");
    Group vector = new SimpleGroupFactory(schema).newGroup().addGroup("v");
    try {
      vector.add("list", 1.0f);
      fail("expected IllegalArgumentException for adding a primitive value to the VECTOR list group");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testRejectsMalformedVectorGroup() {
    try {
      Types.buildGroup(Repetition.VECTOR)
          .vectorLength(4)
          .required(FLOAT)
          .named("not_element")
          .named("list");
      fail("expected IllegalArgumentException for malformed VECTOR group");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testUnionRejectsMixedVectorLengths() {
    GroupType v4 = vectorGroup(4);
    GroupType v8 = vectorGroup(8);
    try {
      v4.union(v8);
      fail("expected merge of VECTOR(4) and VECTOR(8) to fail");
    } catch (RuntimeException e) {
      // expected
    }
  }

  @Test
  public void testUnionRejectsVectorWithNonVector() {
    GroupType v4 = vectorGroup(4);
    GroupType required = Types.requiredGroup().required(FLOAT).named("x").named("v");
    try {
      v4.union(required);
      fail("expected merge of VECTOR and REQUIRED to fail");
    } catch (RuntimeException e) {
      // expected
    }
  }

  @Test
  public void testLeastRestrictiveOfAllVectors() {
    assertEquals(Repetition.VECTOR, Repetition.leastRestrictive(Repetition.VECTOR, Repetition.VECTOR));
  }

  @Test
  public void testLeastRestrictiveRejectsMixedVector() {
    try {
      Repetition.leastRestrictive(Repetition.VECTOR, Repetition.OPTIONAL);
      fail("expected IllegalArgumentException for a mix of VECTOR and a non-VECTOR repetition");
    } catch (IllegalArgumentException e) {
      // expected
    }
  }

  @Test
  public void testUnionOfMatchingVectors() {
    GroupType v4 = vectorGroup(4);
    GroupType merged = (GroupType) v4.union(vectorGroup(4));
    assertEquals(Repetition.REQUIRED, merged.getRepetition());
    assertEquals(4, merged.getType("list").asGroupType().getVectorLength());
  }
}
