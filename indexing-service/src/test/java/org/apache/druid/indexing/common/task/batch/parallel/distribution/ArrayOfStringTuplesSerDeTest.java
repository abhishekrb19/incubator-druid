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

package org.apache.druid.indexing.common.task.batch.parallel.distribution;

import org.apache.datasketches.memory.Memory;
import org.apache.druid.data.input.StringTuple;
import org.apache.druid.java.util.common.IAE;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class ArrayOfStringTuplesSerDeTest
{

  private final ArrayOfStringTuplesSerDe serde = new ArrayOfStringTuplesSerDe();

  @Test
  public void testStringTupleSerde()
  {
    testSerde(StringTuple.create("abc"));
    testSerde(StringTuple.create("abc", "def", "xyz"));
    testSerde(new StringTuple[]{StringTuple.create("abc"), StringTuple.create("def", "efg"), StringTuple.create("z")});
  }

  @Test
  public void testEmptyTuple()
  {
    testSerde(StringTuple.create());
    testSerde(new StringTuple[]{});
  }

  @Test
  public void testArrayWithNullAndEmptyString()
  {
    testSerde(StringTuple.create(""));
    testSerde(StringTuple.create("abc", "def", ""));
    testSerde(StringTuple.create("abc", null, "def"));
    testSerde(new StringTuple[]{StringTuple.create(null, null), StringTuple.create(null, null)});
    testSerde(new StringTuple[]{StringTuple.create("", ""), StringTuple.create("")});
    testSerde(StringTuple.create("", null, "abc"));
  }

  @Test
  public void testRejectsTupleCountBeforeReadingFirstHeader()
  {
    final Memory memory = Mockito.mock(Memory.class);
    Mockito.when(memory.getCapacity()).thenReturn(2L * Integer.BYTES);

    // There is room for one tuple header at offset zero, but not at offset one.
    Assertions.assertThrows(IllegalArgumentException.class, () -> serde.deserializeFromMemory(memory, 1L, 1));
    Mockito.verify(memory, Mockito.never()).getInt(Mockito.anyLong());
  }

  @Test
  public void testRejectsNegativeStringCountInTuple()
  {
    final Memory memory = Mockito.mock(Memory.class);
    Mockito.when(memory.getCapacity()).thenReturn(2L * Integer.BYTES);
    Mockito.when(memory.getInt(0)).thenReturn(-1);
    Assertions.assertThrows(IAE.class, () -> serde.deserializeFromMemory(memory, 1));
  }

  @Test
  public void testTruncatedTupleContent()
  {
    final byte[] serialized = serde.serializeToByteArray(StringTuple.create("abc"));
    final Memory truncated = Memory.wrap(serialized).region(0, serialized.length - 1);
    Assertions.assertThrows(IllegalArgumentException.class, () -> serde.deserializeFromMemory(truncated, 1));
  }

  @Test
  public void testSizeOf()
  {
    StringTuple stringTuple = StringTuple.create("a", "b");
    Assertions.assertEquals(serde.sizeOf(stringTuple), serde.serializeToByteArray(stringTuple).length);
  }

  private void testSerde(StringTuple stringTuple)
  {
    byte[] bytes = serde.serializeToByteArray(stringTuple);
    Assertions.assertEquals(serde.sizeOf(stringTuple), bytes.length);

    Memory wrappedMemory = Memory.wrap(bytes);
    Assertions.assertEquals(serde.sizeOf(wrappedMemory, 0, 1), bytes.length);

    StringTuple[] deserialized = serde.deserializeFromMemory(wrappedMemory, 1);
    Assertions.assertArrayEquals(new StringTuple[]{stringTuple}, deserialized);
  }

  private void testSerde(StringTuple[] inputArray)
  {
    byte[] bytes = serde.serializeToByteArray(inputArray);
    Assertions.assertEquals(serde.sizeOf(inputArray), bytes.length);

    Memory wrappedMemory = Memory.wrap(bytes);
    Assertions.assertEquals(serde.sizeOf(wrappedMemory, 0, inputArray.length), bytes.length);

    StringTuple[] deserialized = serde.deserializeFromMemory(wrappedMemory, inputArray.length);
    Assertions.assertArrayEquals(inputArray, deserialized);
  }

}
