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

import org.apache.datasketches.common.SketchesArgumentException;
import org.apache.datasketches.memory.Memory;
import org.apache.druid.java.util.common.IAE;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class ArrayOfStringsNullSafeSerdeTest
{

  private final ArrayOfStringsNullSafeSerde serde = new ArrayOfStringsNullSafeSerde();

  @Test
  public void testStringArray()
  {
    testSerde("abc", "def", "xyz");
    testSerde("abc", "123", "456.0");
  }

  @Test
  public void testSingletonArray()
  {
    testSerde("abc");
    testSerde("xyz");
  }

  @Test
  public void testEmptyArray()
  {
    testSerde();
  }

  @Test
  public void testArrayWithNullString()
  {
    testSerde((String) null);
    testSerde("abc", null, "def");
    testSerde(null, null, null);
  }

  @Test
  public void testArrayWithEmptyString()
  {
    testSerde("");
    testSerde("abc", "def", "");
    testSerde("", "", "");
    testSerde("", null, "abc");
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0})
  public void testNonpositiveItemCountReturnsEmpty(final int numItems)
  {
    final Memory memory = Mockito.mock(Memory.class);
    Assertions.assertArrayEquals(new String[0], serde.deserializeFromMemory(memory, numItems));
    Mockito.verifyNoInteractions(memory);
  }

  @Test
  public void testNullMemoryWithZeroItems()
  {
    Assertions.assertThrows(NullPointerException.class, () -> serde.deserializeFromMemory(null, 0));
  }

  @Test
  public void testRejectsInvalidItemCountBeforeReadingFirstLength()
  {
    final Memory memory = Mockito.mock(Memory.class);
    // Every item, including a null or empty string, needs its own length header.
    Mockito.when(memory.getCapacity()).thenReturn((long) Integer.BYTES);

    Assertions.assertThrows(SketchesArgumentException.class, () -> serde.deserializeFromMemory(memory, 2));
    Mockito.verify(memory, Mockito.never()).getInt(Mockito.anyLong());
  }

  @Test
  public void testStringsAtNonzeroOffset()
  {
    final String[] strings = {null, "", "hello"};
    final byte[] serialized = serde.serializeToByteArray(strings);
    final byte[] padded = new byte[Integer.BYTES + serialized.length];
    System.arraycopy(serialized, 0, padded, Integer.BYTES, serialized.length);
    final Memory memory = Memory.wrap(padded);

    Assertions.assertArrayEquals(strings, serde.deserializeFromMemory(memory, Integer.BYTES, strings.length));
    final Memory truncated = memory.region(0, padded.length - 1);
    Assertions.assertThrows(
        SketchesArgumentException.class,
        () -> serde.deserializeFromMemory(truncated, Integer.BYTES, strings.length)
    );
  }

  @Test
  public void testIllegalStrLength()
  {
    // bytes for length = -2
    final byte[] bytes = {-2, -1, -1, -1};
    IAE exception = Assertions.assertThrows(
        IAE.class,
        () -> serde.deserializeFromMemory(Memory.wrap(bytes), 1)
    );
    Assertions.assertEquals(
        "Illegal strLength [-2] at offset [4]. Must be -1, 0 or a positive integer.",
        exception.getMessage()
    );
  }

  private void testSerde(String... inputArray)
  {
    byte[] bytes = serde.serializeToByteArray(inputArray);
    Assertions.assertEquals(serde.sizeOf(inputArray), bytes.length);
    String[] deserialized = serde.deserializeFromMemory(Memory.wrap(bytes), inputArray.length);
    Assertions.assertArrayEquals(inputArray, deserialized);
  }

}
