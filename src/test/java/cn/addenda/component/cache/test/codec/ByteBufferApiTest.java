package cn.addenda.component.cache.test.codec;

import cn.addenda.component.cache.codec.*;
import cn.addenda.component.cache.codec.bytes.embedded.*;
import cn.addenda.component.cache.codec.bytes.external.*;
import cn.addenda.component.cache.codec.scalar.embedded.*;
import cn.addenda.component.cache.codec.scalar.external.*;

import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;

/**
 * 钉住 LettuceValueCodecAdapter 用到的 java.nio.ByteBuffer API。
 * <p>
 * 重点理解：
 * <ul>
 *   <li>position / limit / remaining 是索引状态，不是内存所有权；</li>
 *   <li>array / arrayOffset 只有在 hasArray() 为 true 时才可用；</li>
 *   <li>slice / duplicate 共享底层数据，但有独立的 position/limit；</li>
 *   <li>相对 get(byte[]) 会推进 position，绝对 get(int) 不会；</li>
 *   <li>compact 把未读字节移到开头，并切回写模式。</li>
 * </ul>
 *
 * @author addenda
 */
public class ByteBufferApiTest {

  @Test
  public void testHeapBufferBasics() {
    byte[] backing = {10, 20, 30, 40, 50};
    ByteBuffer buffer = ByteBuffer.wrap(backing);

    Assert.assertTrue(buffer.hasArray());
    Assert.assertFalse(buffer.isReadOnly());
    Assert.assertSame(backing, buffer.array());
    Assert.assertEquals(0, buffer.arrayOffset());
    Assert.assertEquals(5, buffer.capacity());
    Assert.assertEquals(0, buffer.position());
    Assert.assertEquals(5, buffer.limit());
    Assert.assertEquals(5, buffer.remaining());

    // 绝对读取：不改变 position
    Assert.assertEquals(10, buffer.get(0) & 0xFF);
    Assert.assertEquals(0, buffer.position());

    // 相对读取：从 position 开始，并推进 position
    byte[] firstThree = new byte[3];
    buffer.get(firstThree);
    Assert.assertArrayEquals(new byte[]{10, 20, 30}, firstThree);
    Assert.assertEquals(3, buffer.position());
    Assert.assertEquals(2, buffer.remaining());

    // 再读两个字节。这个字节数组最大只能是2，如果是3就会报错：java.nio.BufferUnderflowException
    byte[] lastTwo = new byte[2];
    buffer.get(lastTwo);
    Assert.assertArrayEquals(new byte[]{40, 50}, lastTwo);
    Assert.assertEquals(5, buffer.position());
    Assert.assertEquals(0, buffer.remaining());
  }

  @Test
  public void testArrayOffsetAfterPositionAndSlice() {
    byte[] backing = {9, 9, 10, 20, 30, 9};
    ByteBuffer wrapped = ByteBuffer.wrap(backing);
    wrapped.position(2);

    // slice 共享底层数组，position 从 0 开始，剩余 4 字节
    ByteBuffer slice = wrapped.slice();
    Assert.assertTrue(slice.hasArray());
    Assert.assertEquals(2, slice.arrayOffset());
    Assert.assertEquals(0, slice.position());
    Assert.assertEquals(4, slice.remaining());
    Assert.assertEquals(10, slice.get(0) & 0xFF);

    // 当前可读数据的真实底层数组下标 = arrayOffset + position
    Assert.assertEquals(10, slice.array()[slice.arrayOffset()] & 0xFF);
    slice.position(1);
    Assert.assertEquals(20, slice.array()[slice.arrayOffset() + slice.position()] & 0xFF);
  }

  @Test
  public void testDuplicateSharesDataButHasIndependentPosition() {
    byte[] backing = {1, 2, 3};
    ByteBuffer original = ByteBuffer.wrap(backing);
    original.position(1);

    ByteBuffer duplicate = original.duplicate();
    Assert.assertEquals(1, duplicate.position());
    Assert.assertEquals(original.limit(), duplicate.limit());
    Assert.assertEquals(original.arrayOffset(), duplicate.arrayOffset());

    duplicate.position(0);
    byte[] all = new byte[3];
    duplicate.get(all);

    // duplicate 的 position 改变了，原 original 没有改变
    Assert.assertEquals(3, duplicate.position());
    Assert.assertEquals(1, original.position());
    Assert.assertArrayEquals(new byte[]{1, 2, 3}, all);

    // 数据共享：修改底层数组，两个视图都能看到
    backing[0] = 99;
    Assert.assertEquals(99, original.get(0) & 0xFF);
    Assert.assertEquals(99, duplicate.get(0) & 0xFF);
  }

  @Test
  public void testReadOnlyHeapBuffer() {
    ByteBuffer readOnly = ByteBuffer.wrap(new byte[]{1, 2, 3}).asReadOnlyBuffer();

    Assert.assertTrue(readOnly.isReadOnly());
    Assert.assertEquals(3, readOnly.remaining());

    try {
      readOnly.array();
      Assert.fail("只读 ByteBuffer 的 array() 应抛 ReadOnlyBufferException");
    } catch (ReadOnlyBufferException expected) {
      // ok
    }

    // 读取仍然可以推进 position
    byte[] value = new byte[2];
    readOnly.get(value);
    Assert.assertArrayEquals(new byte[]{1, 2}, value);
    Assert.assertEquals(2, readOnly.position());
    Assert.assertEquals(1, readOnly.remaining());
  }

  /**
   * compact：读了一部分后，把未读字节搬到开头，并切回写模式。
   * <pre>
   * 初始 put 1..6          position=6, limit=8
   * flip                   position=0, limit=6
   * get 前两个字节          position=2, limit=6, remaining=4（3,4,5,6 未读）
   * compact                position=4, limit=8：3,4,5,6 移到下标 0..3
   * put 7                  position=5
   * flip + get            读到 3,4,5,6,7
   * </pre>
   */
  @Test
  public void testCompactMovesUnreadBytesToFrontAndSwitchesToWriteMode() {
    ByteBuffer buffer = ByteBuffer.allocate(8);
    buffer.put(new byte[]{1, 2, 3, 4, 5, 6});

    buffer.flip();
    byte[] firstTwo = new byte[2];
    buffer.get(firstTwo);

    Assert.assertArrayEquals(new byte[]{1, 2}, firstTwo);
    Assert.assertEquals(2, buffer.position());
    Assert.assertEquals(6, buffer.limit());
    Assert.assertEquals(4, buffer.remaining());

    // 读模式 转为 写模式。会移动数据（copy bytes）。
    buffer.compact();

    // 未读的 3,4,5,6 被移到 0..3；position 指向可继续写的位置，limit 恢复为 capacity
    Assert.assertEquals(4, buffer.position());
    Assert.assertEquals(8, buffer.limit());
    Assert.assertEquals(4, buffer.remaining());
    Assert.assertEquals(3, buffer.get(0) & 0xFF);
    Assert.assertEquals(4, buffer.get(1) & 0xFF);
    Assert.assertEquals(5, buffer.get(2) & 0xFF);
    Assert.assertEquals(6, buffer.get(3) & 0xFF);

    buffer.put((byte) 7);

    // 写模式 转为 读模式。
    buffer.flip();

    byte[] result = new byte[5];
    buffer.get(result);
    Assert.assertArrayEquals(new byte[]{3, 4, 5, 6, 7}, result);
  }

  @Test
  public void testDirectBufferHasNoArray() {
    ByteBuffer direct = ByteBuffer.allocateDirect(3);
    direct.put(new byte[]{1, 2, 3});

    // 写模式 转为 读模式
    direct.flip();

    Assert.assertFalse(direct.hasArray());
    Assert.assertFalse(direct.isReadOnly());
    Assert.assertEquals(3, direct.remaining());

    byte[] value = new byte[3];
    direct.get(value);
    Assert.assertArrayEquals(new byte[]{1, 2, 3}, value);
    Assert.assertEquals(3, direct.position());
    Assert.assertEquals(0, direct.remaining());
  }
}
