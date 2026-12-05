package cn.addenda.component.cache.test.codec;

import cn.addenda.component.cache.codec.*;
import cn.addenda.component.cache.codec.bytes.embedded.*;
import cn.addenda.component.cache.codec.bytes.external.*;
import cn.addenda.component.cache.codec.scalar.embedded.*;
import cn.addenda.component.cache.codec.scalar.external.*;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ReadOnlyBufferException;

/**
 * 钉住 RedissonValueCodecAdapter 用到的 io.netty.buffer.ByteBuf API。
 * <p>
 * 重点理解：
 * <ul>
 *   <li>readerIndex / writerIndex / readableBytes 是 Netty 的读写索引；</li>
 *   <li>array / arrayOffset 只有在 hasArray() 为 true 时才可用；</li>
 *   <li>相对读取 readBytes 会推进 readerIndex；</li>
 *   <li>绝对读取 getBytes(index, ...) 不会推进 readerIndex；</li>
 *   <li>slice / duplicate 共享底层数据，但有独立的 readerIndex；</li>
 *   <li>asReadOnly 后 hasArray 为 false，array() 抛 ReadOnlyBufferException；</li>
 *   <li>discardReadBytes 把未读字节移到开头，等价于 ByteBuffer 的 compact。</li>
 * </ul>
 *
 * @author addenda
 */
public class ByteBufApiTest {

  @Test
  public void testHeapBufferBasics() {
    byte[] backing = {10, 20, 30, 40, 50};
    ByteBuf buffer = Unpooled.wrappedBuffer(backing);

    Assert.assertTrue(buffer.hasArray());
    Assert.assertSame(backing, buffer.array());
    Assert.assertEquals(0, buffer.arrayOffset());
    Assert.assertEquals(0, buffer.readerIndex());
    Assert.assertEquals(5, buffer.writerIndex());
    Assert.assertEquals(5, buffer.readableBytes());

    // 绝对读取：不改变 readerIndex
    Assert.assertEquals(30, buffer.getByte(2));
    Assert.assertEquals(0, buffer.readerIndex());
    buffer.readerIndex(2);
    Assert.assertEquals(30, buffer.getByte(buffer.readerIndex()));
    Assert.assertEquals(2, buffer.readerIndex());
    Assert.assertEquals(3, buffer.readableBytes());

    // 相对读取：从 readerIndex 开始，并推进 readerIndex
    byte[] firstTwo = new byte[2];
    buffer.readBytes(firstTwo);
    Assert.assertArrayEquals(new byte[]{30, 40}, firstTwo);
    Assert.assertEquals(4, buffer.readerIndex());
    Assert.assertEquals(1, buffer.readableBytes());

    // 当前可读数据的真实底层数组下标 = arrayOffset + readerIndex
    Assert.assertEquals(50,
            buffer.array()[buffer.arrayOffset() + buffer.readerIndex()] & 0xFF);
  }

  @Test
  public void testSliceHasIndependentReaderIndexAndArrayOffset() {
    byte[] backing = {9, 9, 10, 20, 30, 9};
    ByteBuf parent = Unpooled.wrappedBuffer(backing);

    // 从index=2开始，切3个出来
    ByteBuf slice = parent.slice(2, 3);

    Assert.assertTrue(slice.hasArray());
    Assert.assertEquals(2, slice.arrayOffset());
    Assert.assertEquals(0, slice.readerIndex());
    Assert.assertEquals(3, slice.readableBytes());
    Assert.assertEquals(10, slice.getByte(0));

    // slice 的 readerIndex 独立于 parent
    slice.readerIndex(1);
    Assert.assertEquals(1, slice.readerIndex());
    Assert.assertEquals(0, parent.readerIndex());
    Assert.assertEquals(20, slice.array()[slice.arrayOffset() + slice.readerIndex()] & 0xFF);
  }

  @Test
  public void testReadBytesAdvancesButGetBytesDoesNot() {
    byte[] backing = {1, 2, 3, 4};
    ByteBuf buffer = Unpooled.wrappedBuffer(backing);
    buffer.readerIndex(1);

    byte[] absolute = new byte[2];
    // 不推进索引
    buffer.getBytes(buffer.readerIndex(), absolute);
    Assert.assertArrayEquals(new byte[]{2, 3}, absolute);
    Assert.assertEquals(1, buffer.readerIndex());
    Assert.assertEquals(3, buffer.readableBytes());

    byte[] relative = new byte[2];
    // 推进索引
    buffer.readBytes(relative);
    Assert.assertArrayEquals(new byte[]{2, 3}, relative);
    Assert.assertEquals(3, buffer.readerIndex());
    Assert.assertEquals(1, buffer.readableBytes());
  }

  @Test
  public void testDuplicateSharesDataButHasIndependentReaderIndex() {
    byte[] backing = {1, 2, 3};
    ByteBuf original = Unpooled.wrappedBuffer(backing);
    original.readerIndex(1);

    ByteBuf duplicate = original.duplicate();
    Assert.assertEquals(1, duplicate.readerIndex());
    Assert.assertEquals(original.writerIndex(), duplicate.writerIndex());

    duplicate.readerIndex(0);
    byte[] all = new byte[3];
    duplicate.readBytes(all);

    Assert.assertEquals(3, duplicate.readerIndex());
    Assert.assertEquals(1, original.readerIndex());
    Assert.assertArrayEquals(new byte[]{1, 2, 3}, all);

    // 数据共享
    backing[0] = 99;
    Assert.assertEquals(99, original.getByte(0));
    Assert.assertEquals(99, duplicate.getByte(0));
  }

  /**
   * 对齐 ByteBufferApiTest#testReadOnlyHeapBuffer：
   * 只读视图禁止写入，hasArray 为 false，array() 直接抛异常。
   */
  @Test
  public void testReadOnlyBuffer() {
    ByteBuf readOnly = Unpooled.wrappedBuffer(new byte[]{1, 2, 3}).asReadOnly();

    Assert.assertTrue(readOnly.isReadOnly());
    Assert.assertFalse(readOnly.hasArray());
    Assert.assertEquals(3, readOnly.readableBytes());

    try {
      readOnly.array();
      Assert.fail("只读 ByteBuf 的 array() 应抛 ReadOnlyBufferException");
    } catch (ReadOnlyBufferException expected) {
      // ok
    }

    byte[] value = new byte[2];
    readOnly.readBytes(value);
    Assert.assertArrayEquals(new byte[]{1, 2}, value);
    Assert.assertEquals(2, readOnly.readerIndex());
    Assert.assertEquals(1, readOnly.readableBytes());
  }

  /**
   * 对齐 ByteBufferApiTest#testCompact：
   * discardReadBytes 把未读字节移到开头，readerIndex 归零，writerIndex 变成未读长度。
   * <p>
   * ByteBuf 有独立的 readerIndex/writerIndex，所以不像 ByteBuffer 那样需要 flip 切模式。
   */
  @Test
  public void testDiscardReadBytesMovesUnreadBytesToFront() {
    ByteBuf buffer = Unpooled.wrappedBuffer(new byte[]{1, 2, 3, 4, 5, 6});
    buffer.readerIndex(2);

    Assert.assertEquals(2, buffer.readerIndex());
    Assert.assertEquals(6, buffer.writerIndex());
    Assert.assertEquals(4, buffer.readableBytes());

    buffer.discardReadBytes();

    Assert.assertEquals(0, buffer.readerIndex());
    Assert.assertEquals(4, buffer.writerIndex());
    Assert.assertEquals(4, buffer.readableBytes());
    Assert.assertEquals(3, buffer.getByte(0));
    Assert.assertEquals(4, buffer.getByte(1));
    Assert.assertEquals(5, buffer.getByte(2));
    Assert.assertEquals(6, buffer.getByte(3));

    buffer.writeByte(7);
    byte[] result = new byte[5];
    buffer.readBytes(result);
    Assert.assertArrayEquals(new byte[]{3, 4, 5, 6, 7}, result);
  }

  @Test
  public void testDirectBufferHasNoArray() {
    ByteBuf direct = Unpooled.directBuffer(3);
    try {
      direct.writeBytes(new byte[]{1, 2, 3});

      Assert.assertFalse(direct.hasArray());
      Assert.assertEquals(3, direct.readableBytes());

      byte[] value = new byte[3];
      direct.readBytes(value);
      Assert.assertArrayEquals(new byte[]{1, 2, 3}, value);
      Assert.assertEquals(3, direct.readerIndex());
      Assert.assertEquals(0, direct.readableBytes());
    } finally {
      direct.release();
    }
  }
}
