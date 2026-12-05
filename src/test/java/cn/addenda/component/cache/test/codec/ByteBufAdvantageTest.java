package cn.addenda.component.cache.test.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.IllegalReferenceCountException;
import org.junit.Assert;
import org.junit.Test;

/**
 * 钉住 Netty {@link ByteBuf} 相比 JDK {@link java.nio.ByteBuffer} 的主要改进：
 * <ul>
 *   <li><b>读写索引分离</b>：readerIndex / writerIndex 各自独立，写完直接读、读一部分后可以继续写，
 *       不需要 flip / compact 切模式；</li>
 *   <li><b>容量可增长</b>：写入超过初始容量时自动扩容，ByteBuffer 是固定容量；</li>
 *   <li><b>CompositeByteBuf</b>：多段 buffer 组合成逻辑视图，不需要复制成一个新数组；</li>
 *   <li><b>引用计数</b>：retain / release 显式管理生命周期，配合池化减少 GC；</li>
 *   <li><b>零拷贝 slice</b>：slice / retainedSlice 共享底层内存，retainedSlice 还会维护父 buffer 的引用计数；</li>
 *   <li><b>读、写索引各有 mark</b>：ByteBuffer 只有一个 mark。</li>
 * </ul>
 *
 * @author addenda
 */
public class ByteBufAdvantageTest {

  @Test
  public void testSeparateReadAndWriteIndexesAvoidFlip() {
    ByteBuf buffer = Unpooled.buffer(8);

    buffer.writeBytes(new byte[]{1, 2, 3});
    Assert.assertEquals(0, buffer.readerIndex());
    Assert.assertEquals(3, buffer.writerIndex());
    Assert.assertEquals(3, buffer.readableBytes());

    byte[] one = new byte[1];
    buffer.readBytes(one);
    Assert.assertArrayEquals(new byte[]{1}, one);
    Assert.assertEquals(1, buffer.readerIndex());
    Assert.assertEquals(3, buffer.writerIndex());

    // ByteBuffer 在这里需要 compact/flip 才能继续写；ByteBuf 直接写，writerIndex 往后走
    buffer.writeByte(4);
    Assert.assertEquals(4, buffer.writerIndex());

    // 继续读：2、3、4。 这个字节数组最大只能是3，如果是4就会报错：java.lang.IndexOutOfBoundsException: readerIndex(1) + length(4) exceeds writerIndex(4):
    byte[] rest = new byte[3];
    buffer.readBytes(rest);
    Assert.assertArrayEquals(new byte[]{2, 3, 4}, rest);
    Assert.assertEquals(4, buffer.readerIndex());
    Assert.assertEquals(4, buffer.writerIndex());
    Assert.assertEquals(0, buffer.readableBytes());
  }

  @Test
  public void testCapacityCanGrow() {
    ByteBuf buffer = Unpooled.buffer(2);
    Assert.assertEquals(2, buffer.capacity());

    // ByteBuffer 固定容量，这里会 BufferOverflowException；ByteBuf 会 ensureWritable 自动扩容
    buffer.writeBytes(new byte[]{1, 2, 3, 4, 5});

    Assert.assertTrue("容量应至少增长到 5，实际 " + buffer.capacity(),
            buffer.capacity() >= 5);
    Assert.assertEquals(5, buffer.writerIndex());

    byte[] all = new byte[5];
    buffer.readBytes(all);
    Assert.assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, all);
    buffer.release();
  }

  @Test
  public void testCompositeBufferAvoidsCopy() {
    byte[] left = {1, 2};
    byte[] right = {3, 4};
    ByteBuf leftBuf = Unpooled.wrappedBuffer(left);
    ByteBuf rightBuf = Unpooled.wrappedBuffer(right);

    CompositeByteBuf composite = Unpooled.compositeBuffer();
    composite.addComponents(true, leftBuf, rightBuf);
    try {
      Assert.assertEquals(2, composite.numComponents());
      Assert.assertEquals(4, composite.readableBytes());

      // 修改底层数组，直接反映到 composite，说明没有复制
      left[0] = 9;
      right[1] = 8;
      Assert.assertEquals(9, composite.getByte(0));
      Assert.assertEquals(8, composite.getByte(3));

      byte[] all = new byte[4];
      composite.readBytes(all);
      Assert.assertArrayEquals(new byte[]{9, 2, 3, 8}, all);
    } finally {
      composite.release();
    }
  }

  @Test
  public void testReferenceCountingControlsLifetime() {
    ByteBuf buffer = Unpooled.buffer(4);
    Assert.assertEquals(1, buffer.refCnt());

    Assert.assertSame(buffer, buffer.retain());
    Assert.assertEquals(2, buffer.refCnt());

    Assert.assertFalse("2 -> 1 不会归零，release 返回 false", buffer.release());
    Assert.assertEquals(1, buffer.refCnt());

    Assert.assertTrue("1 -> 0 归零，release 返回 true", buffer.release());
    Assert.assertEquals(0, buffer.refCnt());

    try {
      buffer.readByte();
      Assert.fail("引用计数归零后不应继续访问");
    } catch (IllegalReferenceCountException expected) {
      // ok
    }
  }

  @Test
  public void testRetainedSliceSharesMemoryAndRetainsParent() {
    ByteBuf parent = Unpooled.buffer(8);
    parent.writeBytes(new byte[]{1, 2, 3, 4});

    // retainedSlice：共享底层内存，并且会 retain 父 buffer。
    // 父 buffer 的 refCnt 从 1 变成 2，所以使用完必须 release 一次。
    ByteBuf retained = parent.retainedSlice(1, 2);
    Assert.assertEquals(2, parent.refCnt());
    Assert.assertEquals(2, retained.readableBytes());

    parent.setByte(1, 9);
    Assert.assertEquals("retainedSlice 与 parent 共享底层内存", 9, retained.getByte(0));

    retained.release();
    Assert.assertEquals(1, parent.refCnt());

    // slice：同样共享底层内存，但不会 retain 父 buffer。
    // 父 buffer 的 refCnt 仍然是 1；slice 自身没有独立引用，生命周期跟随 parent。
    ByteBuf slice = parent.slice(1, 2);
    Assert.assertEquals(1, parent.refCnt());
    Assert.assertEquals(2, slice.readableBytes());

    parent.setByte(1, 7);
    Assert.assertEquals("slice 与 parent 共享底层内存", 7, slice.getByte(0));

    // 不能对 slice 调 release：AbstractDerivedByteBuf#release 会作用到 parent，
    // 进而会把 parent 的 refCnt 从 1 减到 0。
    // slice.release();

    parent.release();
    Assert.assertEquals(0, parent.refCnt());
  }

  @Test
  public void testReaderAndWriterIndexesHaveIndependentMarks() {
    ByteBuf buffer = Unpooled.buffer(8);
    buffer.writeBytes(new byte[]{1, 2, 3, 4});

    // 读索引的 mark/reset
    buffer.markReaderIndex();
    Assert.assertEquals(1, buffer.readByte());
    Assert.assertEquals(1, buffer.readerIndex());
    buffer.resetReaderIndex();
    Assert.assertEquals(0, buffer.readerIndex());

    // 写索引的 mark/reset：ByteBuffer 只有一个 mark，不能同时标记读和写
    buffer.markWriterIndex();
    buffer.writeByte(5);
    Assert.assertEquals(5, buffer.writerIndex());
    buffer.resetWriterIndex();
    Assert.assertEquals(4, buffer.writerIndex());

    buffer.release();
  }
}
