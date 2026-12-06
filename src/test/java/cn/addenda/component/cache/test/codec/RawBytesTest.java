package cn.addenda.component.cache.test.codec;

import cn.addenda.component.cache.CacheIllegalArgumentException;
import cn.addenda.component.cache.codec.RawBytes;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * 钉住 {@link RawBytes} 的入参约束：拒绝 null，不对字节内容做前缀解释，
 * 并且不做防御性复制。
 *
 * @author addenda
 */
public class RawBytesTest {

  @Test
  public void testNullBytesRejected() {
    try {
      RawBytes.of((byte[]) null);
      Assert.fail("RawBytes 不应接受 null byte[]");
    } catch (CacheIllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("must not be null"));
    }
  }

  @Test
  public void testNullStringRejected() {
    try {
      RawBytes.of((String) null);
      Assert.fail("RawBytes 不应接受 null String");
    } catch (CacheIllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("must not be null"));
    }
  }

  @Test
  public void testBytesAreNotInterpreted() {
    Assert.assertArrayEquals(new byte[0], RawBytes.of(new byte[0]).bytes);
    Assert.assertArrayEquals(new byte[0], RawBytes.of("").bytes);
    Assert.assertArrayEquals(new byte[]{0}, RawBytes.of(new byte[]{0}).bytes);
    Assert.assertArrayEquals(new byte[]{1}, RawBytes.of(new byte[]{1}).bytes);
    Assert.assertArrayEquals(new byte[]{(byte) 0xFE},
            RawBytes.of(new byte[]{(byte) 0xFE}).bytes);
    Assert.assertArrayEquals(new byte[]{(byte) 0xFF, 0x01},
            RawBytes.of(new byte[]{(byte) 0xFF, 0x01}).bytes);
    Assert.assertArrayEquals(new byte[]{(byte) 0xFD},
            RawBytes.of(new byte[]{(byte) 0xFD}).bytes);
    Assert.assertArrayEquals(new byte[]{'@'},
            RawBytes.of(new byte[]{'@'}).bytes);
    Assert.assertArrayEquals("中".getBytes(StandardCharsets.UTF_8),
            RawBytes.of("中").bytes);
  }

  @Test
  public void testDoesNotCopyArray() {
    byte[] array = {1, 2, 3};
    RawBytes raw = RawBytes.of(array);

    Assert.assertSame(array, raw.bytes);
  }
}
