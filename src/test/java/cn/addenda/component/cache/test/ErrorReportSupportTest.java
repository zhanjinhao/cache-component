package cn.addenda.component.cache.test;

import cn.addenda.component.cache.ErrorReportSupport;
import org.junit.Assert;
import org.junit.Test;

/**
 * 钉住异常/日志输出的统一截断规则。
 *
 * @author addenda
 */
public class ErrorReportSupportTest {

  @Test
  public void testShortTextUnchanged() {
    Assert.assertEquals("abc", ErrorReportSupport.abbreviate("abc"));
    Assert.assertNull(ErrorReportSupport.abbreviate(null));
  }

  @Test
  public void testMaxLengthTextUnchanged() {
    String text = repeat('x', ErrorReportSupport.MAX_DISPLAY_LENGTH);

    Assert.assertSame(text, ErrorReportSupport.abbreviate(text));
  }

  @Test
  public void testLongTextKeepsHeadAndTail() {
    String result = ErrorReportSupport.abbreviate(repeat('x', 1000));

    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, result.length());
    Assert.assertTrue(result.contains("..."));
    Assert.assertTrue(result.endsWith(repeat('x', ErrorReportSupport.DISPLAY_TAIL_LENGTH)));
  }

  @Test
  public void testDisplayByteArrayAsHex() {
    Assert.assertEquals("[0x010x020x03]",
            ErrorReportSupport.display(new byte[]{1, 2, 3}));
  }

  @Test
  public void testDisplayKeepsAtMost128Characters() {
    String exactly128 = repeat('a', ErrorReportSupport.MAX_DISPLAY_LENGTH);
    Assert.assertEquals("恰好 128 个字符不截断", exactly128,
            ErrorReportSupport.display(exactly128));

    String length129 = repeat('a', 126) + "XYZ";
    String displayed = ErrorReportSupport.display(length129);
    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, displayed.length());
    Assert.assertEquals(repeat('a', 122) + "..." + "XYZ", displayed);
  }

  @Test
  public void testDisplayOtherValuesAsString() {
    Assert.assertEquals("abc", ErrorReportSupport.display("abc"));
    Assert.assertEquals("42", ErrorReportSupport.display(42));
    Assert.assertEquals("null", ErrorReportSupport.display(null));
  }

  @Test
  public void testDisplayTruncatesLongByteArray() {
    byte[] bytes = new byte[100];

    String displayed = ErrorReportSupport.display(bytes);
    String wireHex = ErrorReportSupport.wireHex(bytes, 0, bytes.length);
    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, wireHex.length());
    Assert.assertEquals(wireHex, displayed);
  }

  @Test
  public void testWireHex() {
    Assert.assertEquals("null", ErrorReportSupport.wireHex(null, 0, 0));
    Assert.assertEquals("[]", ErrorReportSupport.wireHex(new byte[0], 0, 0));
    Assert.assertEquals("[0x000x01]",
            ErrorReportSupport.wireHex(new byte[]{0, 1}, 0, 2));
    Assert.assertEquals("[0x010x02]",
            ErrorReportSupport.wireHex(new byte[]{0, 1, 2, 3}, 1, 2));
  }

  @Test
  public void testWireHexInvalidRangeDoesNotThrow() {
    byte[] bytes = new byte[]{0, 1, 2, 3};

    Assert.assertEquals("[invalid range offset=-1 length=2 bytesLength=4]",
            ErrorReportSupport.wireHex(bytes, -1, 2));
    Assert.assertEquals("[invalid range offset=3 length=2 bytesLength=4]",
            ErrorReportSupport.wireHex(bytes, 3, 2));
    Assert.assertEquals("[invalid range offset=0 length=5 bytesLength=4]",
            ErrorReportSupport.wireHex(bytes, 0, 5));
    Assert.assertEquals("[invalid range offset=2147483647 length=1 bytesLength=4]",
            ErrorReportSupport.wireHex(bytes, Integer.MAX_VALUE, 1));
    Assert.assertEquals("[invalid range offset=1 length=2147483647 bytesLength=4]",
            ErrorReportSupport.wireHex(bytes, 1, Integer.MAX_VALUE));
  }

  @Test
  public void testWireHexTruncatesWithoutFormattingWholeRange() {
    byte[] bytes = new byte[40];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }

    String displayed = ErrorReportSupport.wireHex(bytes, 0, bytes.length);
    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, displayed.length());
    Assert.assertTrue(displayed.contains("..."));
    Assert.assertTrue(displayed.startsWith("[0x000x01"));
    Assert.assertTrue(displayed.endsWith("27]"));
  }

  @Test
  public void testWireHexBoundaryAroundMaxDisplayLength() {
    byte[] bytes = new byte[33];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }

    // 31 字节：完整展示，长度 126，不截断。
    String length31 = ErrorReportSupport.wireHex(bytes, 0, 31);
    Assert.assertEquals(126, length31.length());
    Assert.assertFalse(length31.contains("..."));
    Assert.assertEquals(
            "[0x000x010x020x030x040x050x060x070x080x09"
                    + "0x0a0x0b0x0c0x0d0x0e0x0f0x100x110x120x13"
                    + "0x140x150x160x170x180x190x1a0x1b0x1c0x1d0x1e]",
            length31);

    // 32 字节：完整长度 130，截断为 128。
    String length32 = ErrorReportSupport.wireHex(bytes, 0, 32);
    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, length32.length());
    Assert.assertEquals(
            "[0x000x010x020x030x040x050x060x070x080x09"
                    + "0x0a0x0b0x0c0x0d0x0e0x0f0x100x110x120x13"
                    + "0x140x150x160x170x180x190x1a0x1b0x1c0x1d0...1f]",
            length32);

    // 33 字节：完整长度 134，截断为 128。
    String length33 = ErrorReportSupport.wireHex(bytes, 0, 33);
    Assert.assertEquals(ErrorReportSupport.MAX_DISPLAY_LENGTH, length33.length());
    Assert.assertEquals(
            "[0x000x010x020x030x040x050x060x070x080x09"
                    + "0x0a0x0b0x0c0x0d0x0e0x0f0x100x110x120x13"
                    + "0x140x150x160x170x180x190x1a0x1b0x1c0x1d0...20]",
            length33);
  }

  private static String repeat(char c, int count) {
    StringBuilder builder = new StringBuilder(count);
    for (int i = 0; i < count; i++) {
      builder.append(c);
    }
    return builder.toString();
  }
}
