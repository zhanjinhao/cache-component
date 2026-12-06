package cn.addenda.component.cache;

import cn.addenda.component.base.string.StringUtils;

/**
 * 异常和日志输出中的值展示。
 * <p>
 * 错误路径可能携带任意长度的 wire、缓存值或外部输入，直接拼进异常消息会放大内存和日志。
 * 本类统一负责 {@code byte[]}、普通对象和 wire 区间的展示与截断：
 * <ul>
 *   <li>{@link #display(Object)}：{@code byte[]} 用 {@link #wireHex(byte[], int, int)}，
 *       其它用 {@code String.valueOf}；</li>
 *   <li>{@link #wireHex(byte[], int, int)}：wire 区间展示为无空格的 {@code 0xNN} 序列；</li>
 *   <li>两者都保留开头 {@value #MAX_DISPLAY_LENGTH} 个字符，超出时用省略号代替中间部分，
 *       并保留最后 {@value #DISPLAY_TAIL_LENGTH} 个字符。</li>
 * </ul>
 *
 * @author addenda
 */
public final class ErrorReportSupport {

  /**
   * 错误输出最多展示的字符数。
   */
  public static final int MAX_DISPLAY_LENGTH = 128;

  /**
   * 截断时保留的结尾字符数。
   */
  public static final int DISPLAY_TAIL_LENGTH = 3;

  private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

  private ErrorReportSupport() {
  }

  /**
   * 展示一个错误上下文中的值：{@code byte[]} 用 {@link #wireHex(byte[], int, int)}，
   * 其它用 {@link String#valueOf(Object)}。
   */
  public static String display(Object value) {
    if (value instanceof byte[]) {
      byte[] bytes = (byte[]) value;
      return wireHex(bytes, 0, bytes.length);
    }
    return abbreviate(String.valueOf(value));
  }

  /**
   * 把 wire 区间展示为 {@code [0xNN0xNN...]}，超长时按统一规则截断。
   * <p>
   * 非法区间不会抛异常，而是返回包含 offset、length 和数组长度的诊断文本，
   * 避免错误路径因为展示参数非法而再次失败。
   */
  public static String wireHex(byte[] bytes, int offset, int length) {
    if (bytes == null) {
      return "null";
    }
    if (length <= 0) {
      return "[]";
    }
    if (offset < 0 || offset > bytes.length - length) {
      return "[invalid range offset=" + offset + " length=" + length
              + " bytesLength=" + bytes.length + "]";
    }
    // 每个字节固定展示为 4 个字符，首尾各 1 个方括号。
    long displayLength = 4L * length + 2;
    if (displayLength <= MAX_DISPLAY_LENGTH) {
      StringBuilder builder = new StringBuilder((int) displayLength);
      builder.append('[');
      for (int i = 0; i < length; i++) {
        appendHex(builder, bytes[offset + i]);
      }
      return builder.append(']').toString();
    }
    // 超长 wire 只拼接前 128 个字符和最后 3 个字符，再做最终截断，
    // 避免对整个区间做 String.format。
    StringBuilder builder = new StringBuilder(
            MAX_DISPLAY_LENGTH + DISPLAY_TAIL_LENGTH);
    builder.append('[');
    for (int i = 0; i < length && builder.length() < MAX_DISPLAY_LENGTH; i++) {
      int remaining = MAX_DISPLAY_LENGTH - builder.length();
      if (remaining >= 4) {
        appendHex(builder, bytes[offset + i]);
      } else {
        appendHexPrefix(builder, bytes[offset + i], remaining);
        break;
      }
    }
    // 完整展示串固定以 "0xNN]" 结尾，最后 3 个字符就是最后两格十六进制位和 ']'。
    appendHexDigits(builder, bytes[offset + length - 1]);
    builder.append(']');
    return abbreviate(builder.toString());
  }

  /**
   * 截断错误输出文本；{@code null} 返回 {@code null}。
   */
  public static String abbreviate(String text) {
    return StringUtils.displayAtMost(text, MAX_DISPLAY_LENGTH, DISPLAY_TAIL_LENGTH);
  }

  /**
   * 追加 {@code 0xNN}。
   */
  private static void appendHex(StringBuilder builder, byte value) {
    int unsigned = value & 0xFF;
    builder.append('0').append('x')
            .append(HEX_DIGITS[unsigned >>> 4])
            .append(HEX_DIGITS[unsigned & 0x0F]);
  }

  /**
   * 追加 {@code 0xNN} 的前 {@code count} 个字符，用于精确控制前缀长度。
   */
  private static void appendHexPrefix(StringBuilder builder, byte value, int count) {
    int unsigned = value & 0xFF;
    if (count > 0) {
      builder.append('0');
    }
    if (count > 1) {
      builder.append('x');
    }
    if (count > 2) {
      builder.append(HEX_DIGITS[unsigned >>> 4]);
    }
    if (count > 3) {
      builder.append(HEX_DIGITS[unsigned & 0x0F]);
    }
  }

  /**
   * 追加两位小写十六进制数字。
   */
  private static void appendHexDigits(StringBuilder builder, byte value) {
    int unsigned = value & 0xFF;
    builder.append(HEX_DIGITS[unsigned >>> 4])
            .append(HEX_DIGITS[unsigned & 0x0F]);
  }
}
