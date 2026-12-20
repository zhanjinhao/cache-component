package cn.addenda.component.cache.codec.scalar.external;

import cn.addenda.component.cache.codec.CacheCodecException;
import cn.addenda.component.cache.codec.ScalarValueSupport;

import java.util.function.Function;

/**
 * ScalarExternalType / ScalarExternalArrayType 实现的公共工具基类。
 * <p>
 * 承载与具体类型无关的文本解析、转义和错误转换工具；类型注册由
 * ScalarExternalTypeRegistry 完成。
 */
public abstract class ScalarExternalTypeSupport extends ScalarValueSupport {

  /**
   * 把文本解析为 boolean；文本只能是 "true" 或 "false"。
   */
  protected boolean parseBoolean(String text) {
    requireText(text, "invalid boolean");
    if ("true".equals(text)) {
      return true;
    }
    if ("false".equals(text)) {
      return false;
    }
    throw corrupted(text, "invalid boolean");
  }

  /**
   * 把文本解析为 byte；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected byte parseByte(String text) {
    requireText(text, "invalid byte");
    try {
      return Byte.parseByte(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid byte");
    }
  }

  /**
   * 把文本解析为 short；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected short parseShort(String text) {
    requireText(text, "invalid short");
    try {
      return Short.parseShort(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid short");
    }
  }

  /**
   * 把文本解析为 int；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected int parseInt(String text) {
    requireText(text, "invalid int");
    try {
      return Integer.parseInt(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid int");
    }
  }

  /**
   * 把文本解析为 long；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected long parseLong(String text) {
    requireText(text, "invalid long");
    try {
      return Long.parseLong(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid long");
    }
  }

  /**
   * 把文本解析为 float；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected float parseFloat(String text) {
    requireText(text, "invalid float");
    try {
      return Float.parseFloat(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid float");
    }
  }

  /**
   * 把文本解析为 double；非法数字抛 {@link cn.addenda.component.cache.codec.CacheCodecException}。
   */
  protected double parseDouble(String text) {
    requireText(text, "invalid double");
    try {
      return Double.parseDouble(text);
    } catch (NumberFormatException e) {
      throw corrupted(text, "invalid double");
    }
  }

  /**
   * 用统一的损坏文本异常包装任意解析器。
   * <p>
   * 日期、数值、UUID 等标准库解析器通常抛 {@link NumberFormatException} /
   * {@link java.time.DateTimeException}；这里统一转换为
   * {@link cn.addenda.component.cache.codec.CacheCodecException}，并保留原始 cause。
   * 解析器已经抛出 {@code CacheCodecException} 时直接透传，避免重复包装。
   */
  protected <T> T parseWithCorrupted(String text, String reason, Function<String, T> parser) {
    if (text == null) {
      return null;
    }
    try {
      return parser.apply(text);
    } catch (CacheCodecException e) {
      throw e;
    } catch (RuntimeException e) {
      throw corrupted(text, reason, e);
    }
  }

  /**
   * 把单个 char 转换为 payload 文本。
   * <p>
   * 孤立 surrogate 不做转义；后续 UTF-8 编码会把它替换成 {@code ?}。
   */
  protected String escapeCharacter(char value) {
    return escape(String.valueOf(value));
  }

  /**
   * 把文本解析为单个 UTF-16 字符；文本先执行反转义，长度必须为 1。
   */
  protected Character parseCharacter(String text) {
    requireText(text, "character must contain exactly one UTF-16 code unit");
    String character = unescape(text);
    if (character.length() != 1) {
      throw corrupted(text, "character must contain exactly one UTF-16 code unit");
    }
    return character.charAt(0);
  }

  /**
   * 校验 payload 文本非 null；null 统一转换为对应解析方法的损坏异常。
   */
  private void requireText(String text, String reason) {
    if (text == null) {
      throw corrupted(null, reason);
    }
  }
}
