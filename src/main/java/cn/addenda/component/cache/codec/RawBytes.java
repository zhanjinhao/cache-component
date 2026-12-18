package cn.addenda.component.cache.codec;

import cn.addenda.component.cache.CacheIllegalArgumentException;

import java.nio.charset.StandardCharsets;

/**
 * Lua 参数传递使用的原样字节。
 * <p>
 * 不进入 ValueCodec 的前缀编码；客户端 codec 直接写出。
 * <p>
 * 只用于 Lua 参数传递，不要用 RawBytes 写入会被 ValueCodec 读回的业务 value。
 * KVCache 的写入口（含批量写）会在校验前显式拒绝 RawBytes，不依赖具体 codec 的
 * {@link ValueCodec#validate(Object)}，避免是否放行随 identity / 原生 codec 变化。
 * 本类不对字节内容做任何 DefaultValueCodec 前缀隔离。
 * <p>
 * 约束：
 * <ul>
 *   <li>不接受 null；</li>
 *   <li>不做防御性复制，调用方不得在创建后修改传入的数组。</li>
 * </ul>
 *
 * @author addenda
 */
public final class RawBytes {

  /**
   * 原始字节内容；调用方不得在创建 RawBytes 后修改该数组。
   * <p>
   * 本类不做防御性复制。
   */
  public final byte[] bytes;

  /**
   * 用原始字节创建 Lua 参数。
   */
  private RawBytes(byte[] bytes) {
    if (bytes == null) {
      throw new CacheIllegalArgumentException("RawBytes bytes must not be null!");
    }
    this.bytes = bytes;
  }

  /**
   * 包装 Lua 参数原始字节；bytes 不能为 null。
   */
  public static RawBytes of(byte[] bytes) {
    return new RawBytes(bytes);
  }

  /**
   * 把文本按 UTF-8 编码后包装为 Lua 参数原始字节；value 不能为 null。
   */
  public static RawBytes of(String value) {
    if (value == null) {
      throw new CacheIllegalArgumentException("RawBytes value must not be null!");
    }
    return new RawBytes(value.getBytes(StandardCharsets.UTF_8));
  }
}
