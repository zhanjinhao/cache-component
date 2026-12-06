package cn.addenda.component.cache.codec;

import cn.addenda.component.base.string.Slf4jUtils;

/**
 * {@link ValueCodec#decode(byte[], int, int)} 的区间校验。
 * <p>
 * 统一约定：bytes 为 null 且 length 为 0 时合法，返回 null；bytes 为 null 且
 * length 非 0，或 offset/length 越界时抛 {@link CacheCodecException}。
 *
 * @author addenda
 */
final class DecodeRangeSupport {

  private DecodeRangeSupport() {
  }

  /**
   * 校验 decode 区间；合法区间直接返回，非法区间抛 {@link CacheCodecException}。
   */
  static void check(byte[] bytes, int offset, int length) {
    if (bytes == null) {
      if (length != 0) {
        throw new CacheCodecException(
                "Corrupted cache value: bytes must not be null when length > 0.");
      }
      return;
    }
    if (offset < 0 || length < 0 || offset > bytes.length
            || length > bytes.length - offset) {
      throw new CacheCodecException(Slf4jUtils.format(
              "Corrupted cache value: invalid offset [{}] / length [{}] for bytes length [{}].",
              offset, length, bytes.length));
    }
  }
}
