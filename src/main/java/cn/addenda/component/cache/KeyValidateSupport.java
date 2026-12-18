package cn.addenda.component.cache;

import java.util.Collection;

/**
 * key 的统一校验入口。
 *
 * @author addenda
 */
public final class KeyValidateSupport {

  private KeyValidateSupport() {
  }

  /**
   * key 不允许为 null 时的统一校验。各实现应直接调用，不要各自复制一份。
   * <p>
   * key 与 value 的处理不同：value 为 null 有确定含义（"没有值"，见
   * {@link KVCache#set(Object, Object)}），key 为 null 则是调用方错误 —— null key 标识不了
   * 一条缓存，各底层存储的处理也不一致。
   *
   * @param k key
   * @throws CacheIllegalArgumentException k 为 null 时
   */
  public static void validateKey(Object k) {
    if (k == null) {
      throw new CacheIllegalArgumentException("key must not be null");
    }
  }

  /**
   * 校验 key 集合：集合本身不允许为 null，且每个元素都不允许为 null。
   * <p>
   * 只负责校验，不做去重或复制。
   *
   * @param keys key 集合
   * @throws CacheIllegalArgumentException keys 为 null，或任一元素为 null 时
   */
  public static void validateKeys(Collection<?> keys) {
    if (keys == null) {
      throw new CacheIllegalArgumentException("keys must not be null");
    }
    for (Object key : keys) {
      validateKey(key);
    }
  }

}
