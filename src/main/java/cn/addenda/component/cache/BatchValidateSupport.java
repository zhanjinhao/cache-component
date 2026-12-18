package cn.addenda.component.cache;

import cn.addenda.component.base.pojo.Ternary;
import cn.addenda.component.base.string.Slf4jUtils;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 批量方法入参的统一校验与整理：校验 null、复制成有序结构。
 *
 * @author addenda
 */
final class BatchValidateSupport {

  private BatchValidateSupport() {
  }

  /**
   * 批量写入入参的统一处理：校验 map 与全部 key，并复制成有序 map。
   * <p>
   * 先校验、后写入：任何一个 null key 都在第一次写之前抛出，避免留下半批数据。
   *
   * @param map key → value
   * @param <K> key 类型
   * @param <V> value 类型
   * @return 保持入参顺序的副本（允许 null value）
   * @throws CacheIllegalArgumentException map 为 null，或任一 key 为 null 时
   */
  static <K, V> LinkedHashMap<K, V> validateMap(Map<? extends K, ? extends V> map) {
    if (map == null) {
      throw new CacheIllegalArgumentException("map must not be null");
    }
    LinkedHashMap<K, V> copy = new LinkedHashMap<>(Math.max(16, map.size() * 2));
    for (Map.Entry<? extends K, ? extends V> entry : map.entrySet()) {
      KeyValidateSupport.validateKey(entry.getKey());
      copy.put(entry.getKey(), entry.getValue());
    }
    return copy;
  }

  /**
   * 校验并复制 per-key TTL 入参：三元组、单位、时长都不允许为 null。
   * <p>
   * 校验发生在写入任何数据之前；redis 实现也复用它，避免两份校验口径。
   */
  static <K, V> LinkedHashMap<K, Ternary<V, TimeUnit, Long>> validateTtlMap(
          Map<? extends K, ? extends Ternary<V, TimeUnit, Long>> map) {
    LinkedHashMap<K, Ternary<V, TimeUnit, Long>> checked = validateMap(map);
    for (Map.Entry<K, Ternary<V, TimeUnit, Long>> entry : checked.entrySet()) {
      Ternary<V, TimeUnit, Long> spec = entry.getValue();
      if (spec == null) {
        throw new CacheIllegalArgumentException(Slf4jUtils.format(
                "TTL spec must not be null for key [{}].", entry.getKey()));
      }
      if (spec.getF2() == null) {
        throw new CacheIllegalArgumentException(Slf4jUtils.format(
                "timeunit must not be null for key [{}].", entry.getKey()));
      }
      if (spec.getF3() == null) {
        throw new CacheIllegalArgumentException(Slf4jUtils.format(
                "timeout must not be null for key [{}].", entry.getKey()));
      }
    }
    return checked;
  }

}
