package cn.addenda.component.cache;

import cn.addenda.component.base.pojo.Ternary;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * <b>仅供测试</b>：把包级可见的 {@link BatchValidateSupport} 暴露给 {@code cache.test.*}。
 *
 * @author addenda
 */
public final class TestBatchValidateSupportAccess {

  private TestBatchValidateSupportAccess() {
  }

  public static <K, V> LinkedHashMap<K, V> validateMap(Map<? extends K, ? extends V> map) {
    return BatchValidateSupport.validateMap(map);
  }

  public static <K, V> LinkedHashMap<K, Ternary<V, TimeUnit, Long>> validateTtlMap(
          Map<? extends K, ? extends Ternary<V, TimeUnit, Long>> map) {
    return BatchValidateSupport.validateTtlMap(map);
  }

}
