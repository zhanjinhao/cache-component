package cn.addenda.component.cache;

import cn.addenda.component.base.pojo.Binary;
import cn.addenda.component.base.pojo.Ternary;
import cn.addenda.component.cache.RedisValidateSupport.RedisKeyValidateSupport;
import cn.addenda.component.cache.RedisValidateSupport.RedisValueValidateSupport;
import cn.addenda.component.cache.codec.ValueCodec;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * <b>仅供测试</b>：把包级可见的 {@link RedisValidateSupport} 及其内部类
 * {@link RedisKeyValidateSupport}、{@link RedisValueValidateSupport} 暴露给 {@code cache.test.*}。
 * <p>
 * 与 {@link TestRedisCallAccess} 同一个套路：测试在 {@code cn.addenda.component.cache.test.*}
 * 包，够不到包级成员，这里只做转发、不做包装。
 *
 * @author addenda
 */
public final class TestRedisValidateSupportAccess {

  private TestRedisValidateSupportAccess() {
  }

  public static <V> Binary<Boolean, LinkedHashMap<String, V>> validateMap(
          Map<? extends String, ? extends V> map,
          ValueCodec valueCodec,
          Consumer<Collection<String>> sameSlotValidator) {
    return RedisValidateSupport.validateMap(map, valueCodec, sameSlotValidator);
  }

  public static <V> Binary<Boolean, LinkedHashMap<String, Ternary<V, TimeUnit, Long>>> validateTtlMap(
          Map<? extends String, ? extends Ternary<V, TimeUnit, Long>> map,
          ValueCodec valueCodec,
          Consumer<Collection<String>> sameSlotValidator) {
    return RedisValidateSupport.validateTtlMap(map, valueCodec, sameSlotValidator);
  }

  public static Binary<Boolean, LinkedHashSet<String>> validateKeys(
          Collection<? extends String> keys) {
    return RedisValidateSupport.validateKeys(keys);
  }

  public static Binary<Boolean, LinkedHashSet<String>> validateKeysWithSameSlot(
          Collection<? extends String> keys,
          Consumer<Collection<String>> sameSlotValidator) {
    return RedisValidateSupport.validateKeysWithSameSlot(keys, sameSlotValidator);
  }

  public static void validateRedisKey(String key) {
    RedisKeyValidateSupport.validateRedisKey(key);
  }

  public static void validateRedisKeys(Collection<String> keys) {
    RedisKeyValidateSupport.validateRedisKeys(keys);
  }

  public static void assertSameSlot(Collection<String> keys) {
    RedisKeyValidateSupport.assertSameSlot(keys);
  }

  public static int slot(String key) {
    return RedisKeyValidateSupport.slot(key);
  }

  public static void validateBusinessValue(Object value, ValueCodec valueCodec) {
    RedisValueValidateSupport.validateBusinessValue(value, valueCodec);
  }

  public static void validateValues(Map<String, ?> map, ValueCodec valueCodec) {
    RedisValueValidateSupport.validateValues(map, valueCodec);
  }

  public static <V> void validateTtlValues(
          Map<String, Ternary<V, TimeUnit, Long>> map, ValueCodec valueCodec) {
    RedisValueValidateSupport.validateTtlValues(map, valueCodec);
  }

}
