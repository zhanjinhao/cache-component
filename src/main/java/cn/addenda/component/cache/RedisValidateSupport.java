package cn.addenda.component.cache;

import cn.addenda.component.base.pojo.Binary;
import cn.addenda.component.base.pojo.Ternary;
import cn.addenda.component.base.string.Slf4jUtils;
import cn.addenda.component.cache.codec.RawBytes;
import cn.addenda.component.cache.codec.ValueCodec;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Redis KVCache 的 key / value / 批量校验总入口。
 * <p>
 * 批量写/删/读方法的返回值 {@link Binary} 的 f1 表示是否继续调用 Redis；f2 为校验、去重或复制后的
 * 数据结构。cluster 的 key slot 校验由调用方通过 {@code sameSlotValidator} 注入，避免把客户端的
 * NameMapper / cluster 判定耦合到公共校验里。
 *
 * @author addenda
 */
final class RedisValidateSupport {

  private RedisValidateSupport() {
  }

  /**
   * 校验普通批量写 map；f1 为是否继续调用 Redis，f2 为校验并复制后的 map。
   */
  static <V> Binary<Boolean, LinkedHashMap<String, V>> validateMap(
          Map<? extends String, ? extends V> map,
          ValueCodec valueCodec,
          Consumer<Collection<String>> sameSlotValidator) {
    LinkedHashMap<String, V> checked = BatchValidateSupport.validateMap(map);
    RedisKeyValidateSupport.validateRedisKeys(checked.keySet());
    if (checked.isEmpty()) {
      return Binary.of(false, checked);
    }
    RedisValueValidateSupport.validateValues(checked, valueCodec);
    sameSlotValidator.accept(checked.keySet());
    return Binary.of(true, checked);
  }

  /**
   * 校验 per-key TTL 批量写 map；f1 为是否继续调用 Redis，f2 为校验并复制后的 map。
   */
  static <V> Binary<Boolean, LinkedHashMap<String, Ternary<V, TimeUnit, Long>>> validateTtlMap(
          Map<? extends String, ? extends Ternary<V, TimeUnit, Long>> map,
          ValueCodec valueCodec,
          Consumer<Collection<String>> sameSlotValidator) {
    LinkedHashMap<String, Ternary<V, TimeUnit, Long>> checked = BatchValidateSupport.validateTtlMap(map);
    RedisKeyValidateSupport.validateRedisKeys(checked.keySet());
    if (checked.isEmpty()) {
      return Binary.of(false, checked);
    }
    RedisValueValidateSupport.validateTtlValues(checked, valueCodec);
    sameSlotValidator.accept(checked.keySet());
    return Binary.of(true, checked);
  }

  /**
   * 校验允许跨 slot 的批量 key 操作；f1 为是否继续调用 Redis，f2 为去重后的 key 集合。
   */
  static Binary<Boolean, LinkedHashSet<String>> validateKeys(Collection<? extends String> keys) {
    KeyValidateSupport.validateKeys(keys);
    if (keys.isEmpty()) {
      return Binary.of(false, new LinkedHashSet<>());
    }
    LinkedHashSet<String> distinct = BatchSupport.distinctKeys(keys);
    RedisKeyValidateSupport.validateRedisKeys(distinct);
    return Binary.of(true, distinct);
  }

  /**
   * 校验需要同 slot 的批量 key 操作；f1 为是否继续调用 Redis，f2 为去重后的 key 集合。
   */
  static Binary<Boolean, LinkedHashSet<String>> validateKeysWithSameSlot(
          Collection<? extends String> keys,
          Consumer<Collection<String>> sameSlotValidator) {
    KeyValidateSupport.validateKeys(keys);
    if (keys.isEmpty()) {
      return Binary.of(false, new LinkedHashSet<>());
    }
    LinkedHashSet<String> distinct = BatchSupport.distinctKeys(keys);
    RedisKeyValidateSupport.validateRedisKeys(distinct);
    sameSlotValidator.accept(distinct);
    return Binary.of(true, distinct);
  }

  /**
   * Redis KVCache 的 key 约束统一入口：非 null 校验、ASCII 校验与 cluster hash slot 校验。
   */
  static final class RedisKeyValidateSupport {

    private RedisKeyValidateSupport() {
    }

    /**
     * Redis 实现的 key 限制：非 null，且只允许 ASCII 字符。
     * <p>
     * null key 按 {@link KVCache} 的契约抛 {@link CacheIllegalArgumentException}；包含非 ASCII
     * 字符的 key 不属于 Redis 实现支持的参数，抛 {@link CacheUnsupportedOperationException}。
     */
    static void validateRedisKey(String key) {
      KeyValidateSupport.validateKey(key);
      for (int i = 0; i < key.length(); i++) {
        if (key.charAt(i) > 0x7F) {
          throw new CacheUnsupportedOperationException(Slf4jUtils.format(
                  "The Redis KVCache only support ASCII keys, but got [{}].",
                  ErrorReportSupport.display(key)));
        }
      }
    }

    static void validateRedisKeys(Collection<String> keys) {
      for (String key : keys) {
        validateRedisKey(key);
      }
    }

    /**
     * cluster 批量方法的入口校验：所有 key 必须落在同一个 hash slot。
     * <p>
     * slot 由<b>编码后的 key 字节</b>决定。组件的 K 固定为 String，四个客户端发出的 key
     * 都是 UTF-8：
     * <ul>
     *   <li>lettuce：连接 codec 的 key 侧固定 UTF-8；</li>
     *   <li>spring-data-redis：{@code StringRedisSerializer(UTF_8)}；</li>
     *   <li>redisson：UTF-8 的 {@code StringCodec}，且调用方已先应用 NameMapper。</li>
     * </ul>
     * 因此统一用 UTF-8 key 计算 slot，与调用方无关。
     *
     * @param keys 已去重的 key
     * @throws CacheUnsupportedOperationException 跨 slot 时
     */
    static void assertSameSlot(Collection<String> keys) {
      if (keys.isEmpty()) {
        return;
      }
      Set<Integer> slots = new HashSet<>();
      for (String key : keys) {
        slots.add(slot(key));
      }
      if (slots.size() > 1) {
        throw new CacheUnsupportedOperationException(Slf4jUtils.format(
                "Atomic multi-key operation requires all keys in one Redis Cluster hash slot,"
                        + " but the request spans {} slots. Add a hash tag (e.g. {user:1}) so that"
                        + " the keys hash to the same slot.", slots.size()));
      }
    }

    /**
     * Redis Cluster slot 计算：取 hash tag（首个 '{' 到其后首个非空 '}' 之间的内容）计算
     * CRC16-CCITT（多项式 0x1021，初值 0）后对 16384 取模。
     */
    static int slot(String key) {
      String hashTag = hashTag(key);
      return crc16(hashTag.getBytes(StandardCharsets.UTF_8)) & 0x3FFF;
    }

    private static String hashTag(String key) {
      int start = key.indexOf('{');
      if (start != -1) {
        int end = key.indexOf('}', start + 1);
        if (end != -1 && end > start + 1) {
          return key.substring(start + 1, end);
        }
      }
      return key;
    }

    private static int crc16(byte[] bytes) {
      int crc = 0;
      for (byte b : bytes) {
        crc ^= (b & 0xFF) << 8;
        for (int i = 0; i < 8; i++) {
          if ((crc & 0x8000) != 0) {
            crc = (crc << 1) ^ 0x1021;
          } else {
            crc <<= 1;
          }
          crc &= 0xFFFF;
        }
      }
      return crc;
    }

  }

  /**
   * 业务 value 写入的统一校验入口：拒绝仅用于 Lua 参数传递的 {@link RawBytes}，
   * 再委托给 {@link ValueCodec#validate(Object)}。
   */
  static final class RedisValueValidateSupport {

    private RedisValueValidateSupport() {
    }

    /**
     * 业务 value 的统一校验入口：先拒绝仅用于 Lua 参数传递的 {@link RawBytes}，再委托给
     * {@link ValueCodec#validate(Object)}。
     * <p>
     * 适配器为了透传 Lua 控制参数会绕过 {@link ValueCodec} 直接写出 RawBytes 原始字节；
     * 业务 value 写入不能沿用这条通道，否则是否放行会随 identity / 原生 codec 变化，且写入后
     * 通常无法被 ValueCodec 读回。因此这里在进入 codec 之前统一拒绝，不依赖具体 codec 的 validate。
     */
    static void validateBusinessValue(Object value, ValueCodec valueCodec) {
      if (value instanceof RawBytes) {
        throw new CacheUnsupportedOperationException(
                "RawBytes is only for Lua arguments and cannot be used as a cache value!");
      }
      valueCodec.validate(value);
    }

    static void validateValues(Map<String, ?> map, ValueCodec valueCodec) {
      for (Object value : map.values()) {
        validateBusinessValue(value, valueCodec);
      }
    }

    static <V> void validateTtlValues(Map<String, Ternary<V, TimeUnit, Long>> map,
                                      ValueCodec valueCodec) {
      for (Ternary<V, TimeUnit, Long> spec : map.values()) {
        validateBusinessValue(spec.getF1(), valueCodec);
      }
    }

  }

}
