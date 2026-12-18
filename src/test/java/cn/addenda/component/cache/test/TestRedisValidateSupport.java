package cn.addenda.component.cache.test;

import cn.addenda.component.base.pojo.Binary;
import cn.addenda.component.base.pojo.Ternary;
import cn.addenda.component.cache.CacheIllegalArgumentException;
import cn.addenda.component.cache.CacheUnsupportedOperationException;
import cn.addenda.component.cache.TestRedisValidateSupportAccess;
import cn.addenda.component.cache.codec.DefaultValueCodec;
import cn.addenda.component.cache.codec.RawBytes;
import cn.addenda.component.cache.codec.ValueCodec;
import cn.addenda.component.cache.codec.WireBytes;
import io.lettuce.core.cluster.SlotHash;
import io.lettuce.core.codec.StringCodec;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * {@code RedisValidateSupport} 及其内部类 {@code RedisKeyValidateSupport}、
 * {@code RedisValueValidateSupport} 的单元测试。
 *
 * @author addenda
 */
public class TestRedisValidateSupport {

  // ------------------------------------------------------------------
  // RedisValidateSupport：批量 map / key 校验
  // ------------------------------------------------------------------

  @Test
  public void testValidateMapReturnsFalseOnEmpty() {
    List<Collection<String>> slotCalls = new ArrayList<>();
    Binary<Boolean, LinkedHashMap<String, String>> result = TestRedisValidateSupportAccess.validateMap(
            new LinkedHashMap<>(), DefaultValueCodec.codecWithStringAsIdentity(), slotCalls::add);

    Assert.assertFalse(result.getF1());
    Assert.assertTrue(result.getF2().isEmpty());
    Assert.assertTrue("空 map 不应触发 slot 校验", slotCalls.isEmpty());
  }

  @Test
  public void testValidateMapValidatesValuesBeforeSlotAndReturnsCopy() {
    Map<String, String> source = new LinkedHashMap<>();
    source.put("b", "2");
    source.put("a", "1");
    List<Collection<String>> slotCalls = new ArrayList<>();

    Binary<Boolean, LinkedHashMap<String, String>> result = TestRedisValidateSupportAccess.validateMap(
            source, DefaultValueCodec.codecWithStringAsIdentity(), slotCalls::add);

    Assert.assertTrue(result.getF1());
    Assert.assertEquals(Arrays.asList("b", "a"), new ArrayList<>(result.getF2().keySet()));
    Assert.assertEquals(1, slotCalls.size());
    Assert.assertEquals(Arrays.asList("b", "a"), new ArrayList<>(slotCalls.get(0)));

    source.put("c", "3");
    Assert.assertFalse("f2 应是副本", result.getF2().containsKey("c"));
  }

  @Test
  public void testValidateMapRejectsRawBytesBeforeSlotValidator() {
    Map<String, Object> source = new LinkedHashMap<>();
    source.put("k", RawBytes.of("raw"));
    boolean[] slotCalled = {false};

    try {
      TestRedisValidateSupportAccess.validateMap(source,
              DefaultValueCodec.codecWithJacksonAsIdentity(), keys -> slotCalled[0] = true);
      Assert.fail("RawBytes 应被拒绝");
    } catch (CacheUnsupportedOperationException expected) {
      assertRawBytesMessage(expected);
    }
    Assert.assertFalse("value 校验失败时不应执行 slot 校验", slotCalled[0]);
  }

  @Test
  public void testValidateTtlMapReturnsFalseOnEmpty() {
    List<Collection<String>> slotCalls = new ArrayList<>();
    Binary<Boolean, LinkedHashMap<String, Ternary<String, TimeUnit, Long>>> result =
            TestRedisValidateSupportAccess.validateTtlMap(
                    new LinkedHashMap<>(), DefaultValueCodec.codecWithStringAsIdentity(), slotCalls::add);

    Assert.assertFalse(result.getF1());
    Assert.assertTrue(result.getF2().isEmpty());
    Assert.assertTrue(slotCalls.isEmpty());
  }

  @Test
  public void testValidateTtlMapValidatesAndReturnsCopy() {
    Map<String, Ternary<String, TimeUnit, Long>> source = new LinkedHashMap<>();
    source.put("k", Ternary.of("v", TimeUnit.SECONDS, 1L));
    List<Collection<String>> slotCalls = new ArrayList<>();

    Binary<Boolean, LinkedHashMap<String, Ternary<String, TimeUnit, Long>>> result =
            TestRedisValidateSupportAccess.validateTtlMap(
                    source, DefaultValueCodec.codecWithStringAsIdentity(), slotCalls::add);

    Assert.assertTrue(result.getF1());
    Assert.assertEquals("v", result.getF2().get("k").getF1());
    Assert.assertEquals(Collections.singletonList("k"), new ArrayList<>(slotCalls.get(0)));
  }

  @Test
  public void testValidateKeysReturnsFalseOnEmpty() {
    Binary<Boolean, LinkedHashSet<String>> result =
            TestRedisValidateSupportAccess.validateKeys(Collections.emptyList());
    Assert.assertFalse(result.getF1());
    Assert.assertTrue(result.getF2().isEmpty());
  }

  @Test
  public void testValidateKeysDeduplicatesPreservingOrder() {
    Binary<Boolean, LinkedHashSet<String>> result =
            TestRedisValidateSupportAccess.validateKeys(Arrays.asList("b", "a", "b"));
    Assert.assertTrue(result.getF1());
    Assert.assertEquals(Arrays.asList("b", "a"), new ArrayList<>(result.getF2()));
  }

  @Test
  public void testValidateKeysRejectsNullElement() {
    CacheAssertions.assertRejected("validateKeys 含 null",
            () -> TestRedisValidateSupportAccess.validateKeys(Arrays.asList("a", null)));
  }

  @Test
  public void testValidateKeysRejectsNonAscii() {
    CacheAssertions.assertNotSupported("validateKeys 含非 ASCII",
            () -> TestRedisValidateSupportAccess.validateKeys(Arrays.asList("a", "中文")));
  }

  @Test
  public void testValidateKeysWithSameSlot() {
    List<Collection<String>> slotCalls = new ArrayList<>();
    Binary<Boolean, LinkedHashSet<String>> result =
            TestRedisValidateSupportAccess.validateKeysWithSameSlot(
                    Arrays.asList("b", "a", "b"), slotCalls::add);
    Assert.assertTrue(result.getF1());
    Assert.assertEquals(Arrays.asList("b", "a"), new ArrayList<>(result.getF2()));
    Assert.assertEquals(1, slotCalls.size());
    Assert.assertEquals(Arrays.asList("b", "a"), new ArrayList<>(slotCalls.get(0)));

    List<Collection<String>> emptySlotCalls = new ArrayList<>();
    Binary<Boolean, LinkedHashSet<String>> empty =
            TestRedisValidateSupportAccess.validateKeysWithSameSlot(
                    Collections.emptyList(), emptySlotCalls::add);
    Assert.assertFalse(empty.getF1());
    Assert.assertTrue(empty.getF2().isEmpty());
    Assert.assertTrue(emptySlotCalls.isEmpty());
  }

  // ------------------------------------------------------------------
  // RedisKeyValidateSupport：非 null、ASCII、slot
  // ------------------------------------------------------------------

  @Test
  public void testValidateRedisKeyAndKeys() {
    TestRedisValidateSupportAccess.validateRedisKey("ascii:key");
    TestRedisValidateSupportAccess.validateRedisKeys(Arrays.asList("a", "b"));

    try {
      TestRedisValidateSupportAccess.validateRedisKey(null);
      Assert.fail("null key 应抛 CacheIllegalArgumentException");
    } catch (CacheIllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("key must not be null"));
    }
    CacheAssertions.assertNotSupported("validateRedisKey 非 ASCII",
            () -> TestRedisValidateSupportAccess.validateRedisKey("中文"));
    CacheAssertions.assertNotSupported("validateRedisKeys 含非 ASCII",
            () -> TestRedisValidateSupportAccess.validateRedisKeys(Arrays.asList("a", "中文")));
  }

  @Test
  public void testSlotValueConsistentWithLettuce() {
    for (String key : sampleKeys()) {
      assertSlotEqualsLettuce(key);
    }
    for (String key : hashTagKeys()) {
      assertSlotEqualsLettuce(key);
    }
  }

  private static void assertSlotEqualsLettuce(String key) {
    // SlotHash.getSlot(String) 使用平台默认字符集；这里与生产一致，按 UTF-8 字节调用 Lettuce API。
    int lettuceSlot = SlotHash.getSlot(key.getBytes(StandardCharsets.UTF_8));
    Assert.assertEquals("key [" + key + "] slot 应与 Lettuce SlotHash.getSlot(byte[]) 一致",
            lettuceSlot, TestRedisValidateSupportAccess.slot(key));
  }

  @Test
  public void testPairwiseSameSlotConsistentWithLettuce() {
    List<String> keys = new ArrayList<>(sampleKeys());
    keys.addAll(hashTagKeys());
    for (int i = 0; i < keys.size(); i++) {
      for (int j = i + 1; j < keys.size(); j++) {
        List<String> pair = Arrays.asList(keys.get(i), keys.get(j));
        assertMatchesLettuce(pair);
      }
    }
  }

  @Test
  public void testMultiKeyConsistentWithLettuce() {
    List<String> keys = sampleKeys();
    Set<Integer> slots = new HashSet<>();
    List<String> reps = new ArrayList<>();
    for (String key : keys) {
      int slot = SlotHash.getSlot(key.getBytes(StandardCharsets.UTF_8));
      if (slots.add(slot)) {
        reps.add(key);
      }
    }
    Assert.assertTrue("样本 key 应覆盖至少 500 个 slot，实际 " + reps.size(),
            reps.size() >= 500);

    List<String> sameSlot = Arrays.asList("{user}:a", "{user}:b", "{user}:c");
    assertMatchesLettuce(sameSlot);
    assertMatchesLettuce(reps.subList(0, Math.min(10, reps.size())));

    List<String> crossSlot = reps.subList(0, 3);
    assertMatchesLettuce(crossSlot);
    try {
      TestRedisValidateSupportAccess.assertSameSlot(crossSlot);
      Assert.fail("跨 slot 应被拒绝");
    } catch (CacheUnsupportedOperationException expected) {
      Assert.assertTrue(expected.getMessage().contains("spans 3 slots"));
    }
  }

  @Test
  public void testEmptyAndSingleKeyAccepted() {
    TestRedisValidateSupportAccess.assertSameSlot(Collections.emptyList());
    TestRedisValidateSupportAccess.assertSameSlot(Collections.singletonList("any-key"));
  }

  private static void assertMatchesLettuce(List<String> keys) {
    boolean expectedSame =
            SlotHash.partition(StringCodec.UTF8, keys).size() <= 1;
    try {
      TestRedisValidateSupportAccess.assertSameSlot(keys);
      Assert.assertTrue("Lettuce 认为跨 slot，但 assertSameSlot 放行了: " + keys, expectedSame);
    } catch (CacheUnsupportedOperationException expected) {
      Assert.assertFalse("Lettuce 认为同 slot，但 assertSameSlot 拒绝了: " + keys, expectedSame);
      Assert.assertTrue(expected.getMessage().contains("hash slot"));
    }
  }

  private static List<String> hashTagKeys() {
    return Arrays.asList(
            "", "{", "}", "}{", "{}", "}{a}", "{a", "a}",
            "{user}:a", "{user}:b", "user:a", "user:b",
            "{}foo", "{}bar", "foo{bar", "foo{bar}baz",
            "{{a}}", "{a{b}}:x", "a{b}c{d}", "a{}b{tag}c",
            "{a}{b}", "{b}{a}", "prefix{tag}:suffix", "prefix{}:tag",
            "{中文}:1", "{中文}:2", "{😀}:1", "{😀}:2",
            "{a b}:1", "{a:b}:1", "}{a}{b}");
  }

  private static List<String> sampleKeys() {
    List<String> keys = new ArrayList<>(Arrays.asList(
            "a", "b", "foo", "bar", "user:1", "user:2",
            "{user}:1", "{user}:2", "{user}:name", "{user}:id",
            "prefix{tag}:a", "prefix{tag}:b",
            "{}foo", "{}bar", "foo{bar", "foo{bar}baz",
            "{a}{b}", "{b}{a}", "123456789", "abc", "ABC",
            "中:1", "{中文}:1", "{中文}:2",
            "标签{中😀文}:x", "emoji:😀", "{😀}:key", "{𠮷}:key",
            "{が}:key", "a{βγ}:b",
            "\0", "\n", "\r", "\t", "\u001F", "a\0b",
            "prefix" + repeat('a', 4096),
            "{" + repeat('b', 1024) + "}:long-tag"));
    for (int c = 0; c < 128; c++) {
      keys.add("ascii:" + (char) c);
      keys.add("{" + (char) c + "}:x");
    }
    for (int i = 0; i < 1000; i++) {
      keys.add("generated:key:" + i);
    }
    for (int i = 0; i < 200; i++) {
      keys.add("generated:{" + (i % 17) + "}:key:" + i);
    }
    return keys;
  }

  private static String repeat(char c, int count) {
    char[] chars = new char[count];
    Arrays.fill(chars, c);
    return new String(chars);
  }

  // ------------------------------------------------------------------
  // RedisValueValidateSupport：RawBytes 与 ValueCodec.validate
  // ------------------------------------------------------------------

  private static final ValueCodec NOOP_CODEC = new ValueCodec() {

    @Override
    public WireBytes encode(Object value) {
      throw new AssertionError("unexpected encode");
    }

    @Override
    public Object decode(byte[] bytes) {
      throw new AssertionError("unexpected decode");
    }

    @Override
    public Object decode(byte[] bytes, int offset, int length) {
      throw new AssertionError("unexpected decode");
    }

    @Override
    public void validate(Object value) {
      // no-op，与原生 codec 一致
    }
  };

  @Test
  public void testRawBytesRejectedByStringIdentity() {
    assertRawBytesRejected(DefaultValueCodec.codecWithStringAsIdentity(), RawBytes.of("raw"));
  }

  @Test
  public void testRawBytesRejectedByJacksonIdentityEvenForValidJsonPayload() {
    assertRawBytesRejected(DefaultValueCodec.codecWithJacksonAsIdentity(),
            RawBytes.of("{\"a\":1}"));
  }

  @Test
  public void testRawBytesRejectedByNoopCodec() {
    assertRawBytesRejected(NOOP_CODEC, RawBytes.of(new byte[]{1, 2, 3}));
  }

  @Test
  public void testRawBytesRejectedBeforeUnderlyingValueCodecValidate() {
    ValueCodec failingCodec = new ValueCodec() {

      @Override
      public WireBytes encode(Object value) {
        throw new AssertionError("unexpected encode");
      }

      @Override
      public Object decode(byte[] bytes) {
        throw new AssertionError("unexpected decode");
      }

      @Override
      public Object decode(byte[] bytes, int offset, int length) {
        throw new AssertionError("unexpected decode");
      }

      @Override
      public void validate(Object value) {
        throw new AssertionError("RawBytes 不应进入 ValueCodec.validate");
      }
    };

    assertRawBytesRejected(failingCodec, RawBytes.of("raw"));
  }

  @Test
  public void testBatchValidateValuesRejectsRawBytes() {
    Map<String, Object> values = new LinkedHashMap<>();
    values.put("normal", "ok");
    values.put("raw", RawBytes.of("raw"));

    assertRawBytesRejectedInBatch(values, DefaultValueCodec.codecWithStringAsIdentity());
    assertRawBytesRejectedInBatch(values, DefaultValueCodec.codecWithJacksonAsIdentity());
    assertRawBytesRejectedInBatch(values, NOOP_CODEC);
  }

  @Test
  public void testBatchValidateTtlValuesRejectsRawBytes() {
    Map<String, Ternary<Object, TimeUnit, Long>> values = new LinkedHashMap<>();
    values.put("normal", Ternary.of("ok", TimeUnit.SECONDS, 1L));
    values.put("raw", Ternary.of(RawBytes.of("raw"), TimeUnit.SECONDS, 1L));

    assertRawBytesRejectedInTtlBatch(values, DefaultValueCodec.codecWithStringAsIdentity());
    assertRawBytesRejectedInTtlBatch(values, DefaultValueCodec.codecWithJacksonAsIdentity());
    assertRawBytesRejectedInTtlBatch(values, NOOP_CODEC);
  }

  @Test
  public void testNonRawValueStillDelegatesToValueCodecValidate() {
    RecordingValidateCodec codec = new RecordingValidateCodec();

    TestRedisValidateSupportAccess.validateBusinessValue("ok", codec);
    TestRedisValidateSupportAccess.validateBusinessValue(null, codec);

    Assert.assertEquals(2, codec.validateCalls);
    Assert.assertEquals("ok", codec.values[0]);
    Assert.assertNull(codec.values[1]);
  }

  private static void assertRawBytesRejected(ValueCodec codec, RawBytes rawBytes) {
    try {
      TestRedisValidateSupportAccess.validateBusinessValue(rawBytes, codec);
      Assert.fail("业务写入边界应拒绝 RawBytes");
    } catch (CacheUnsupportedOperationException expected) {
      assertRawBytesMessage(expected);
    }
  }

  private static void assertRawBytesRejectedInBatch(
          Map<String, ?> map, ValueCodec codec) {
    try {
      TestRedisValidateSupportAccess.validateValues(map, codec);
      Assert.fail("批量业务写入边界应拒绝 RawBytes");
    } catch (CacheUnsupportedOperationException expected) {
      assertRawBytesMessage(expected);
    }
  }

  private static void assertRawBytesRejectedInTtlBatch(
          Map<String, Ternary<Object, TimeUnit, Long>> map, ValueCodec codec) {
    try {
      TestRedisValidateSupportAccess.validateTtlValues(map, codec);
      Assert.fail("批量带 TTL 业务写入边界应拒绝 RawBytes");
    } catch (CacheUnsupportedOperationException expected) {
      assertRawBytesMessage(expected);
    }
  }

  private static void assertRawBytesMessage(CacheUnsupportedOperationException expected) {
    Assert.assertTrue(expected.getMessage().contains("RawBytes"));
    Assert.assertTrue(expected.getMessage().contains("Lua"));
  }

  private static final class RecordingValidateCodec implements ValueCodec {

    private final Object[] values = new Object[2];

    private int validateCalls;

    @Override
    public WireBytes encode(Object value) {
      throw new AssertionError("unexpected encode");
    }

    @Override
    public Object decode(byte[] bytes) {
      throw new AssertionError("unexpected decode");
    }

    @Override
    public Object decode(byte[] bytes, int offset, int length) {
      throw new AssertionError("unexpected decode");
    }

    @Override
    public void validate(Object value) {
      values[validateCalls++] = value;
    }
  }

}
