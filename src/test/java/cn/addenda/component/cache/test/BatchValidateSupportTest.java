package cn.addenda.component.cache.test;

import cn.addenda.component.base.pojo.Ternary;
import cn.addenda.component.cache.TestBatchValidateSupportAccess;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 通过 {@link TestBatchValidateSupportAccess} 测试 BatchValidateSupport：
 * map 入参校验、复制与 per-key TTL 入参校验。
 *
 * @author addenda
 */
public class BatchValidateSupportTest {

  // ------------------------------------------------------------------
  // validateMap
  // ------------------------------------------------------------------

  @Test
  public void testValidateMapCopiesOrderAndAllowsNullValue() {
    Map<String, String> source = new LinkedHashMap<>();
    source.put("b", "2");
    source.put("a", null);
    source.put("c", "3");

    LinkedHashMap<String, String> checked = TestBatchValidateSupportAccess.validateMap(source);
    Assert.assertEquals(Arrays.asList("b", "a", "c"), new ArrayList<>(checked.keySet()));
    Assert.assertEquals("2", checked.get("b"));
    Assert.assertNull("null value 是合法的", checked.get("a"));

    source.put("d", "4");
    Assert.assertFalse("返回的是副本，不受源 map 后续修改影响", checked.containsKey("d"));
  }

  @Test
  public void testValidateMapRejectsNullMap() {
    CacheAssertions.assertRejected("validateMap(null)", () -> TestBatchValidateSupportAccess.validateMap(null));
  }

  @Test
  public void testValidateMapRejectsNullKey() {
    Map<String, String> source = new LinkedHashMap<>();
    source.put("a", "1");
    source.put(null, "2");
    CacheAssertions.assertRejected("validateMap 含 null key", () -> TestBatchValidateSupportAccess.validateMap(source));
  }

  // ------------------------------------------------------------------
  // validateTtlMap
  // ------------------------------------------------------------------

  @Test
  public void testValidateTtlMapCopiesAndAllowsNullValue() {
    Map<String, Ternary<String, TimeUnit, Long>> source = new LinkedHashMap<>();
    source.put("a", Ternary.of("1", TimeUnit.SECONDS, 5L));
    source.put("b", Ternary.of(null, TimeUnit.SECONDS, 5L));

    LinkedHashMap<String, Ternary<String, TimeUnit, Long>> checked =
            TestBatchValidateSupportAccess.validateTtlMap(source);
    Assert.assertEquals(Arrays.asList("a", "b"), new ArrayList<>(checked.keySet()));
    Assert.assertEquals("1", checked.get("a").getF1());
    Assert.assertNull(checked.get("b").getF1());
  }

  @Test
  public void testValidateTtlMapRejectsIncompleteSpec() {
    CacheAssertions.assertRejected("TTL 三元组为 null", () -> {
      Map<String, Ternary<String, TimeUnit, Long>> bad = new LinkedHashMap<>();
      bad.put("a", null);
      TestBatchValidateSupportAccess.validateTtlMap(bad);
    });
    CacheAssertions.assertRejected("timeunit 为 null", () -> {
      Map<String, Ternary<String, TimeUnit, Long>> bad = new LinkedHashMap<>();
      bad.put("a", Ternary.of("1", null, 5L));
      TestBatchValidateSupportAccess.validateTtlMap(bad);
    });
    CacheAssertions.assertRejected("timeout 为 null", () -> {
      Map<String, Ternary<String, TimeUnit, Long>> bad = new LinkedHashMap<>();
      bad.put("a", Ternary.of("1", TimeUnit.SECONDS, null));
      TestBatchValidateSupportAccess.validateTtlMap(bad);
    });
  }

}
