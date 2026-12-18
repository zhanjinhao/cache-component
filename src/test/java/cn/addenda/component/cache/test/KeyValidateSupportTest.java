package cn.addenda.component.cache.test;

import cn.addenda.component.cache.KeyValidateSupport;
import org.junit.Test;

import java.util.Arrays;

/**
 * {@link KeyValidateSupport} 的单元测试：单 key 与 key 集合的非 null 校验。
 *
 * @author addenda
 */
public class KeyValidateSupportTest {

  @Test
  public void testValidateKeyAllowsNonNull() {
    KeyValidateSupport.validateKey("key");
  }

  @Test
  public void testValidateKeyRejectsNull() {
    CacheAssertions.assertRejected("validateKey(null)", () -> KeyValidateSupport.validateKey(null));
  }

  @Test
  public void testValidateKeysAllowsNonNullElements() {
    KeyValidateSupport.validateKeys(Arrays.asList("a", "b"));
  }

  @Test
  public void testValidateKeysRejectsNullCollection() {
    CacheAssertions.assertRejected("validateKeys(null)", () -> KeyValidateSupport.validateKeys(null));
  }

  @Test
  public void testValidateKeysRejectsNullElement() {
    CacheAssertions.assertRejected("validateKeys 含 null",
            () -> KeyValidateSupport.validateKeys(Arrays.asList("a", null)));
  }

}
