package cn.addenda.component.cache.test.codec;

import cn.addenda.component.cache.codec.bytes.external.BytesExternalTypeRegistry;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Modifier;

/**
 * 钉住当前模块里 {@code &} 的实际行为，并记录理解这些位运算必须知道的前提。
 *
 * <h3>一、为什么 byte 的 1111 1111 是 -1</h3>
 * Java 的 {@code byte} 是有符号 8 位整数，采用二进制补码。最高位是符号位：
 * <pre>
 * 1111 1111
 * 最高位是 1，表示负数。
 * 两种计算方式：
 *
 * 1、按补码权重计算：
 * 1111 1111
 * = -2^7 + 2^6 + 2^5 + 2^4 + 2^3 + 2^2 + 2^1 + 2^0
 * = -128 + 127
 * = -1
 *
 * 2、取反加一求绝对值：
 * 1111 1111 取反 -&gt; 0000 0000
 * 0000 0000 加一 -&gt; 0000 0001
 * 绝对值是 1，最高位是 1，所以结果是 -1。
 * </pre>
 *
 * 只有把它当成无符号 8 位整数时，1111 1111 才是 255。
 * <p>
 * 其他常见值：
 * <pre>
 * 1111 1111 = -1
 * 1111 1110 = -2
 * 1111 1101 = -3
 * 1000 0000 = -128
 * 0111 1111 = 127
 * </pre>
 *
 * <h3>二、整数字面量的类型</h3>
 * Java 的整数字面量只有 {@code int} 和 {@code long} 两种类型，
 * <b>没有 byte / short 字面量</b>：
 * <pre>
 * 100          -&gt; int
 * 100L         -&gt; long
 * 0xFF         -&gt; int 255
 * 0xFFL        -&gt; long
 * 0b1111_1111  -&gt; int 255
 * 0b1111_1111L -&gt; long
 * 0777         -&gt; int（八进制）
 * </pre>
 * <ul>
 *   <li>{@code byte b = 100;} 中 100 仍是 int，赋值时做常量窄化；</li>
 *   <li>{@code byte b = 128;} 编译错误，128 超出 byte 范围；</li>
 *   <li>{@code 0xFF} 是 int 255，{@code (byte) 0xFF} 才是 byte -1；</li>
 *   <li>{@code 0b1111_1111} 是 int 255，{@code (byte) 0b1111_1111} 才是 byte -1；</li>
 *   <li>{@code 0111_1111} 是八进制，不是二进制；二进制要写 {@code 0b0111_1111}。</li>
 * </ul>
 * 十六进制、八进制、二进制 int 字面量可以表示 32 位补码：
 * <pre>
 * 0xFFFFFFFF   -&gt; int -1
 * 0xFFFFFFFFL  -&gt; long 4294967295
 * </pre>
 * {@code int} 是有符号 32 位整数，范围是 -2147483648 ~ 2147483647，
 * 无法表达 {@code 4294967295}（{@code 0xFFFFFFFF} 的无符号值）；
 * <pre>
 *     int ii = 0xFFFFFFFF;
 *     System.out.printf(String.valueOf(ii));
 * </pre>
 * ii 输出的结果是 -1。
 *
 * <h3>三、byte 转 int 的符号扩展</h3>
 * <pre>
 * 符号位是 1：高 24 位补 1
 * byte 1000 0000 (-128) -&gt; int 1111 1111 1111 1111 1111 1111 1000 0000 (-128)
 * byte 1111 1111 (-1)   -&gt; int 1111 1111 1111 1111 1111 1111 1111 1111 (-1)
 *
 * 符号位是 0：高 24 位补 0
 * byte 0111 1111 (127)  -&gt; int 0000 0000 0000 0000 0000 0000 0111 1111 (127)
 * </pre>
 *
 * <h3>四、&amp; 0xFF 的作用</h3>
 * {@code 0xFF} 是 int 255，二进制是 0000 0000 0000 0000 0000 0000 1111 1111。
 * {@code byte} 先提升为 int，再与掩码按位与，只保留低 8 位：
 * <pre>
 * (int)(byte)0xFF : 1111 1111 1111 1111 1111 1111 1111 1111
 * 0xFF            : 0000 0000 0000 0000 0000 0000 1111 1111
 * &amp; 结果          : 0000 0000 0000 0000 0000 0000 1111 1111 = 255
 * 最终的结果是int 255，如果转为byte，又变成-1了。
 *
 * </pre>
 * 因此 {@code byte & 0xFF} 才能得到 0..255 的无符号值。
 * <p>
 * 本测试覆盖：
 * <ul>
 *   <li>{@code byte & 0xFF}：有符号 byte 转无符号整数；</li>
 *   <li>{@code registryMagic & 0xFF}：byte 形式的 registry magic 转无符号值；</li>
 *   <li>{@code modifiers & ~Modifier.FINAL}：按位清除 FINAL 标志。</li>
 * </ul>
 *
 * @author addenda
 */
public class BitwiseAndBehaviorTest {

  @Test
  public void testByteMaskConvertsSignedToUnsigned() {
    // (byte) 0xFF 是 8 位全 1：1111 1111，有符号值是 -1。
    // 提升为 int 时做符号扩展，高 24 位补 1：
    // 1111 1111 1111 1111 1111 1111 1111 1111 = -1
    Assert.assertEquals(-1, (int) (byte) 0xFF);

    // (byte) 0xFD = 1111 1101，有符号值是 -3；
    // 提升为 int：1111 1111 1111 1111 1111 1111 1111 1101 = -3
    Assert.assertEquals(-3, (int) (byte) 0xFD);

    // (byte) 0x80 = 1000 0000，有符号值是 -128；
    // 提升为 int：1111 1111 1111 1111 1111 1111 1000 0000 = -128
    Assert.assertEquals(-128, (int) (byte) 0x80);

    // 先明确表达式 (byte) 0x80 & 0xFF 里每个部分的类型：
    //   0x80   字面量                      -> int  128
    //                                       -> 0000 0000 0000 0000 0000 0000 1000 0000
    //   (byte) 0x80                        -> byte -128
    //                                       -> 1000 0000
    //   0xFF   字面量                      -> int  255
    //                                       -> 0000 0000 0000 0000 0000 0000 1111 1111
    // byte 参与 & 时先做二元数值提升：byte -> int（符号扩展），所以整个表达式是 int。
    //
    // & 只保留低 8 位：
    //   0x00 (0000 0000) & 0xFF (1111 1111) = 0000 0000 = 0
    Assert.assertEquals(0x00, (byte) 0x00 & 0xFF);
    //   0x7F (0111 1111) & 0xFF (1111 1111) = 0111 1111 = 127
    Assert.assertEquals(0x7F, (byte) 0x7F & 0xFF);
    //   (byte) 0x80 提升为 int：
    //   1111 1111 1111 1111 1111 1111 1000 0000
    //   & 0xFF：
    //   0000 0000 0000 0000 0000 0000 1111 1111
    //   = 0000 0000 0000 0000 0000 0000 1000 0000 = 128
    Assert.assertEquals(0x80, (byte) 0x80 & 0xFF);
    //   0xFD (1111 1101) & 0xFF = 1111 1101 = 253
    Assert.assertEquals(0xFD, (byte) 0xFD & 0xFF);
    //   0xFF (1111 1111) & 0xFF = 1111 1111 = 255
    Assert.assertEquals(0xFF, (byte) 0xFF & 0xFF);

    // 对照：如果&的右边也强转成 byte，0xFF 会变成 1111 1111（-1），
    // 1111 1111 & 1000 0000 = 1000 0000
    // 提升到32位是 1111 1111 1111 1111 1111 1111 1000 0000
    Assert.assertEquals(-128, (byte) 0x80 & (byte) 0xFF);

    // byte & int 直接得到int   和   byte & byte 再转int的值不同
  }

  @Test
  public void testSignBitOneSignExtensionFillsOne() {
    // 符号位是 1 时，byte 转 int 的高 24 位全部补 1。
    //
    // byte 0b1000_0000 = 1000 0000 = -128
    // int              = 1111 1111 1111 1111 1111 1111 1000 0000 = -128
    Assert.assertEquals(0xFFFFFF80, (int) (byte) 0b1000_0000);
    Assert.assertEquals(-128, (int) (byte) 0b1000_0000);

    // byte 0b1111_1111 = 1111 1111 = -1
    // int              = 1111 1111 1111 1111 1111 1111 1111 1111 = -1
    Assert.assertEquals(0xFFFFFFFF, (int) (byte) 0b1111_1111);
    Assert.assertEquals(-1, (int) (byte) 0b1111_1111);

    // 对照：符号位是 0 时，高 24 位补 0。
    // byte 0b0111_1111 = 0111 1111 = 127
    // int              = 0000 0000 0000 0000 0000 0000 0111 1111 = 127
    Assert.assertEquals(0x0000007F, (int) (byte) 0b0111_1111);
    Assert.assertEquals(127, (int) (byte) 0b0111_1111);
  }

  @Test
  public void testRegistryMagicMask() {
    // REGISTRY_MAGIC 是 byte：0xFD = 1111 1101 = -3。
    Assert.assertEquals(-3, (int) BytesExternalTypeRegistry.REGISTRY_MAGIC);

    // 提升为 int 后是 1111 1111 1111 1111 1111 1111 1111 1101；
    // & 0xFF（0000 0000 0000 0000 0000 0000 1111 1111）
    // = 0000 0000 0000 0000 0000 0000 1111 1101
    // = 253 = 0xFD
    Assert.assertEquals(253, BytesExternalTypeRegistry.REGISTRY_MAGIC & 0xFF);
    Assert.assertEquals(0xFD, BytesExternalTypeRegistry.REGISTRY_MAGIC & 0xFF);
  }

  @Test
  public void testModifierMaskClearsOnlyFinalBit() {
    // Modifier 的值都是 int：
    //   PUBLIC = 0000 0000 0000 0000 0000 0000 0000 0001
    //   STATIC = 0000 0000 0000 0000 0000 0000 0000 1000
    //   FINAL  = 0000 0000 0000 0000 0000 0000 0001 0000
    //
    // modifiers = PUBLIC | FINAL | STATIC
    //           = 0000 0000 0000 0000 0000 0000 0001 1001
    int modifiers = Modifier.PUBLIC | Modifier.FINAL | Modifier.STATIC;

    //  ~FINAL = 1111 1111 1111 1111 1111 1111 1110 1111
    // modifiers & ~FINAL
    //        = 0000 0000 0000 0000 0000 0000 0000 1001
    //        = PUBLIC | STATIC
    int cleared = modifiers & ~Modifier.FINAL;

    Assert.assertTrue(Modifier.isPublic(cleared));
    Assert.assertFalse(Modifier.isFinal(cleared));
    Assert.assertTrue(Modifier.isStatic(cleared));
  }
}
