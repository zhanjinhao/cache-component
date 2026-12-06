package cn.addenda.component.cache.test;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.Codec;
import org.redisson.config.Config;

import java.util.Properties;

/**
 * @author addenda
 * @since 2023/9/21 22:34
 */
public class RedissonClientBaseTest {

  public static RedissonClient redissonClient() throws Exception {
    return redissonClient(null);
  }

  /**
   * 指定客户端全局 codec；{@code null} 表示使用 Redisson 默认 codec。
   */
  public static RedissonClient redissonClient(Codec codec) throws Exception {
    Properties properties = RedisTestProperties.loadStandaloneProperties();

    // 配置
    Config config = new Config();
    config.useSingleServer()
            .setConnectionPoolSize(2)
            .setConnectionMinimumIdleSize(2)
            .setSubscriptionConnectionPoolSize(2)
            .setSubscriptionConnectionMinimumIdleSize(2)
            .setAddress("redis://" + properties.get("host") + ":" + properties.get("port"))
            .setPassword((String) properties.get("password"));
    if (codec != null) {
      config.setCodec(codec);
    }
    // 创建RedissonClient对象
    return Redisson.create(config);
  }

}
