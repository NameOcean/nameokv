package compat;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.*;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.resps.ScanResult;
import redis.clients.jedis.resps.Tuple;

/** Jedis against NameoKV: pooled connections, pipelines, transactions,
 *  scripts, pub/sub, blocking pops and scans. */
class JedisTest {
  static final int PORT = Integer.parseInt(System.getenv().getOrDefault("NAMEOKV_PORT", "6390"));
  static JedisPool pool;
  Jedis r;

  @BeforeAll
  static void open() { pool = new JedisPool("127.0.0.1", PORT); }

  @AfterAll
  static void close() { pool.close(); }

  @BeforeEach
  void flush() {
    r = pool.getResource();
    r.flushAll();
  }

  @Test
  void strings() {
    assertEquals("OK", r.set("a", "1", SetParams.setParams().ex(60)));
    assertNull(r.set("a", "2", SetParams.setParams().nx()));
    assertTrue(r.ttl("a") > 0);
    assertEquals(5, r.incrBy("n", 5));
    assertEquals(List.of("1", "5"), r.mget("a", "n"));
    byte[] bin = {0, 1, (byte) 0xff};
    r.set("bin".getBytes(), bin);
    assertArrayEquals(bin, r.get("bin".getBytes()));
    r.close();
  }

  @Test
  void collections() {
    r.hset("h", Map.of("f", "v", "g", "w"));
    assertEquals(Map.of("f", "v", "g", "w"), r.hgetAll("h"));
    r.rpush("l", "a", "b");
    assertEquals(List.of("a", "b"), r.lrange("l", 0, -1));
    r.sadd("s", "x", "y");
    assertTrue(r.sismember("s", "x"));
    r.zadd("z", Map.of("a", 1.0, "b", 2.0));
    assertEquals(List.of(new Tuple("b", 2.0), new Tuple("a", 1.0)), r.zrevrangeWithScores("z", 0, -1));
    assertEquals(1L, r.zrank("z", "b"));
    r.close();
  }

  @Test
  void pipelineAndTransaction() {
    Pipeline p = r.pipelined();
    for (int i = 0; i < 100; i++) p.incr("c");
    Response<String> c = p.get("c");
    p.sync();
    assertEquals("100", c.get());

    r.watch("c");
    try (Jedis other = pool.getResource()) { other.set("c", "0"); }
    Transaction t = r.multi();
    t.set("c", "999");
    assertNull(t.exec());
    assertEquals("0", r.get("c"));
    r.close();
  }

  @Test
  void scripts() {
    String sha = r.scriptLoad("return redis.call('incrby', KEYS[1], ARGV[1])");
    assertEquals(3L, r.evalsha(sha, List.of("k"), List.of("3")));
    assertTrue(r.scriptExists(sha));
    assertThrows(JedisDataException.class, () -> r.eval("return redis.call('nope')"));
    r.close();
  }

  @Test
  void pubSub() throws Exception {
    CountDownLatch subscribed = new CountDownLatch(1);
    CountDownLatch got = new CountDownLatch(1);
    JedisPubSub listener = new JedisPubSub() {
      @Override public void onSubscribe(String ch, int n) { subscribed.countDown(); }
      @Override public void onMessage(String ch, String msg) {
        if (msg.equals("hello")) { got.countDown(); unsubscribe(); }
      }
    };
    Thread t = new Thread(() -> { try (Jedis s = pool.getResource()) { s.subscribe(listener, "ch"); } });
    t.start();
    assertTrue(subscribed.await(2, TimeUnit.SECONDS));
    assertEquals(1, r.publish("ch", "hello"));
    assertTrue(got.await(2, TimeUnit.SECONDS));
    t.join(2000);
    r.close();
  }

  @Test
  void blockingPop() throws Exception {
    new Thread(() -> {
      try { Thread.sleep(50); } catch (InterruptedException e) { return; }
      try (Jedis j = pool.getResource()) { j.lpush("q", "job"); }
    }).start();
    assertEquals(List.of("q", "job"), r.brpop(2, "q"));
    r.close();
  }

  @Test
  void scan() {
    for (int i = 0; i < 300; i++) r.set("k:" + i, "v");
    Set<String> seen = new HashSet<>();
    String cursor = ScanParams.SCAN_POINTER_START;
    ScanParams params = new ScanParams().match("k:*").count(40);
    do {
      ScanResult<String> page = r.scan(cursor, params);
      seen.addAll(page.getResult());
      cursor = page.getCursor();
    } while (!cursor.equals(ScanParams.SCAN_POINTER_START));
    assertEquals(300, seen.size());
    r.close();
  }
}
