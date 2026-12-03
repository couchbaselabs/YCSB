/**
 * Copyright (c) 2012 YCSB contributors. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */

/**
 * Redis client binding for YCSB.
 *
 * By default (redis.encoding=hash) all YCSB records are mapped to a Redis
 * *hash field*.  With redis.encoding=string each record is one JSON string
 * value instead, so the binding only needs GET, SET and DEL.  For scanning
 * operations, all keys are saved (by an arbitrary hash) in a sorted set,
 * but only when the workload scans.
 */

package site.ycsb.db;

import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.codehaus.jackson.map.ObjectMapper;
import org.codehaus.jackson.type.TypeReference;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.StringByteIterator;
import site.ycsb.workloads.CoreWorkload;
import redis.clients.jedis.BasicCommands;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.JedisCommands;
import redis.clients.jedis.Protocol;
import redis.clients.jedis.exceptions.JedisException;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;

/**
 * YCSB binding for <a href="http://redis.io/">Redis</a>.
 *
 * See {@code redis/README.md} for details.
 */
public class RedisClient extends DB {

  private JedisCommands jedis;

  public static final String HOST_PROPERTY = "redis.host";
  public static final String PORT_PROPERTY = "redis.port";
  public static final String PASSWORD_PROPERTY = "redis.password";
  public static final String CLUSTER_PROPERTY = "redis.cluster";
  public static final String TIMEOUT_PROPERTY = "redis.timeout";
  public static final String ENCODING_PROPERTY = "redis.encoding";

  public static final String HASH_ENCODING = "hash";
  public static final String STRING_ENCODING = "string";

  public static final String INDEX_KEY = "_indices";

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final TypeReference<Map<String, String>> RECORD_TYPE =
      new TypeReference<Map<String, String>>() { };

  private boolean stringEncoding;
  // Every insert would otherwise ZADD to one key, a hot spot even for workloads that never scan.
  private boolean indexKeys;
  private int fieldCount;
  private boolean reportedFailure;

  /** Reads the encoding settings, so a bad value fails before any connection is made. */
  void configure(Properties props) throws DBException {
    String encoding = props.getProperty(ENCODING_PROPERTY, HASH_ENCODING);
    if (!HASH_ENCODING.equals(encoding) && !STRING_ENCODING.equals(encoding)) {
      throw new DBException(ENCODING_PROPERTY + " must be " + HASH_ENCODING + " or "
          + STRING_ENCODING + ", not " + encoding);
    }
    stringEncoding = STRING_ENCODING.equals(encoding);
    boolean scans = Double.parseDouble(props.getProperty(
        CoreWorkload.SCAN_PROPORTION_PROPERTY, CoreWorkload.SCAN_PROPORTION_PROPERTY_DEFAULT)) > 0;
    // Otherwise every scan would count as a completed operation.
    if (stringEncoding && scans) {
      throw new DBException("Workloads that scan need " + ENCODING_PROPERTY + "=" + HASH_ENCODING);
    }
    // Only hash mode keeps the index, and only if it is used.
    indexKeys = scans;
    fieldCount = Integer.parseInt(props.getProperty(
        CoreWorkload.FIELD_COUNT_PROPERTY, CoreWorkload.FIELD_COUNT_PROPERTY_DEFAULT));
  }

  boolean isStringEncoding() {
    return stringEncoding;
  }

  boolean isIndexingKeys() {
    return indexKeys;
  }

  public void init() throws DBException {
    Properties props = getProperties();
    configure(props);
    int port;

    String portString = props.getProperty(PORT_PROPERTY);
    if (portString != null) {
      port = Integer.parseInt(portString);
    } else {
      port = Protocol.DEFAULT_PORT;
    }
    String host = props.getProperty(HOST_PROPERTY);

    String redisTimeout = props.getProperty(TIMEOUT_PROPERTY);
    boolean clusterEnabled = Boolean.parseBoolean(props.getProperty(CLUSTER_PROPERTY));
    if (clusterEnabled) {
      Set<HostAndPort> jedisClusterNodes = new HashSet<>();
      jedisClusterNodes.add(new HostAndPort(host, port));
      // Each thread gets a pool per node. Registering each with JMX goes through one lock and
      // tries names one by one, so with hundreds of threads they never get started.
      GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
      poolConfig.setJmxEnabled(false);
      int timeout = redisTimeout != null ? Integer.parseInt(redisTimeout) : Protocol.DEFAULT_TIMEOUT;
      jedis = new JedisCluster(jedisClusterNodes, timeout, poolConfig);
    } else {
      if (redisTimeout != null){
        jedis = new Jedis(host, port, Integer.parseInt(redisTimeout));
      } else {
        jedis = new Jedis(host, port);
      }
      ((Jedis) jedis).connect();
    }

    String password = props.getProperty(PASSWORD_PROPERTY);
    if (password != null) {
      ((BasicCommands) jedis).auth(password);
    }
  }

  public void cleanup() throws DBException {
    try {
      ((Closeable) jedis).close();
    } catch (IOException e) {
      throw new DBException("Closing connection failed.");
    }
  }

  /*
   * Calculate a hash for a key to store it in an index. The actual return value
   * of this function is not interesting -- it primarily needs to be fast and
   * scattered along the whole space of doubles. In a real world scenario one
   * would probably use the ASCII values of the keys.
   */
  private double hash(String key) {
    return key.hashCode();
  }

  // XXX jedis.select(int index) to switch to `table`

  static String encode(Map<String, String> record) throws IOException {
    return MAPPER.writeValueAsString(record);
  }

  static Map<String, String> decode(String value) throws IOException {
    return MAPPER.readValue(value, RECORD_TYPE);
  }

  /** Copies the requested fields, or all of them when fields is null, into result. */
  static void putFields(Map<String, String> record, Set<String> fields,
      Map<String, ByteIterator> result) {
    for (Map.Entry<String, String> field : record.entrySet()) {
      if (fields == null || fields.contains(field.getKey())) {
        result.put(field.getKey(), new StringByteIterator(field.getValue()));
      }
    }
  }

  /**
   * Counts a failed command as an error. YCSB stops the whole client on an exception from an
   * operation, so an error reply or a timeout must not escape.
   */
  private Status failed(Exception e) {
    if (!reportedFailure) {
      reportedFailure = true;
      System.err.println("Redis operation failed: " + e);
    }
    return Status.ERROR;
  }

  @Override
  public Status read(String table, String key, Set<String> fields,
      Map<String, ByteIterator> result) {
    try {
      if (stringEncoding) {
        String value = jedis.get(key);
        if (value == null) {
          return Status.ERROR;
        }
        putFields(decode(value), fields, result);
      } else if (fields == null) {
        StringByteIterator.putAllAsByteIterators(result, jedis.hgetAll(key));
      } else {
        String[] fieldArray =
            (String[]) fields.toArray(new String[fields.size()]);
        List<String> values = jedis.hmget(key, fieldArray);

        Iterator<String> fieldIterator = fields.iterator();
        Iterator<String> valueIterator = values.iterator();

        while (fieldIterator.hasNext() && valueIterator.hasNext()) {
          result.put(fieldIterator.next(),
              new StringByteIterator(valueIterator.next()));
        }
        assert !fieldIterator.hasNext() && !valueIterator.hasNext();
      }
      return result.isEmpty() ? Status.ERROR : Status.OK;
    } catch (IOException | JedisException e) {
      return failed(e);
    }
  }

  @Override
  public Status insert(String table, String key,
      Map<String, ByteIterator> values) {
    try {
      if (stringEncoding) {
        return "OK".equals(jedis.set(key, encode(StringByteIterator.getStringMap(values))))
            ? Status.OK : Status.ERROR;
      }
      if (jedis.hmset(key, StringByteIterator.getStringMap(values))
          .equals("OK")) {
        if (indexKeys) {
          jedis.zadd(INDEX_KEY, hash(key), key);
        }
        return Status.OK;
      }
      return Status.ERROR;
    } catch (IOException | JedisException e) {
      return failed(e);
    }
  }

  @Override
  public Status delete(String table, String key) {
    try {
      // Both commands run: the original short-circuit skipped ZREM whenever DEL removed the key.
      long removed = jedis.del(key);
      long unindexed = indexKeys ? jedis.zrem(INDEX_KEY, key) : 0;
      return removed == 0 && unindexed == 0 ? Status.ERROR : Status.OK;
    } catch (JedisException e) {
      return failed(e);
    }
  }

  @Override
  public Status update(String table, String key,
      Map<String, ByteIterator> values) {
    try {
      if (stringEncoding) {
        Map<String, String> record = StringByteIterator.getStringMap(values);
        if (record.size() < fieldCount) {
          // A partial update must keep the fields it doesn't set: read, merge, write. Not atomic.
          String current = jedis.get(key);
          if (current == null) {
            return Status.ERROR;
          }
          Map<String, String> merged = decode(current);
          merged.putAll(record);
          record = merged;
        }
        return "OK".equals(jedis.set(key, encode(record))) ? Status.OK : Status.ERROR;
      }
      return jedis.hmset(key, StringByteIterator.getStringMap(values))
          .equals("OK") ? Status.OK : Status.ERROR;
    } catch (IOException | JedisException e) {
      return failed(e);
    }
  }

  @Override
  public Status scan(String table, String startkey, int recordcount,
      Set<String> fields, Vector<HashMap<String, ByteIterator>> result) {
    if (!indexKeys) {
      return Status.NOT_IMPLEMENTED;
    }
    Set<String> keys;
    try {
      keys = jedis.zrangeByScore(INDEX_KEY, hash(startkey),
          Double.POSITIVE_INFINITY, 0, recordcount);
    } catch (JedisException e) {
      return failed(e);
    }

    HashMap<String, ByteIterator> values;
    for (String key : keys) {
      values = new HashMap<String, ByteIterator>();
      read(table, key, fields, values);
      result.add(values);
    }

    return Status.OK;
  }

}
