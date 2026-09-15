/**
 * Copyright (c) 2026 Couchbase, Inc. All rights reserved.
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

package com.yahoo.ycsb.db.edgeserver;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.yahoo.ycsb.ByteIterator;
import com.yahoo.ycsb.DB;
import com.yahoo.ycsb.DBException;
import com.yahoo.ycsb.Status;
import com.yahoo.ycsb.StringByteIterator;
import com.yahoo.ycsb.measurements.Measurements;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHeaders;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpHead;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.ssl.SSLContextBuilder;
import org.apache.http.util.EntityUtils;

import javax.net.ssl.SSLContext;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * YCSB binding for the Couchbase Edge Server public REST API (one HTTP interface, default port
 * 59840).
 *
 * <p>Data is addressed by keyspace: {@code db}, {@code db.collection} or
 * {@code db.scope.collection}. Edge Server has no channel model and no user-provisioning API, so
 * unlike {@code syncgateway3} this binding keeps no channel or access-grant bookkeeping.
 */
public class EdgeServerClient extends DB {

  // Connection and endpoint.
  private static final String ES_HOST = "edgeserver.host";
  private static final String ES_PORT = "edgeserver.port";
  private static final String ES_DB = "edgeserver.db";
  private static final String ES_SCOPE = "edgeserver.scope";
  private static final String ES_COLLECTION = "edgeserver.collection";
  private static final String ES_USER = "edgeserver.user";
  private static final String ES_PASSWORD = "edgeserver.password";
  private static final String ES_AUTH = "edgeserver.auth";

  // TLS / mTLS.
  private static final String ES_TLS = "edgeserver.tls";
  private static final String ES_CA_CERT_PATH = "edgeserver.ca_cert_path";
  private static final String ES_CLIENT_CERT_PATH = "edgeserver.client_cert_path";
  private static final String ES_CLIENT_CERT_PASSWORD = "edgeserver.client_cert_password";
  private static final String ES_TLS_INSECURE = "edgeserver.tls_insecure";

  // Workload shape.
  private static final String ES_OPMODE = "edgeserver.opmode";
  private static final String ES_BULKSIZE = "edgeserver.bulksize";
  private static final String ES_INCLUDEDOCS = "edgeserver.includedocs";
  private static final String ES_QUERYMODE = "edgeserver.querymode";
  private static final String ES_QUERYNAME = "edgeserver.queryname";
  private static final String ES_QUERYSTRING = "edgeserver.querystring";
  private static final String ES_QUERYSHAPE = "edgeserver.queryshape";
  private static final String ES_FEEDMODE = "edgeserver.feedmode";
  private static final String ES_FEED_HEARTBEAT = "edgeserver.feedheartbeat";
  private static final String ES_FEED_TIMEOUT = "edgeserver.feedtimeout";
  private static final String ES_FEED_LIMIT = "edgeserver.feedlimit";
  private static final String ES_SCAN_LIMIT = "edgeserver.scanlimit";
  private static final String ES_STAMP_TS = "edgeserver.stampts";

  // HTTP tuning and retries.
  private static final String ES_MAXRETRY = "edgeserver.maxretry";
  private static final String ES_RETRYDELAY = "edgeserver.retrydelay";
  private static final String ES_CONN_MAX = "edgeserver.conn.max";
  private static final String ES_CONN_MAX_PER_ROUTE = "edgeserver.conn.maxperroute";
  private static final String ES_CON_TIMEOUT = "edgeserver.timeout.con";
  private static final String ES_READ_TIMEOUT = "edgeserver.timeout.read";
  private static final String ES_REV_CACHE_SIZE = "edgeserver.revcachesize";

  private static final String OPMODE_CRUD = "crud";
  private static final String OPMODE_BULK = "bulk";
  private static final String OPMODE_QUERY = "query";
  private static final String OPMODE_CHANGES = "changes";

  private static final String FEED_NORMAL = "normal";
  private static final String FEED_LONGPOLL = "longpoll";
  private static final String FEED_CONTINUOUS = "continuous";

  private static final String QUERYMODE_NAMED = "named";

  private static final String SHAPE_IDRANGE = "idrange";
  private static final String SHAPE_FIELDMATCH = "fieldmatch";
  private static final String SHAPE_AGGREGATE = "aggregate";
  private static final String SHAPE_DOS = "dos";

  private static final String TS_FIELD = "ycsb_ts";
  private static final String DEFAULT_COLLECTION = "_default";

  private static final String MEASURE_BULK = "BULK_DOCS";
  private static final String MEASURE_CHANGES_LATENCY = "CHANGES_LATENCY";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** A revision ID is {@code generation-digest}; anything else out of an ETag is not one. */
  private static final Pattern REV_PATTERN = Pattern.compile("\\d+-[0-9a-fA-F]+");

  private static final Map<String, String> REV_CACHE = new ConcurrentHashMap<>();
  private static volatile int revCacheMax = 200000;

  /** Round-robin counter so that threads spread evenly over a multi-node host list. */
  private static final AtomicInteger INSTANCE_COUNTER = new AtomicInteger(0);

  private CloseableHttpClient httpClient;
  private Measurements measurements;

  private String scheme;
  private String host;
  private int port;
  private String database;
  private String scope;
  private String collection;
  private String user;
  private String password;
  private boolean useAuth;
  private String authHeader;

  private String opmode;
  private int bulkSize;
  private boolean includeDocs;
  private String queryMode;
  private String queryName;
  private String queryString;
  private String queryShape;
  private String feedMode;
  private int feedHeartbeat;
  private int feedTimeout;
  private int feedLimit;
  private int scanLimit;
  private boolean stampTs;

  private int maxRetry;
  private int retryDelay;

  private final List<ObjectNode> bulkBuffer = new ArrayList<>();
  private String bulkKeyspace;

  private String since = "0";
  private CloseableHttpResponse continuousResponse;
  private BufferedReader continuousReader;

  @Override
  public void init() throws DBException {
    Properties props = getProperties();
    measurements = Measurements.getMeasurements();

    boolean tls = boolProp(props, ES_TLS, false);
    scheme = tls ? "https://" : "http://";
    String hosts = props.getProperty(ES_HOST, "127.0.0.1");
    // perfrunner passes a comma-separated host list; spread threads over it deterministically.
    String[] hostList = hosts.split(",");
    host = hostList[INSTANCE_COUNTER.getAndIncrement() % hostList.length].trim();
    port = intProp(props, ES_PORT, 59840);

    database = props.getProperty(ES_DB, "db");
    scope = props.getProperty(ES_SCOPE, "");
    collection = props.getProperty(ES_COLLECTION, "");
    user = props.getProperty(ES_USER, "admin");
    password = props.getProperty(ES_PASSWORD, "password");
    useAuth = boolProp(props, ES_AUTH, true);
    if (useAuth) {
      String credentials = user + ":" + password;
      authHeader = "Basic " + Base64.getEncoder()
          .encodeToString(credentials.getBytes(StandardCharsets.US_ASCII));
    }

    opmode = props.getProperty(ES_OPMODE, OPMODE_CRUD).toLowerCase();
    bulkSize = intProp(props, ES_BULKSIZE, 100);
    includeDocs = boolProp(props, ES_INCLUDEDOCS, false);
    queryMode = props.getProperty(ES_QUERYMODE, QUERYMODE_NAMED).toLowerCase();
    queryName = props.getProperty(ES_QUERYNAME, SHAPE_IDRANGE);
    queryString = props.getProperty(ES_QUERYSTRING, "");
    queryShape = props.getProperty(ES_QUERYSHAPE, SHAPE_IDRANGE).toLowerCase();
    feedMode = props.getProperty(ES_FEEDMODE, FEED_NORMAL).toLowerCase();
    feedHeartbeat = intProp(props, ES_FEED_HEARTBEAT, 30000);
    feedTimeout = intProp(props, ES_FEED_TIMEOUT, 300000);
    feedLimit = intProp(props, ES_FEED_LIMIT, 100);
    scanLimit = intProp(props, ES_SCAN_LIMIT, 100);
    stampTs = boolProp(props, ES_STAMP_TS, false);

    maxRetry = intProp(props, ES_MAXRETRY, 5);
    retryDelay = intProp(props, ES_RETRYDELAY, 100);
    revCacheMax = intProp(props, ES_REV_CACHE_SIZE, 200000);

    if (!OPMODE_CRUD.equals(opmode) && !OPMODE_BULK.equals(opmode)
        && !OPMODE_QUERY.equals(opmode) && !OPMODE_CHANGES.equals(opmode)) {
      throw new DBException("Unsupported " + ES_OPMODE + ": " + opmode);
    }
    if (!FEED_NORMAL.equals(feedMode) && !FEED_LONGPOLL.equals(feedMode)
        && !FEED_CONTINUOUS.equals(feedMode)) {
      throw new DBException("Unsupported " + ES_FEEDMODE + ": " + feedMode);
    }

    httpClient = createHttpClient(props, tls);

    if (OPMODE_CHANGES.equals(opmode)) {
      since = fetchCurrentSequence();
    }
  }

  @Override
  public void cleanup() throws DBException {
    try {
      if (!bulkBuffer.isEmpty()) {
        flushBulk(bulkKeyspace != null ? bulkKeyspace : keyspace(null, null));
      }
    } catch (Exception e) {
      System.err.println("Failed to flush the bulk buffer on cleanup: " + e);
    }
    closeContinuousFeed();
    try {
      if (httpClient != null) {
        httpClient.close();
      }
    } catch (Exception e) {
      throw new DBException(e);
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result,
                     String reqScope, String reqCollection) {
    String ks = keyspace(reqScope, reqCollection);
    switch (opmode) {
    case OPMODE_BULK:
      return allDocs(ks, key, scanLimit, true);
    case OPMODE_QUERY:
      return query(ks, key);
    case OPMODE_CHANGES:
      return changes(ks);
    default:
      return readDocument(ks, key, result);
    }
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result, String reqScope,
                     String reqCollection) {
    String ks = keyspace(reqScope, reqCollection);
    switch (opmode) {
    case OPMODE_BULK:
      return allDocs(ks, startkey, recordcount > 0 ? recordcount : scanLimit, false);
    case OPMODE_QUERY:
      return query(ks, startkey);
    case OPMODE_CHANGES:
      return changes(ks);
    default:
      return headDocument(ks, startkey);
    }
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values, String reqScope,
                       String reqCollection) {
    String ks = keyspace(reqScope, reqCollection);
    if (OPMODE_BULK.equals(opmode)) {
      return bufferBulk(ks, key, values, false);
    }
    return writeDocument(ks, key, values, false);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values, String reqScope,
                       String reqCollection) {
    String ks = keyspace(reqScope, reqCollection);
    if (OPMODE_BULK.equals(opmode)) {
      return bufferBulk(ks, key, values, false);
    }
    return writeDocument(ks, key, values, true);
  }

  @Override
  public Status delete(String table, String key) {
    String ks = keyspace(null, null);
    if (OPMODE_BULK.equals(opmode)) {
      return bufferBulk(ks, key, null, true);
    }
    return deleteDocument(ks, key);
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    return read(table, key, fields, result, DEFAULT_COLLECTION, DEFAULT_COLLECTION);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
                     Vector<HashMap<String, ByteIterator>> result) {
    return scan(table, startkey, recordcount, fields, result, DEFAULT_COLLECTION, DEFAULT_COLLECTION);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    return update(table, key, values, DEFAULT_COLLECTION, DEFAULT_COLLECTION);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return insert(table, key, values, DEFAULT_COLLECTION, DEFAULT_COLLECTION);
  }

  private Status readDocument(String ks, String key, Map<String, ByteIterator> result) {
    HttpGet request = new HttpGet(docUrl(ks, key));
    try {
      HttpResult response = execute(request);
      if (response.code == 200) {
        if (result != null) {
          result.put("response", new StringByteIterator(response.body));
        }
        cacheRev(ks, key, extractRev(response.body));
      }
      return toStatus(response.code);
    } catch (Exception e) {
      return handleException(e, "GET", docUrl(ks, key));
    }
  }

  private Status headDocument(String ks, String key) {
    HttpHead request = new HttpHead(docUrl(ks, key));
    try {
      return toStatus(execute(request).code);
    } catch (Exception e) {
      return handleException(e, "HEAD", docUrl(ks, key));
    }
  }

  /**
   * PUT a document. Inserts need no revision; updates take one from the cache or fetch it. A 409
   * means the cached revision went stale, so it is re-read and the write retried with backoff.
   */
  private Status writeDocument(String ks, String key, Map<String, ByteIterator> values,
                               boolean isUpdate) {
    String url = docUrl(ks, key);
    String rev = isUpdate ? currentRev(ks, key) : null;
    String body = buildDocument(key, values);

    for (int attempt = 0; ; attempt++) {
      HttpPut request = new HttpPut(rev == null ? url : url + "?rev=" + rev);
      try {
        HttpResult response = execute(request, body);
        if (response.code == 200 || response.code == 201) {
          cacheRev(ks, key, extractRev(response.body));
          return Status.OK;
        }
        if (response.code == 409 && attempt < maxRetry) {
          REV_CACHE.remove(revKey(ks, key));
          rev = fetchRev(ks, key);
          backoff();
          continue;
        }
        if (response.code == 404 && rev != null && attempt < maxRetry) {
          // The document does not exist after all — retry as a plain insert.
          rev = null;
          continue;
        }
        return toStatus(response.code);
      } catch (Exception e) {
        if (attempt < maxRetry) {
          backoff();
          continue;
        }
        return handleException(e, "PUT", url);
      }
    }
  }

  private Status deleteDocument(String ks, String key) {
    String url = docUrl(ks, key);
    String rev = currentRev(ks, key);
    if (rev == null) {
      return Status.NOT_FOUND;
    }
    for (int attempt = 0; ; attempt++) {
      HttpDelete request = new HttpDelete(url + "?rev=" + rev);
      try {
        HttpResult response = execute(request);
        if (response.code == 200) {
          REV_CACHE.remove(revKey(ks, key));
          return Status.OK;
        }
        if (response.code == 409 && attempt < maxRetry) {
          REV_CACHE.remove(revKey(ks, key));
          rev = fetchRev(ks, key);
          if (rev == null) {
            return Status.NOT_FOUND;
          }
          backoff();
          continue;
        }
        return toStatus(response.code);
      } catch (Exception e) {
        if (attempt < maxRetry) {
          backoff();
          continue;
        }
        return handleException(e, "DELETE", url);
      }
    }
  }

  /**
   * Add a document to the pending {@code _bulk_docs} batch, flushing when it reaches
   * {@code edgeserver.bulksize}. Buffered operations report {@link Status#BATCHED_OK}; the batch's
   * own latency is measured separately under {@code BULK_DOCS}.
   */
  private Status bufferBulk(String ks, String key, Map<String, ByteIterator> values,
                            boolean deleted) {
    if (bulkKeyspace != null && !bulkKeyspace.equals(ks) && !bulkBuffer.isEmpty()) {
      Status flushed = flushBulk(bulkKeyspace);
      if (!flushed.isOk()) {
        return flushed;
      }
    }
    bulkKeyspace = ks;

    ObjectNode doc = deleted ? MAPPER.createObjectNode() : buildDocumentNode(key, values);
    doc.put("_id", key);
    if (deleted) {
      doc.put("_deleted", true);
    }
    String rev = REV_CACHE.get(revKey(ks, key));
    if (rev != null) {
      doc.put("_rev", rev);
    }
    bulkBuffer.add(doc);

    if (bulkBuffer.size() >= bulkSize) {
      return flushBulk(ks);
    }
    return Status.BATCHED_OK;
  }

  private Status flushBulk(String ks) {
    if (bulkBuffer.isEmpty()) {
      return Status.OK;
    }
    ObjectNode payload = MAPPER.createObjectNode();
    ArrayNode docs = payload.putArray("docs");
    for (ObjectNode doc : bulkBuffer) {
      docs.add(doc);
    }
    bulkBuffer.clear();

    String url = keyspaceUrl(ks) + "/_bulk_docs";
    HttpPost request = new HttpPost(url);
    long start = System.nanoTime();
    try {
      HttpResult response = execute(request, payload.toString());
      measurements.measure(MEASURE_BULK, (int) ((System.nanoTime() - start) / 1000));
      if (response.code == 200 || response.code == 201) {
        cacheBulkRevs(ks, response.body);
        return Status.OK;
      }
      return toStatus(response.code);
    } catch (Exception e) {
      measurements.measure(MEASURE_BULK, (int) ((System.nanoTime() - start) / 1000));
      return handleException(e, "POST", url);
    }
  }

  /**
   * Read a page of documents through {@code _all_docs}.
   *
   * <p>One operation is one request returning up to {@code limit} documents, so {@code [OVERALL]}
   * throughput is requests/sec, not docs/sec — multiply by the page size to compare against
   * single-document reads.
   */
  private Status allDocs(String ks, String startkey, int limit, boolean usePost) {
    String base = keyspaceUrl(ks) + "/_all_docs";
    try {
      HttpResult response;
      if (usePost) {
        ObjectNode body = MAPPER.createObjectNode();
        body.put("limit", limit);
        body.put("include_docs", includeDocs);
        if (startkey != null) {
          body.put("startkey", startkey);
        }
        response = execute(new HttpPost(base), body.toString());
      } else {
        StringBuilder url = new StringBuilder(base)
            .append("?limit=").append(limit)
            .append("&include_docs=").append(includeDocs);
        if (startkey != null) {
          url.append("&startkey=").append(urlEncode('"' + startkey + '"'));
        }
        response = execute(new HttpGet(url.toString()));
      }
      return toStatus(response.code);
    } catch (Exception e) {
      return handleException(e, usePost ? "POST" : "GET", base);
    }
  }

  /**
   * Run a named or ad-hoc SQL++ query. Named queries are predefined in the Edge Server config and
   * addressed by name; ad-hoc queries carry the statement in the body, which the docs flag as a
   * denial-of-service vector.
   */
  private Status query(String ks, String key) {
    ObjectNode parameters = buildQueryParameters(key);
    String url;
    String body;
    if (QUERYMODE_NAMED.equals(queryMode)) {
      url = keyspaceUrl(ks) + "/_query/" + queryName;
      body = parameters.toString();
    } else {
      url = keyspaceUrl(ks) + "/_query";
      ObjectNode payload = MAPPER.createObjectNode();
      payload.put("query", queryString);
      payload.set("parameters", parameters);
      body = payload.toString();
    }
    try {
      return toStatus(execute(new HttpPost(url), body).code);
    } catch (Exception e) {
      return handleException(e, "POST", url);
    }
  }

  /**
   * Bind exactly the parameters the shape's statement declares.
   *
   * <p>These must agree with the {@code $}-placeholders perfrunner rendered into the Edge Server
   * config: an extra or missing binding is a query error, not a silently ignored value. The row
   * limit is baked into the statement because parameters are not reliably accepted in
   * {@code LIMIT}.
   */
  private ObjectNode buildQueryParameters(String key) {
    ObjectNode parameters = MAPPER.createObjectNode();
    switch (queryShape) {
    case SHAPE_IDRANGE:
      parameters.put("start", key);
      // Successor of the key in lexicographic order, giving a bounded range scan.
      parameters.put("end", key + "￿");
      break;
    case SHAPE_FIELDMATCH:
      parameters.put("value", fieldValueFor(key));
      break;
    case SHAPE_DOS:
      parameters.put("value", "%" + fieldValueFor(key) + "%");
      break;
    case SHAPE_AGGREGATE:
      break;
    default:
      parameters.put("start", key);
      break;
    }
    return parameters;
  }

  /**
   * Value a {@code fieldmatch} query looks for. Documents carry a low-cardinality
   * {@code matchfield} so an equality predicate selects a slice of the dataset, not one document.
   */
  private String fieldValueFor(String key) {
    return "match-" + (Math.abs(key.hashCode()) % 100);
  }

  private Status changes(String ks) {
    if (FEED_CONTINUOUS.equals(feedMode)) {
      return continuousChanges(ks);
    }
    String url = keyspaceUrl(ks) + "/_changes"
        + "?since=" + urlEncode(since)
        + "&feed=" + feedMode
        + "&include_docs=" + includeDocs
        + "&limit=" + feedLimit
        + "&heartbeat=" + feedHeartbeat
        + "&timeout=" + feedTimeout;
    try {
      HttpResult response = execute(new HttpGet(url));
      if (response.code == 200) {
        recordChangesLatency(response.body);
        String lastSeq = extractSequence(response.body, "last_seq", true);
        if (lastSeq != null) {
          since = lastSeq;
        }
      }
      return toStatus(response.code);
    } catch (Exception e) {
      return handleException(e, "GET", url);
    }
  }

  /**
   * Read the next batch of changes from a long-lived {@code feed=continuous} connection.
   *
   * <p>One connection per thread, each operation consuming up to {@code edgeserver.feedlimit}
   * lines: the measured operation is "receive a batch of changes" and subscribers equal threads.
   */
  private Status continuousChanges(String ks) {
    try {
      if (continuousReader == null) {
        openContinuousFeed(ks);
      }
      int read = 0;
      while (read < feedLimit) {
        String line = continuousReader.readLine();
        if (line == null) {
          // The server closed the feed; reopen from the last known sequence.
          closeContinuousFeed();
          return Status.SERVICE_UNAVAILABLE;
        }
        if (line.trim().isEmpty()) {
          // Heartbeat keep-alive, not a change.
          break;
        }
        recordChangesLatency(line);
        String seq = extractSequence(line, "seq", false);
        if (seq != null) {
          since = seq;
        }
        read++;
      }
      return Status.OK;
    } catch (Exception e) {
      closeContinuousFeed();
      return handleException(e, "GET", keyspaceUrl(ks) + "/_changes");
    }
  }

  private void openContinuousFeed(String ks) throws Exception {
    String url = keyspaceUrl(ks) + "/_changes"
        + "?since=" + urlEncode(since)
        + "&feed=continuous"
        + "&include_docs=" + includeDocs
        + "&heartbeat=" + feedHeartbeat;
    HttpGet request = new HttpGet(url);
    applyHeaders(request);
    continuousResponse = httpClient.execute(request);
    HttpEntity entity = continuousResponse.getEntity();
    InputStream stream = entity.getContent();
    continuousReader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8));
  }

  private void closeContinuousFeed() {
    if (continuousReader != null) {
      try {
        continuousReader.close();
      } catch (Exception e) {
        // Nothing useful to do while tearing the feed down.
      }
      continuousReader = null;
    }
    if (continuousResponse != null) {
      try {
        continuousResponse.close();
      } catch (Exception e) {
        // Nothing useful to do while tearing the feed down.
      }
      continuousResponse = null;
    }
  }

  /**
   * Emit write-to-receipt latency for every timestamped document on the feed. Needs writers with
   * {@code edgeserver.stampts=true} and readers with {@code edgeserver.includedocs=true}, otherwise
   * it is a no-op. Client clock skew lands directly in this number, so keep the machines in sync.
   */
  private void recordChangesLatency(String payload) {
    if (!includeDocs || payload == null) {
      return;
    }
    int from = 0;
    long now = System.currentTimeMillis();
    while (true) {
      int idx = payload.indexOf("\"" + TS_FIELD + "\":", from);
      if (idx < 0) {
        return;
      }
      int start = idx + TS_FIELD.length() + 4;
      int end = start;
      while (end < payload.length() && Character.isDigit(payload.charAt(end))) {
        end++;
      }
      if (end > start) {
        try {
          long written = Long.parseLong(payload.substring(start, end));
          long latencyUs = (now - written) * 1000;
          if (latencyUs >= 0 && latencyUs < Integer.MAX_VALUE) {
            measurements.measure(MEASURE_CHANGES_LATENCY, (int) latencyUs);
          }
        } catch (NumberFormatException e) {
          // Not a timestamp after all; keep scanning.
        }
      }
      from = end;
    }
  }

  private String fetchCurrentSequence() {
    try {
      HttpResult response = execute(new HttpGet(keyspaceUrl(keyspace(null, null))));
      if (response.code == 200) {
        JsonNode node = MAPPER.readTree(response.body);
        for (String field : new String[]{"update_seq", "committed_update_seq", "last_sequence"}) {
          if (node.has(field)) {
            return node.get(field).asText();
          }
        }
      }
    } catch (Exception e) {
      System.err.println("Could not read the current sequence, starting the feed at 0: " + e);
    }
    return "0";
  }

  private String revKey(String ks, String key) {
    return ks + "/" + key;
  }

  private void cacheRev(String ks, String key, String rev) {
    if (rev == null) {
      return;
    }
    String cacheKey = revKey(ks, key);
    // Bounded by the map's own size rather than a counter: entries are also dropped on conflict and
    // on delete, and a counter that only ever grows would shut the cache down early.
    if (REV_CACHE.containsKey(cacheKey) || REV_CACHE.size() < revCacheMax) {
      REV_CACHE.put(cacheKey, rev);
    }
  }

  private void cacheBulkRevs(String ks, String responseBody) {
    try {
      JsonNode root = MAPPER.readTree(responseBody);
      if (!root.isArray()) {
        return;
      }
      for (JsonNode entry : root) {
        if (entry.has("id") && entry.has("rev")) {
          cacheRev(ks, entry.get("id").asText(), entry.get("rev").asText());
        }
      }
    } catch (Exception e) {
      // A bulk response we cannot parse only costs us cached revisions, not correctness.
    }
  }

  private String currentRev(String ks, String key) {
    String rev = REV_CACHE.get(revKey(ks, key));
    if (rev != null) {
      return rev;
    }
    return fetchRev(ks, key);
  }

  private String fetchRev(String ks, String key) {
    try {
      HttpHead request = new HttpHead(docUrl(ks, key));
      applyHeaders(request);
      try (CloseableHttpResponse response = httpClient.execute(request)) {
        Header etag = response.getFirstHeader(HttpHeaders.ETAG);
        if (etag != null) {
          // Edge Server answers HEAD with a sequence number rather than a revision ID, and a PUT
          // carrying one comes back 400 "bad revision ID". Only use an ETag that really is a rev,
          // and otherwise fall through to the GET below.
          String rev = etag.getValue().replace("\"", "");
          if (REV_PATTERN.matcher(rev).matches()) {
            cacheRev(ks, key, rev);
            return rev;
          }
        }
      }
      HttpResult body = execute(new HttpGet(docUrl(ks, key)));
      if (body.code == 200) {
        String rev = extractRev(body.body);
        cacheRev(ks, key, rev);
        return rev;
      }
    } catch (Exception e) {
      System.err.println("Could not read the revision of " + key + ": " + e);
    }
    return null;
  }

  private String extractRev(String body) {
    String rev = extractJsonString(body, "_rev");
    return rev != null ? rev : extractJsonString(body, "rev");
  }

  /**
   * Read a sequence value, which Edge Server sends as either a JSON string or a bare number.
   *
   * <p>{@code fromEnd} takes the last occurrence, which is what {@code last_seq} needs in a normal
   * feed response; a continuous feed line carries a single {@code seq} and takes the first.
   */
  private String extractSequence(String body, String field, boolean fromEnd) {
    if (body == null) {
      return null;
    }
    String value = extractJsonString(body, field);
    if (value != null) {
      return value;
    }
    String needle = "\"" + field + "\":";
    int idx = fromEnd ? body.lastIndexOf(needle) : body.indexOf(needle);
    if (idx < 0) {
      return null;
    }
    int start = idx + needle.length();
    int end = start;
    while (end < body.length() && (Character.isDigit(body.charAt(end)) || body.charAt(end) == '.')) {
      end++;
    }
    return end > start ? body.substring(start, end) : null;
  }

  private String extractJsonString(String body, String field) {
    if (body == null) {
      return null;
    }
    String needle = "\"" + field + "\":\"";
    int idx = body.indexOf(needle);
    if (idx < 0) {
      return null;
    }
    int start = idx + needle.length();
    int end = body.indexOf('"', start);
    return end > start ? body.substring(start, end) : null;
  }

  private String buildDocument(String key, Map<String, ByteIterator> values) {
    return buildDocumentNode(key, values).toString();
  }

  private ObjectNode buildDocumentNode(String key, Map<String, ByteIterator> values) {
    ObjectNode doc = MAPPER.createObjectNode();
    if (values != null) {
      for (Map.Entry<String, ByteIterator> entry : values.entrySet()) {
        doc.put(entry.getKey(), entry.getValue().toString());
      }
    }
    // Low-cardinality, indexable fields for the fieldmatch and aggregate query shapes to target.
    doc.put("matchfield", fieldValueFor(key));
    doc.put("groupfield", Math.abs(key.hashCode()) % 10);
    if (stampTs) {
      doc.put(TS_FIELD, System.currentTimeMillis());
    }
    return doc;
  }

  /**
   * Build the keyspace, preferring the workload's scope and collection over the configured
   * defaults so that collection-aware workloads work unchanged.
   */
  private String keyspace(String reqScope, String reqCollection) {
    String effectiveScope = scope;
    String effectiveCollection = collection;
    if (reqCollection != null && !reqCollection.isEmpty()
        && !DEFAULT_COLLECTION.equals(reqCollection) && !"default".equals(reqCollection)) {
      effectiveCollection = reqCollection;
      if (reqScope != null && !reqScope.isEmpty()
          && !DEFAULT_COLLECTION.equals(reqScope) && !"default".equals(reqScope)) {
        effectiveScope = reqScope;
      }
    }
    StringBuilder ks = new StringBuilder(database);
    if (effectiveScope != null && !effectiveScope.isEmpty()) {
      ks.append('.').append(effectiveScope);
    }
    if (effectiveCollection != null && !effectiveCollection.isEmpty()) {
      ks.append('.').append(effectiveCollection);
    }
    return ks.toString();
  }

  private String keyspaceUrl(String ks) {
    return scheme + host + ":" + port + "/" + ks;
  }

  private String docUrl(String ks, String key) {
    return keyspaceUrl(ks) + "/" + urlEncode(key);
  }

  private String urlEncode(String value) {
    try {
      return java.net.URLEncoder.encode(value, "UTF-8");
    } catch (Exception e) {
      return value;
    }
  }

  /** A response code paired with the body, so callers need not juggle entity lifetimes. */
  private static final class HttpResult {
    private final int code;
    private final String body;

    private HttpResult(int code, String body) {
      this.code = code;
      this.body = body;
    }
  }

  private HttpResult execute(HttpRequestBase request) throws Exception {
    applyHeaders(request);
    try (CloseableHttpResponse response = httpClient.execute(request)) {
      return readResult(response);
    }
  }

  private HttpResult execute(HttpEntityEnclosingRequestBase request, String body) throws Exception {
    applyHeaders(request);
    request.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));
    try (CloseableHttpResponse response = httpClient.execute(request)) {
      return readResult(response);
    }
  }

  private HttpResult readResult(CloseableHttpResponse response) throws Exception {
    int code = response.getStatusLine().getStatusCode();
    HttpEntity entity = response.getEntity();
    String body = entity == null ? "" : EntityUtils.toString(entity, StandardCharsets.UTF_8);
    return new HttpResult(code, body);
  }

  private void applyHeaders(HttpRequestBase request) {
    request.setHeader(HttpHeaders.ACCEPT, "application/json");
    if (authHeader != null) {
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
  }

  private void backoff() {
    try {
      // Constant delay with jitter, so that a burst of conflicting writers spreads out.
      Thread.sleep((long) (retryDelay * (0.8 + 0.4 * Math.random())));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private CloseableHttpClient createHttpClient(Properties props, boolean tls) throws DBException {
    int conTimeout = intProp(props, ES_CON_TIMEOUT, 10000);
    int readTimeout = intProp(props, ES_READ_TIMEOUT, 60000);
    int connMax = intProp(props, ES_CONN_MAX, 1000);
    int connMaxPerRoute = intProp(props, ES_CONN_MAX_PER_ROUTE, 1000);

    RequestConfig requestConfig = RequestConfig.custom()
        .setConnectTimeout(conTimeout)
        .setConnectionRequestTimeout(conTimeout)
        // A continuous feed sits idle between changes, so the feed's own timeout bounds it instead.
        .setSocketTimeout(FEED_CONTINUOUS.equals(feedMode) ? 0 : readTimeout)
        .build();

    HttpClientBuilder builder = HttpClientBuilder.create()
        .setDefaultRequestConfig(requestConfig)
        .setMaxConnTotal(connMax)
        .setMaxConnPerRoute(connMaxPerRoute);

    if (tls) {
      builder.setSSLSocketFactory(createSslSocketFactory(props));
    }
    return builder.build();
  }

  /**
   * Build the TLS socket factory.
   *
   * <p>{@code ca_cert_path} takes a PEM certificate or a PKCS12/JKS trust store.
   * {@code client_cert_path} enables mTLS and must be PKCS12, since Java cannot load a bare PEM
   * private key. {@code tls_insecure} trusts everything and skips hostname verification, for the
   * perf lab's self-signed certificates.
   */
  private SSLConnectionSocketFactory createSslSocketFactory(Properties props) throws DBException {
    boolean insecure = boolProp(props, ES_TLS_INSECURE, false);
    String caPath = props.getProperty(ES_CA_CERT_PATH, "");
    String clientCertPath = props.getProperty(ES_CLIENT_CERT_PATH, "");
    String clientCertPassword = props.getProperty(ES_CLIENT_CERT_PASSWORD, "");

    try {
      SSLContextBuilder contextBuilder = SSLContextBuilder.create();

      if (insecure) {
        contextBuilder.loadTrustMaterial(null, (chain, authType) -> true);
      } else if (!caPath.isEmpty()) {
        contextBuilder.loadTrustMaterial(loadTrustStore(caPath), null);
      }

      if (!clientCertPath.isEmpty()) {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(Paths.get(clientCertPath))) {
          keyStore.load(in, clientCertPassword.toCharArray());
        }
        contextBuilder.loadKeyMaterial(keyStore, clientCertPassword.toCharArray());
      }

      SSLContext context = contextBuilder.build();
      return new SSLConnectionSocketFactory(context,
          insecure ? NoopHostnameVerifier.INSTANCE
              : SSLConnectionSocketFactory.getDefaultHostnameVerifier());
    } catch (Exception e) {
      throw new DBException("Could not set up TLS", e);
    }
  }

  private KeyStore loadTrustStore(String path) throws Exception {
    String lower = path.toLowerCase();
    if (lower.endsWith(".p12") || lower.endsWith(".pfx") || lower.endsWith(".jks")) {
      KeyStore store = KeyStore.getInstance(lower.endsWith(".jks") ? "JKS" : "PKCS12");
      try (InputStream in = Files.newInputStream(Paths.get(path))) {
        store.load(in, "".toCharArray());
      }
      return store;
    }
    KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
    store.load(null, null);
    CertificateFactory factory = CertificateFactory.getInstance("X.509");
    try (InputStream in = Files.newInputStream(new File(path).toPath())) {
      int index = 0;
      for (Certificate certificate : factory.generateCertificates(in)) {
        store.setCertificateEntry("ca-" + index++, certificate);
      }
    }
    return store;
  }

  private Status toStatus(int code) {
    switch (code) {
    case 200:
    case 201:
    case 202:
      return Status.OK;
    case 304:
      return Status.OK;
    case 400:
      return Status.BAD_REQUEST;
    case 401:
      return Status.LOGIN_REQUIRED;
    case 403:
      return Status.FORBIDDEN;
    case 404:
      return Status.NOT_FOUND;
    case 409:
    case 412:
      return Status.UNEXPECTED_STATE;
    case 501:
      return Status.NOT_IMPLEMENTED;
    case 503:
      return Status.SERVICE_UNAVAILABLE;
    default:
      return Status.ERROR;
    }
  }

  private Status handleException(Exception e, String method, String url) {
    System.err.println("Edge Server request failed: " + method + " " + url + " -> " + e);
    return Status.ERROR;
  }

  private static int intProp(Properties props, String key, int defaultValue) {
    return Integer.parseInt(props.getProperty(key, Integer.toString(defaultValue)));
  }

  private static boolean boolProp(Properties props, String key, boolean defaultValue) {
    return Boolean.parseBoolean(props.getProperty(key, Boolean.toString(defaultValue)));
  }
}
