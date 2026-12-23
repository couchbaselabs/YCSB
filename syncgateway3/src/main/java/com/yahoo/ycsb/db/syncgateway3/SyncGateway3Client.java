/**
 * Copyright (c) 2016 Yahoo! Inc. All rights reserved.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License. You
 * may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
 * implied. See the License for the specific language governing
 * permissions and limitations under the License. See accompanying
 * LICENSE file.
 */

package com.yahoo.ycsb.db.syncgateway3;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.yahoo.ycsb.*;
import com.yahoo.ycsb.generator.CounterGenerator;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import org.apache.commons.codec.binary.Base64;
import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHeaders;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.entity.InputStreamEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.DefaultHttpRequestRetryHandler;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.util.EntityUtils;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.Charset;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.io.*;
import java.util.*;

public class SyncGateway3Client extends DB {
  private static final String _DEFAULT = "_default";
  private static CounterGenerator sgUserInsertCounter = new CounterGenerator(0);
  private static CounterGenerator sgUsersPool = new CounterGenerator(0);
  private static CounterGenerator sgAccessPool = new CounterGenerator(0);
  private static CounterGenerator sgUsersWarmup = new CounterGenerator(0);
  private static final String HTTP_CON_TIMEOUT = "rest.timeout.con";
  private static final String HTTP_READ_TIMEOUT = "rest.timeout.read";
  private static final String HTTP_EXEC_TIMEOUT = "rest.timeout.exec";
  private static final String HTTP_CONN_TOTAL_MAX = "rest.conn.max";
  private static final String HTTP_CONN_MAX_PER_ROUTE = "rest.conn.maxperroute";
  private static final String HTTP_HEADERS = "headers";
  private static final String SG_HOST = "syncgateway.host";
  private static final String SG_DB = "syncgateway.db";
  private static final String SG_PORT_ADMIN = "syncgateway.port.admin";
  private static final String SG_PORT_PUBLIC = "syncgateway.port.public";
  private static final String SG_AUTH = "syncgateway.auth";
  private static final String SG_BASIC_AUTH = "syncgateway.basic_auth";
  private static final String SG_STAR_CHANNEL = "syncgateway.starchannel";
  private static final String SG_LOAD_MODE = "syncgateway.loadmode";
  private static final String SG_READ_MODE = "syncgateway.readmode";
  private static final String SG_INSERT_MODE = "syncgateway.insertmode";
  private static final String SG_ROUND_TRIP_WRITE = "syncgateway.roundtrip";
  private static final String SG_TOTAL_USERS = "syncgateway.totalusers";
  private static final String SG_TOTAL_CHANNELS = "syncgateway.channels";
  private static final String SG_CHANNELS_PER_USER = "syncgateway.channelsperuser";
  private static final String SG_CHANNELS_PER_DOCUMENT = "syncgateway.channelsperdocument";
  private static final String SG_SEQUENCE_START = "syncgateway.sequencestart";
  private static final String SG_INSERTUSERS_START = "syncgateway.insertusersstart";
  private static final String SG_FEED_MODE = "syncgateway.feedmode";
  private static final String SG_FEED_READING_MODE = "syncgateway.feedreadingmode";
  private static final String SG_INIT_USERS = "syncgateway.initusers";
  private static final String MEMCACHED_HOST = "memcached.host";
  private static final String MEMCACHED_PORT = "memcached.port";
  private static final String DEFAULT_USERNAME_PREFIX = "sg-user-";
  private static final String DEFAULT_CHANNEL_PREFIX = "channel-";
  private static final String COLLECTION_PREFIX = "collection-";
  private static final String DEFAULT_USER_PASSWORD = "syncgateway.password";
  private static final String USE_CAPELLA = "syncgateway.usecapella";
  private static final String ADMIN_NAME = "syncgateway.adminname";
  private static final String ADMIN_PASSWORD = "syncgateway.adminpassword";
  private static final int SG_LOAD_MODE_USERS = 0;
  private static final int SG_LOAD_MODE_DOCUMENTS = 1;
  private static final int SG_INSERT_MODE_BYKEY = 0;
  private static final int SG_INSERT_MODE_BYUSER = 1;
  private static final int SG_READ_MODE_DOCUMENTS = 0;
  private static final int SG_READ_MODE_DOCUMENTS_WITH_REV = 1;
  private static final int SG_READ_MODE_CHANGES = 2;
  private static final int SG_READ_MODE_ALLCHANGES = 3;
  private static final int SG_READ_MODE_200CHANGES = 4;
  private static final String SG_FEED_READ_MODE_IDSONLY = "idsonly";
  private static final String SG_FEED_READ_MODE_WITHDOCS = "withdocs";
  private static final String SG_CHANNELS_PER_GRANT = "syncgateway.channelspergrant";
  private static final String SG_GRANT_ACCESS_TO_ALL_USERS = "syncgateway.grantaccesstoall";
  private static final String SG_GRANT_ACCESS_IN_SCAN = "syncgateway.grantaccessinscan";
  private static final String SG_WARMUP_CHANNEL_CACHE = "syncgateway.warmupchannelcache";
  private static final String SG_REPLICATOR2 = "syncgateway.replicator2";
  private static final String SG_READ_LIMIT = "syncgateway.readLimit";
  private static final int SG_READ_MODE_WITH_LIMIT = 5;
  private static final String SG_UPDATEFIELDCOUNT = "syncgateway.updatefieldcount";
  private static final String SG_DOCTYPE = "syncgateway.doctype";
  private static final String SG_DOC_DEPTH = "syncgateway.docdepth";
  private static final String SG_DELTA_SYNC = "syncgateway.deltasync";
  private static final String SG_E2E = "syncgateway.e2e";
  private static final String SG_MAX_RETRY = "syncgateway.maxretry";
  private static final String SG_RETRY_DELAY = "syncgateway.retrydelay";
  private static final String SG_E2E_CHANNEL_LIST = "syncgateway.channellist";
  private static final String SG_E2E_USER = "syncgateway.user";
  private static final String SG_EXPORT_FILE = "syncgateway.exportfile";
  private static PrintWriter exportWriter = null;
  private static final Object exportWriterLock = new Object();
  private String portAdmin;
  private String portPublic;
  private boolean useAuth;
  private boolean basicAuth;
  private boolean roudTripWrite;
  private int loadMode;
  private int readMode;
  private int totalUsers;
  private int usersPerCollection;
  private int totalChannels;
  private int channelsPerUser;
  private int channelsPerDocument;
  private String[] hosts;
  private String[] e2echannelList;
  private String e2euser;
  private String host;
  private String password;
  private String adminName;
  private String adminPassword;
  private String http;
  private int insertMode;
  private String sequencestart;
  private boolean initUsers;
  private int insertUsersStart = 0;
  private String feedMode;
  private boolean includeDocWhenReadingFeed;
  private boolean starChannel;
  private int channelsPerGrant;
  private boolean useCapella;
  private boolean grantAccessToAllUsers;
  private boolean grantAccessInScanOperation;
  private boolean warmupChannelCache;
  private boolean isSgReplicator2;
  private String readLimit;
  private volatile Criteria requestTimedout = new Criteria(false);
  private String[] headers;
  private int conTimeout = 5000;
  private int readTimeout = 5000;
  private int execTimeout = 5000;
  private int connMaxTotal = 100;
  private int connMaxPerRoute = 20;
  private CloseableHttpClient restClient;
  private MemcachedClient memcachedClient;
  private String createUserEndpoint;
  private String dbEndpoint; // Seperate document and db endpoints for multicollection
  private String documentEndpoint;
  private String createSessionEndpoint;
  private String currentIterationUser = null;
  private Random rand = new Random();
  private boolean deltaSync;
  private boolean e2e;
  private int updatefieldcount;
  private int docdepth;
  private String doctype;
  private int maxretry;
  private int retrydelay;
  private String database;
  protected String[] collections;
  protected String[] scopes;
  private Map<String, Integer> collectionUsers = new HashMap<>();

  @Override
  public void init() throws DBException {
    Properties props = getProperties();
    String hostParam = props.getProperty(SG_HOST, "127.0.0.1");
    hosts = hostParam.split(",");
    host = hosts[rand.nextInt(hosts.length)];
    password = props.getProperty(DEFAULT_USER_PASSWORD, "password");
    adminName = props.getProperty(ADMIN_NAME, "admin");
    adminPassword = props.getProperty(ADMIN_PASSWORD, "Password123!");
    e2euser = props.getProperty(SG_E2E_USER, "sg-user-0");
    String channelListParam = props.getProperty(SG_E2E_CHANNEL_LIST, "channel-0");
    e2echannelList = channelListParam.split(",");
    this.database = props.getProperty(SG_DB, "db");
    portAdmin = props.getProperty(SG_PORT_ADMIN, "4985");
    portPublic = props.getProperty(SG_PORT_PUBLIC, "4984");
    useAuth = props.getProperty(SG_AUTH, "false").equals("true");
    basicAuth = props.getProperty(SG_BASIC_AUTH, "false").equals("true");
    starChannel = props.getProperty(SG_STAR_CHANNEL, "false").equals("true");
    loadMode = (props.getProperty(SG_LOAD_MODE, "documents").equals("users")) ? SG_LOAD_MODE_USERS
        : SG_LOAD_MODE_DOCUMENTS;
    insertMode = (props.getProperty(SG_INSERT_MODE, "bykey").equals("bykey")) ? SG_INSERT_MODE_BYKEY
        : SG_INSERT_MODE_BYUSER;
    String runModeProp = props.getProperty(SG_READ_MODE, "documents");
    if (runModeProp.equals("documents")) {
      readMode = SG_READ_MODE_DOCUMENTS;
    } else if (runModeProp.equals("changes")) {
      readMode = SG_READ_MODE_CHANGES;
    } else if (runModeProp.equals("allchanges")) {
      readMode = SG_READ_MODE_ALLCHANGES;
    } else if (runModeProp.equals("200changes")) {
      readMode = SG_READ_MODE_200CHANGES;
    } else if (runModeProp.equals("changesWithLimit")) {
      readMode = SG_READ_MODE_WITH_LIMIT;
    } else {
      readMode = SG_READ_MODE_DOCUMENTS_WITH_REV;
    }
    useCapella = props.getProperty(USE_CAPELLA, "false").equals("true");
    if (useCapella) {
      http = "https://";
    } else {
      http = "http://";
    }
    totalUsers = Integer.valueOf(props.getProperty(SG_TOTAL_USERS, "1000"));
    totalChannels = Integer.valueOf(props.getProperty(SG_TOTAL_CHANNELS, "100"));
    roudTripWrite = props.getProperty(SG_ROUND_TRIP_WRITE, "false").equals("true");
    isSgReplicator2 = props.getProperty(SG_REPLICATOR2, "false").equals("true");
    initUsers = props.getProperty(SG_INIT_USERS, "true").equals("true");
    channelsPerUser = Integer.valueOf(props.getProperty(SG_CHANNELS_PER_USER, "10"));
    channelsPerDocument = Integer.valueOf(props.getProperty(SG_CHANNELS_PER_DOCUMENT, "1"));
    feedMode = props.getProperty(SG_FEED_MODE, "normal");
    if (!feedMode.equals("normal") && (!feedMode.equals("longpoll"))) {
      feedMode = "normal";
    }
    String feedReadingModeProp = props.getProperty(SG_FEED_READING_MODE, SG_FEED_READ_MODE_IDSONLY);
    includeDocWhenReadingFeed = feedReadingModeProp.equals(SG_FEED_READ_MODE_WITHDOCS);
    insertUsersStart = Integer.valueOf(props.getProperty(SG_INSERTUSERS_START, "0"));
    // HttpClient settings
    conTimeout = Integer.valueOf(props.getProperty(HTTP_CON_TIMEOUT, "1")) * conTimeout;
    readTimeout = Integer.valueOf(props.getProperty(HTTP_READ_TIMEOUT, "1")) * readTimeout;
    execTimeout = Integer.valueOf(props.getProperty(HTTP_EXEC_TIMEOUT, "1")) * execTimeout;
    int maxTotal = Integer.valueOf(props.getProperty(HTTP_CONN_TOTAL_MAX, "-1"));
    if (maxTotal >= 0)
      this.connMaxTotal = maxTotal;
    int totalPerRoute = Integer.valueOf(props.getProperty(HTTP_CONN_MAX_PER_ROUTE, "-1"));
    if (totalPerRoute >= 0)
      this.connMaxPerRoute = totalPerRoute;

    headers = props.getProperty(HTTP_HEADERS, "Accept */* Content-Type application/json user-agent Mozilla/5.0 ").trim()
        .split(" ");
    String memcachedHost = props.getProperty(MEMCACHED_HOST, "localhost");
    String memcachedPort = props.getProperty(MEMCACHED_PORT, "8000");
    sequencestart = props.getProperty(SG_SEQUENCE_START, "2000001");
    channelsPerGrant = Integer.parseInt(props.getProperty(SG_CHANNELS_PER_GRANT, "1"));
    grantAccessToAllUsers = props.getProperty(SG_GRANT_ACCESS_TO_ALL_USERS, "false").equals("true");
    grantAccessInScanOperation = props.getProperty(SG_GRANT_ACCESS_IN_SCAN, "false").equals("true");
    warmupChannelCache = props.getProperty(SG_WARMUP_CHANNEL_CACHE, "false").equals("true");
    readLimit = props.getProperty(SG_READ_LIMIT, "200");
    dbEndpoint = "/" + this.database + "/";
    // Channels specified on this endpoint must be fully qualified with a scope and
    // collection if the channel is not in the default collection.
    createUserEndpoint = this.dbEndpoint + "_user/";
    createSessionEndpoint = this.dbEndpoint + "_session";
    documentEndpoint = "/"; // Generate {keyspace}/ when using this endpoint
    deltaSync = props.getProperty(SG_DELTA_SYNC, "false").equals("true");
    e2e = props.getProperty(SG_E2E, "false").equals("true");
    updatefieldcount = Integer.valueOf(props.getProperty(SG_UPDATEFIELDCOUNT, "1"));
    doctype = props.getProperty(SG_DOCTYPE, "simple");
    docdepth = Integer.valueOf(props.getProperty(SG_DOC_DEPTH, "1"));
    restClient = createRestClient();
    maxretry = Integer.parseInt(props.getProperty(SG_MAX_RETRY, "5"));
    retrydelay = Integer.parseInt(props.getProperty(SG_RETRY_DELAY, "100"));
    if (retrydelay < 100) {
      retrydelay = 100;
    }

    try {
      memcachedClient = createMemcachedClient(memcachedHost, Integer.parseInt(memcachedPort));
    } catch (Exception e) {
      System.err.println("Memcached init error" + e.getMessage());
      System.exit(1);
    }

    String exportFile = props.getProperty(SG_EXPORT_FILE, "");
    if (!exportFile.isEmpty()) {
      synchronized (exportWriterLock) {
        if (exportWriter == null) {
          try {
            exportWriter = new PrintWriter(new BufferedWriter(new FileWriter(exportFile, true)));
          } catch (IOException e) {
            throw new DBException("Failed to open export file: " + exportFile, e);
          }
        }
      }
    }

    collections = props.getProperty(Client.COLLECTIONS_PARAM, _DEFAULT).split(",");
    scopes = props.getProperty(Client.SCOPES_PARAM, _DEFAULT).split(",");
    usersPerCollection = totalUsers / (collections.length * scopes.length);

    int count = 0;
    for (String coll : collections) {
      collectionUsers.put(coll, firstUserForCollection(coll, count));
      ++count;
    }
    collectionUsers.put(_DEFAULT, 0);
    if ((loadMode != SG_LOAD_MODE_USERS) && (useAuth) && (initUsers)) {
      System.err.println("Gets here.");
      initAllUsers();
    }
    if (grantAccessToAllUsers) {
      grantAccessToAllUsers();
    }
    if (warmupChannelCache) {
      System.err.println("Gets here.");
      warmupChannelCache();
    }

  }

  @Override
  public void cleanup() throws DBException {
    synchronized (exportWriterLock) {
      if (exportWriter != null) {
        exportWriter.flush();
        exportWriter.close();
        exportWriter = null;
      }
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result,
      String scope, String coll) {
    assignRandomUserToCurrentIteration(coll);
    if (readMode == SG_READ_MODE_CHANGES) {
      return readChanges(key, scope, coll);
    } else if (readMode == SG_READ_MODE_ALLCHANGES) {
      return readAllChanges(key, scope, coll);
    } else if (readMode == SG_READ_MODE_200CHANGES) {
      return read200Changes(key, scope, coll);
    } else if (readMode == SG_READ_MODE_WITH_LIMIT) {
      return readChangesWithLimit(scope, coll);
    }
    return readSingle(key, result, scope, coll);
  }

  private Status readChanges(String key, String scope, String coll) {
    try {
      String seq = getLocalSequenceForUser(currentIterationUser);
      checkForChanges(seq, getChannelNameByKey(key), scope, coll);
    } catch (Exception e) {
      return Status.ERROR;
    }
    syncronizeSequencesForUser(currentIterationUser);
    return Status.OK;
  }

  private Status read200Changes(String key, String scope, String coll) {
    try {
      String seq;
      if (deltaSync || e2e) {
        seq = getLocalSequenceForUser(currentIterationUser);
      } else {
        seq = getLastSequenceGlobal(scope, coll);
      }
      seq = String.valueOf(Integer.parseInt(seq) - 200);
      checkForChanges(seq, getChannelNameByKey(key), scope, coll);
    } catch (Exception e) {
      return Status.ERROR;
    }
    syncronizeSequencesForUser(currentIterationUser);
    return Status.OK;
  }

  private Status readAllChanges(String key, String scope, String coll) {
    try {
      checkForChanges("0", getChannelNameByKey(key), scope, coll);
    } catch (Exception e) {
      return Status.ERROR;
    }
    return Status.OK;
  }

  private Status readChangesWithLimit(String scope, String coll) {
    try {
      checkForChangesWithLimit("0", readLimit, scope, coll);
    } catch (Exception e) {
      return Status.ERROR;
    }
    return Status.OK;
  }

  private Status readSingle(String key, Map<String, ByteIterator> result,
      String scope, String coll) {
    String port = (useAuth) ? portPublic : portAdmin;
    String keyspace = getKeyspace(scope, coll);
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + keyspace + "/" + key;
    if (readMode == SG_READ_MODE_DOCUMENTS_WITH_REV && !isSgReplicator2) {
      String revisionID = getRevision(getRevisonIdForKeyspace(keyspace, key));
      if (revisionID == null) {
        System.out.println("RevisionID not found for key: " + getRevisonIdForKeyspace(keyspace, key));
      }
      fullUrl += "?rev=" + revisionID;
    }
    if (isSgReplicator2 && readMode == SG_READ_MODE_DOCUMENTS_WITH_REV) {
      String revisionID = getRevision(getRevisonIdForKeyspace(keyspace, key));
      if (revisionID == null) {
        System.out.println("RevisionID not found for key: " + getRevisonIdForKeyspace(keyspace, key));
      }
      fullUrl += "?rev=" + revisionID;
      fullUrl += "&replicator2=true";
    }
    if (isSgReplicator2 && readMode != SG_READ_MODE_DOCUMENTS_WITH_REV) {
      fullUrl += "?replicator2=true";
    }
    int responseCode;
    try {
      responseCode = httpGet(fullUrl, result);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "GET");
    }
    return getStatus(responseCode);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
      Vector<HashMap<String, ByteIterator>> result,
      String scope, String coll) {
    assignRandomUserToCurrentIteration(coll);
    if (grantAccessInScanOperation) {
      insertAccessGrantForCollection(currentIterationUser, scope, coll);
    }
    return authRandomUser();
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    if (deltaSync) {
      return deltaSyncUpdate(table, key, values, scope, coll);
    } else if (e2e) {
      return e2eUpdate(table, key, values, scope, coll);
    } else {
      return defaultUpdate(table, key, values, scope, coll);
    }
  }

  private Status defaultUpdate(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    assignRandomUserToCurrentIteration(coll);
    String requestBody = buildDocumentFromMap(key, values);
    String docRevision = getLatestRevision(key, scope, coll);
    if (docRevision == null) {
      System.err.println("Revision for document " + scope + "." + coll + "." + key + " not found locally");
      return Status.UNEXPECTED_STATE;
    }
    String currentSequence = getLocalSequenceForUser(currentIterationUser);
    String port = (useAuth) ? portPublic : portAdmin;
    String fullUrl;
    int responseCode;
    fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/" + key + "?rev="
        + docRevision;
    if (isSgReplicator2) {
      fullUrl += "&replicator2=true";
    }
    HttpPut httpPutRequest = new HttpPut(fullUrl);
    try {
      responseCode = httpExecute(httpPutRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "PUT");
    }
    Status result = getStatus(responseCode);
    if (result == Status.OK) {
      incrementLocalSequenceForUser();
      if (roudTripWrite) {
        if ((currentSequence == null) || (currentSequence.equals(""))) {
          System.err.println("Memcached failure!");
          return Status.BAD_REQUEST;
        }
        try {
          waitForDocInChangeFeed(currentSequence, key, scope, coll);
        } catch (Exception e) {
          syncronizeSequencesForUser(currentIterationUser);
          return Status.UNEXPECTED_STATE;
        }
      }
    }
    return result;
  }

  public String getLatestRevision(String key, String scope, String coll) {
    String port = (useAuth) ? portPublic : portAdmin;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/" + key;

    try {
      String response = getResponseBody(fullUrl);
      response = response.replace("},{", "}\n{");
      Pattern pattern = Pattern.compile("\\\"_rev\\\".\\\"([^\\\"]*)");
      Matcher matcher = pattern.matcher(response);
      matcher.find();
      return matcher.group(1);
    } catch (IOException e) {
      System.err.println("READ: Getting latest revision failed for " + scope + "." + coll + "." + key);
    } catch (Exception e) {
    }
    // If we cant fetch the latest revision, use one stored locally
    return getRevision(getRevisonIdForKeyspace(getKeyspace(scope, coll), key));
  }

  private Status e2eUpdate(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    int responseCode;
    String port = (useAuth) ? portPublic : portAdmin;
    // assignRandomUserToCurrentIteration();
    currentIterationUser = e2euser;
    String requestBody = e2eBuildDocumentFromMap(key, values);
    String docRevision = getLatestRevision(key, scope, coll);
    if (docRevision == null) {
      System.err.println("Revision for document " + scope + "." + coll + "." + key + " not found locally");
      return Status.UNEXPECTED_STATE;
    }
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/" + key
        + "?rev=" + docRevision;
    HttpPut httpPutRequest = new HttpPut(fullUrl);
    Status result;
    int numOfRetries = 0;
    do {
      try {
        responseCode = httpExecute(httpPutRequest, requestBody);
      } catch (Exception e) {
        responseCode = handleExceptions(e, fullUrl, "PUT");
      }
      result = getStatus(responseCode);
      if (null != result && result.isOk()) {
        incrementLocalSequenceForUser();
        break;
      }
      if (++numOfRetries <= maxretry) {
        try {
          int sleepTime = (int) (retrydelay * (0.8 + 0.4 * Math.random()));
          Thread.sleep(sleepTime);
        } catch (InterruptedException e) {
          System.out
              .println("Thread interrupted...result code: " + responseCode + " result status: " + result.toString());
          break;
        }
      } else {
        System.out.println("Error updating, not retrying any more. number of attempts: " + numOfRetries +
            "Update Retry Limit: " + maxretry);
        System.out.println("last break result code: " + responseCode + " result status: " + result.toString());
        break;
      }
    } while (true);
    return result;
  }

  private Status deltaSyncUpdate(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    String docRevision = getLatestRevision(key, scope, coll);
    if (docRevision == null) {
      System.err.println("Revision for document " + scope + "." + coll + "." + key + " not found locally");
      return Status.UNEXPECTED_STATE;
    }
    int intdocRevision = Integer.parseInt((docRevision.split("-")[0]));
    if (intdocRevision > updatefieldcount) {
      return Status.OK;
    }
    String port = (useAuth) ? portPublic : portAdmin;
    String fullUrl;
    int responseCode;
    fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/" + key + "?rev="
        + docRevision;
    String responsebodymap = null;
    String requestBody = null;
    try {
      responsebodymap = getResponseBody(fullUrl);
    } catch (IOException e1) {
      e1.printStackTrace();
    }
    if (doctype.equals("simple")) {
      requestBody = buildUpdateDocument(key, responsebodymap, values);
    } else if (doctype.equals("nested")) {
      requestBody = buildUpdateNestedDoc(key, responsebodymap, values);
    }
    HttpPut httpPutRequest = new HttpPut(fullUrl);
    try {
      responseCode = httpExecute(httpPutRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "PUT");
    }
    Status result = getStatus(responseCode);
    return result;
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    if (loadMode == SG_LOAD_MODE_USERS) {
      return insertUser(table, key, values, scope, coll);
    }
    assignRandomUserToCurrentIteration(coll);
    if (deltaSync) {
      return deltaSyncInsertDocumentEndpointnt(table, key, values, scope, coll);
    } else if (e2e) {
      return e2eInsertDocument(table, key, values, scope, coll);
    } else {
      return defaultInsertDocument(table, key, values, scope, coll);
    }
  }

  @Override
  public Status delete(String table, String key) {
    return Status.NOT_IMPLEMENTED;
  }

  private Status authRandomUser() {
    String requestBody = buildAutorizationBody(currentIterationUser);
    try {
      httpAuthWithSessionCookie(requestBody);
    } catch (IOException ex) {
      return Status.ERROR;
    }
    return Status.OK;
  }

  private Status insertUser(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    String requestBody = buildUserDef();
    String fullUrl = http + getRandomHost() + ":" + portAdmin + createUserEndpoint;
    HttpPost httpPostRequest = new HttpPost(fullUrl);
    if (useCapella) {
      String auth = adminName + ":" + adminPassword;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      httpPostRequest.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    int responseCode;
    try {
      responseCode = httpExecute(httpPostRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "POST");
    }
    Status result = getStatus(responseCode);
    if (result == Status.OK) {
      incrementLocalSequenceForUser();
    }
    return result;
  }

  private Status deltaSyncInsertDocumentEndpointnt(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    String port = (useAuth) ? portPublic : portAdmin;

    String requestBody = null;
    String fullUrl;
    if (doctype.equals("simple")) {
      requestBody = buildDocumentFromMap(key, values);
    } else if (doctype.equals("nested")) {
      requestBody = buildnestedDocFromMap(key, values);
    }
    fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/";
    HttpPost httpPostRequest = new HttpPost(fullUrl);
    int responseCode;
    try {
      responseCode = httpExecute(httpPostRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "POST");
    }
    Status result = getStatus(responseCode);
    return result;
  }

  private Status e2eInsertDocument(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    currentIterationUser = e2euser;
    String documentJson = e2eBuildDocumentFromMap(key, values);

    synchronized (exportWriterLock) {
      if (exportWriter != null) {
        exportWriter.println(documentJson);
        exportWriter.flush();
        incrementLocalSequenceForUser();
        return Status.OK;
      }
    }

    String port = (useAuth) ? portPublic : portAdmin;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/";
    HttpPost httpPostRequest = new HttpPost(fullUrl);
    int responseCode;
    try {
      responseCode = httpExecute(httpPostRequest, documentJson);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "POST");
    }
    Status result = getStatus(responseCode);
    if (result == Status.OK) {
      incrementLocalSequenceForUser();
    }
    return result;
  }

  private Status defaultInsertDocument(String table, String key, Map<String, ByteIterator> values,
      String scope, String coll) {
    String port = (useAuth || useCapella) ? portPublic : portAdmin;
    String requestBody;
    String fullUrl;
    String channel = null;
    if (insertMode == SG_INSERT_MODE_BYKEY) {
      channel = getChannelNameByTotalChannels();
    } else {
      channel = getChannelForUser();
    }
    requestBody = buildDocumentWithChannel(key, values, channel);
    fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/";
    if (isSgReplicator2) {
      fullUrl += "?replicator2=true";
    }
    String currentSequence = getLocalSequenceGlobal();
    String lastSequence = getLastSequenceGlobal(scope, coll);
    String lastseq = null;
    HttpPost httpPostRequest = new HttpPost(fullUrl);
    if (useCapella) {
      assignRandomUserToCurrentIteration(coll);
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      httpPostRequest.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }

    int responseCode;
    try {
      responseCode = httpExecute(httpPostRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "POST");
    }
    Status result = getStatus(responseCode);
    if (result == Status.OK) {
      incrementLocalSequenceForUser();
      if (roudTripWrite) {
        if ((lastSequence == null) || (lastSequence.equals(""))) {
          System.err.println("Memcached failure!");
          return Status.BAD_REQUEST;
        }
        try {

          if (feedMode.equals("longpoll")) {
            lastseq = waitForDocInChangeFeed5(lastSequence, channel, key, scope, coll);
          } else {
            lastseq = waitForDocInChangeFeed3(lastSequence, channel, key, scope, coll);
          }
          incrementLocalSequenceGlobal();
          setLastSequenceGlobally(lastseq);
        } catch (Exception e) {
          System.err.println("Failed to sync lastSeq value  | lastseq : "
              + lastseq + " | fullUrl : " + fullUrl + " | lastSequence :"
              + lastSequence + " | key: " + key + " | channel" + channel);
          syncronizeSequencesForUser(currentIterationUser);
          return Status.UNEXPECTED_STATE;
        }
      }
    }
    return result;
  }

  private Status insertAccessGrantToAllCollections(String userName) {
    String requestBody = buildAccessGrantDocument(userName);
    Status result = Status.ERROR;
    for (String scope : this.scopes) {
      for (String coll : this.collections) {
        result = insertAccessGrantDoc(requestBody, scope, coll);
      }
    }
    return result;
  }

  private Status insertAccessGrantDoc(String requestBody, String scope, String coll) {
    String port = (useAuth) ? portPublic : portAdmin;
    String fullUrl;
    fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/";
    HttpPost httpPostRequest = new HttpPost(fullUrl);
    int responseCode;
    try {
      responseCode = httpExecute(httpPostRequest, requestBody);
    } catch (Exception e) {
      responseCode = handleExceptions(e, fullUrl, "POST");
    }
    return getStatus(responseCode);
  }

  private Status insertAccessGrantForCollection(String userName, String scope, String coll) {
    String requestBody = buildAccessGrantDocument(userName);
    return insertAccessGrantDoc(requestBody, scope, coll);
  }

  private String buildAccessGrantDocument(String userName) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    String agKey = "accessgrant_" + userName;
    root.put("_id", agKey);
    String accessFieldName = "access";
    String accessToFieldName = "accessTo";
    root.put(accessToFieldName, userName);
    if (channelsPerGrant == 1) {
      root.put(accessFieldName, DEFAULT_CHANNEL_PREFIX + rand.nextInt(totalChannels));
    } else {
      ArrayNode usersNode = factory.arrayNode();
      for (int i = 0; i < channelsPerGrant; i++) {
        usersNode.add(DEFAULT_CHANNEL_PREFIX + rand.nextInt(totalChannels));
      }
      root.set(accessFieldName, usersNode);
    }
    return root.toString();
  }

  private void checkForChanges(String sequenceSince, String channel,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String includeDocsParam = "include_docs=false";
    if (includeDocWhenReadingFeed) {
      includeDocsParam = "include_docs=true";
    }
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=normal&" + includeDocsParam;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = restClient.execute(request);
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! for " + changesFeedEndpoint);
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
  }

  private void checkForChangesWithLimit(String sequenceSince, String limit,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String includeDocsParam = "include_docs=false";
    if (includeDocWhenReadingFeed) {
      includeDocsParam = "include_docs=true";
    }
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&limit=" + limit + "&feed=normal&"
        + includeDocsParam;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = restClient.execute(request);
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! for " + changesFeedEndpoint);
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
  }

  private String waitForDocInChangeFeed2(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    if (deltaSync || e2e) {
      deltaSyncWaitForDocInChangeFeed2(sequenceSince, key, scope, coll);
      return null;
    } else {
      return defaultWaitForDocInChangeFeed2(sequenceSince, key, scope, coll);
    }
  }

  private String defaultWaitForDocInChangeFeed2(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + getChannelForUser();
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = null;
    boolean docFound = false;
    String lastseq = null;
    int repeatCounter = 1000;
    while (!docFound) {
      repeatCounter--;
      if (repeatCounter <= 0) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by repeatCounter for " + changesFeedEndpoint);
        throw new TimeoutException();
      }
      try {
        response = restClient.execute(request);
      } catch (java.net.SocketTimeoutException ex) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by Socket ex for " + changesFeedEndpoint
            + " " + ex.getStackTrace());
        throw new TimeoutException();
      }
      HttpEntity responseEntity = response.getEntity();
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        StringBuffer responseContent = new StringBuffer();
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            throw new TimeoutException();
          }
          if (lookForDocID(line, key)) {
            docFound = true;
            String[] arrOfstr = line.split(":", 2);
            String[] arrOfstr2 = arrOfstr[1].split(",", 2);
            lastseq = arrOfstr2[0];
          }
          responseContent.append(line);
        }
        timer.interrupt();
        stream.close();
      }
      if (requestTimedout.isSatisfied()) {
        EntityUtils.consumeQuietly(responseEntity);
        response.close();
        restClient.close();
        throw new TimeoutException();
      }
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    restClient.close();
    return lastseq;
  }

  private void deltaSyncWaitForDocInChangeFeed2(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + getChannelForUser();
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = null;
    boolean docFound = false;
    int repeatCounter = 1000;
    while (!docFound) {
      repeatCounter--;
      if (repeatCounter <= 0) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by repeatCounter for " + changesFeedEndpoint);
        throw new TimeoutException();
      }
      try {
        response = restClient.execute(request);
      } catch (java.net.SocketTimeoutException ex) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by Socket ex for " + changesFeedEndpoint
            + " " + ex.getStackTrace());
        throw new TimeoutException();
      }
      HttpEntity responseEntity = response.getEntity();
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        StringBuffer responseContent = new StringBuffer();
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            throw new TimeoutException();
          }
          if (lookForDocID(line, key)) {
            docFound = true;
          }
          responseContent.append(line);
        }
        timer.interrupt();
        stream.close();
      }
      if (requestTimedout.isSatisfied()) {
        EntityUtils.consumeQuietly(responseEntity);
        response.close();
        restClient.close();
        throw new TimeoutException();
      }
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    restClient.close();
  }

  private String waitForDocInChangeFeed3(String sequenceSince, String channel, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + channel;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth && !basicAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    if (basicAuth) {
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    CloseableHttpResponse response = null;
    boolean docFound = false;
    String lastseq = null;
    int repeatCounter = 1000;
    while (!docFound) {
      repeatCounter--;
      if (repeatCounter <= 0) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by repeatCounter for " + changesFeedEndpoint);
        throw new TimeoutException();
      }
      try {
        response = restClient.execute(request);
      } catch (java.net.SocketTimeoutException ex) {
        response.close();
        restClient.close();
        System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! by Socket ex for " + changesFeedEndpoint
            + " " + ex.getStackTrace());
        throw new TimeoutException();
      }
      HttpEntity responseEntity = response.getEntity();
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        StringBuffer responseContent = new StringBuffer();
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            throw new TimeoutException();
          }
          if (lookForDocID(line, key)) {
            docFound = true;
            String[] arrOfstr = line.split(":", 2);
            String[] arrOfstr2 = arrOfstr[1].split(",", 2);
            lastseq = arrOfstr2[0];
          }
          responseContent.append(line);
        }
        timer.interrupt();
        stream.close();
      }
      if (requestTimedout.isSatisfied()) {
        EntityUtils.consumeQuietly(responseEntity);
        response.close();
        restClient.close();
        throw new TimeoutException();
      }
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    restClient.close();
    return lastseq;
  }

  private String waitForDocInChangeFeed5(String sequenceSince, String channel, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + channel;
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth && !basicAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    if (basicAuth) {
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    CloseableHttpResponse response = null;
    String lastseq = null;
    long startTime = System.nanoTime();
    try {
      response = restClient.execute(request);
    } catch (IOException e) {
      // response is always null here, closing it only replaced the real error with an NPE
      timer.interrupt();
      System.err.println("_change Request Failed with exception " + e);
      throw e;
    }
    long endTime = System.nanoTime();
    boolean docFound = false;
    int responseCode = response.getStatusLine().getStatusCode();
    if (responseCode != 200) {
      System.err.println("responseCode not 200 for _changes request :"
          + request + " | response :" + response);
    }
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (!docFound) {
          if (requestTimedout.isSatisfied()) {
            long timetaken = endTime - startTime;
            System.err.println("change request timed out | request : " + request +
                " | response :" + response + " | responseContent :"
                + responseContent + " | line : " + line + " | start time :" + startTime
                + " | endTime: " + endTime + "  | time taken : " + timetaken);
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            timer.interrupt();
            throw new TimeoutException();
          }
          if (lookForDocID(line, key)) {
            String[] arrOfstr = line.split(":", 2);
            String[] arrOfstr2 = arrOfstr[1].split(",", 2);
            lastseq = arrOfstr2[0];
            timer.interrupt();
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            return lastseq;
          }
        }
        if (line.contains("last_seq") && !docFound) {
          String[] arrOfstr = line.split(":", 2);
          String[] arrOfstr2 = arrOfstr[1].split("\"");
          lastseq = arrOfstr2[1];
        }
        responseContent.append(line);
      }
      timer.interrupt();
      reader.close();
      stream.close();
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    if (!docFound) {
      lastseq = waitForDocInChangeFeed5(lastseq, channel, key, scope, coll);
    }
    restClient.close();
    return lastseq;
  }

  private void waitForDocInChangeFeed(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    if (deltaSync || e2e) {
      deltaSyncWaitForDocInChangeFeed(sequenceSince, key, scope, coll);
    } else {
      defaultWaitForDocInChangeFeed(sequenceSince, key, scope, coll);
    }
  }

  private void defaultWaitForDocInChangeFeed(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + getChannelForUser();
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth && !basicAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    if (basicAuth) {
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    int counter = 10;
    boolean docFound = false;
    while (!docFound) {
      counter--;
      if (counter < 0) {
        requestTimedout.isSatisfied = true;
        System.err.println(" -= waitForDocInChangeFeed -= COUNTER OUT for " + changesFeedEndpoint);
        docFound = true;
      }
      CloseableHttpResponse response = restClient.execute(request);
      HttpEntity responseEntity = response.getEntity();
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        StringBuffer responseContent = new StringBuffer();
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (lookForDocID(line, key)) {
            docFound = true;
          }
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! for " + changesFeedEndpoint);
            throw new TimeoutException();
          }
          responseContent.append(line);
        }
        timer.interrupt();
        stream.close();
      }
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    restClient.close();
  }

  private void deltaSyncWaitForDocInChangeFeed(String sequenceSince, String key,
      String scope, String coll) throws IOException {
    String port = (useAuth) ? portPublic : portAdmin;
    String changesFeedEndpoint = "_changes?since=" + sequenceSince + "&feed=" + feedMode +
        "&filter=sync_gateway/bychannel&channels=" + getChannelForUser();
    String fullUrl = http + getRandomHost() + ":" + port + documentEndpoint + getKeyspace(scope, coll) + "/"
        + changesFeedEndpoint;
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    int counter = 10;
    boolean docFound = false;
    while (!docFound) {
      counter--;
      if (counter < 0) {
        requestTimedout.isSatisfied = true;
        System.err.println(" -= waitForDocInChangeFeed -= COUNTER OUT for " + changesFeedEndpoint);
        docFound = true;
      }
      CloseableHttpResponse response = restClient.execute(request);
      HttpEntity responseEntity = response.getEntity();
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        StringBuffer responseContent = new StringBuffer();
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (lookForDocID(line, key)) {
            docFound = true;
          }
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            System.err.println(" -= waitForDocInChangeFeed -= TIMEOUT! for " + changesFeedEndpoint);
            throw new TimeoutException();
          }
          responseContent.append(line);
        }
        timer.interrupt();
        stream.close();
      }
      EntityUtils.consumeQuietly(responseEntity);
      response.close();
    }
    restClient.close();
  }

  private int httpExecute(HttpEntityEnclosingRequestBase request, String data) throws IOException {
    if (deltaSync) {
      return deltaSyncHttpExecute(request, data);
    } else if (e2e) {
      return e2eHttpExecute(request, data);
    } else {
      return defaultHttpExecute(request, data);
    }
  }

  private int defaultHttpExecute(HttpEntityEnclosingRequestBase request, String data) throws IOException {
    if (basicAuth) {
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    if (useAuth && !basicAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    InputStreamEntity reqEntity = new InputStreamEntity(new ByteArrayInputStream(data.getBytes()),
        ContentType.APPLICATION_FORM_URLENCODED);
    reqEntity.setChunked(true);
    request.setEntity(reqEntity);
    long startTime = System.nanoTime();
    CloseableHttpResponse response = restClient.execute(request);
    long endTime = System.nanoTime();
    int responseCode = response.getStatusLine().getStatusCode();
    // if (responseCode != 200 && responseCode != 201) {
    //   System.err.println("Doc Insert failed for request :" + request + "  request Code:" + responseCode);
    //   System.err.println(" response message if responseCode not 200 :" + response);
    //   System.err.println("The data is: " + data);
    // }
    HttpEntity responseEntity = response.getEntity();
    boolean responseGenericValidation = true;
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      String keyspace = request.getURI().getPath();
      while ((line = reader.readLine()) != null) {
        storeRevisions(line, keyspace);
        responseGenericValidation = validateHttpResponse(line);
        if (requestTimedout.isSatisfied()) {
          long timetaken = endTime - startTime;
          System.err.println("request timing out | request : " + request +
              " | response :" + response + " | responseContent :"
              + responseContent + " | line : " + line + " | start time :" + startTime
              + " | endTime: " + endTime + "  | time taken : " + timetaken);
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    if (!responseGenericValidation) {
      return 500;
    }
    return responseCode;
  }

  private int deltaSyncHttpExecute(HttpEntityEnclosingRequestBase request, String data) throws IOException {
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    int responseCode = 200;
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    InputStreamEntity reqEntity = new InputStreamEntity(new ByteArrayInputStream(data.getBytes()),
        ContentType.APPLICATION_FORM_URLENCODED);
    reqEntity.setChunked(true);
    request.setEntity(reqEntity);
    CloseableHttpResponse response = restClient.execute(request);
    responseCode = response.getStatusLine().getStatusCode();
    HttpEntity responseEntity = response.getEntity();
    boolean responseGenericValidation = true;
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      String keyspace = request.getURI().getPath();
      while ((line = reader.readLine()) != null) {
        storeRevisions(line, keyspace);
        responseGenericValidation = validateHttpResponse(line);
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();

    if (!responseGenericValidation) {
      return 500;
    }
    return responseCode;
  }

  private int e2eHttpExecute(HttpEntityEnclosingRequestBase request, String data) throws IOException {
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    int responseCode = 200;
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    InputStreamEntity reqEntity = new InputStreamEntity(new ByteArrayInputStream(data.getBytes()), -1);
    reqEntity.setContentType("application/json");
    reqEntity.setChunked(true);
    request.setEntity(new StringEntity(data, ContentType.APPLICATION_JSON));
    CloseableHttpResponse response = restClient.execute(request);
    responseCode = response.getStatusLine().getStatusCode();
    if (responseCode != 200 && responseCode != 201) {
      System.out.println("Update failed for request: " + request + "\nResponse Code: " + responseCode);
      System.out.println("Response message: " + response);
    }
    HttpEntity responseEntity = response.getEntity();
    boolean responseGenericValidation = true;
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      String keyspace = request.getURI().getPath();
      while ((line = reader.readLine()) != null) {
        storeRevisions(line, keyspace);
        responseGenericValidation = validateHttpResponse(line);
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();

    if (!responseGenericValidation) {
      return 500;
    }
    return responseCode;
  }

  private int httpGet(String endpoint, Map<String, ByteIterator> result) throws IOException {
    if (deltaSync || e2e) {
      return deltaSyncHttpGet(endpoint, result);
    } else {
      return defaultHttpGet(endpoint, result);
    }
  }

  private int defaultHttpGet(String endpoint, Map<String, ByteIterator> result) throws IOException {
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(endpoint);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (basicAuth) {
      String auth = currentIterationUser + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    if (useAuth && !basicAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = restClient.execute(request);
    int responseCode = response.getStatusLine().getStatusCode();
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      result.put("response", new StringByteIterator(responseContent.toString()));
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    return responseCode;
  }

  private int deltaSyncHttpGet(String endpoint, Map<String, ByteIterator> result) throws IOException {
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    int responseCode = 200;
    HttpGet request = new HttpGet(endpoint);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" + getSessionCookieByUser(currentIterationUser));
    }
    CloseableHttpResponse response = restClient.execute(request);
    responseCode = response.getStatusLine().getStatusCode();
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      result.put("response", new StringByteIterator(responseContent.toString()));
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    return responseCode;
  }

  private String httpAuthWithSessionCookie(String data) throws IOException {
    String fullUrl;
    if (useCapella) {
      fullUrl = http + getRandomHost() + ":" + portPublic + createSessionEndpoint;
    } else {
      fullUrl = http + getRandomHost() + ":" + portAdmin + createSessionEndpoint;
    }
    HttpPost request = new HttpPost(fullUrl);
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    String sessionCookie = null;
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    InputStreamEntity reqEntity = new InputStreamEntity(new ByteArrayInputStream(data.getBytes()),
        ContentType.APPLICATION_FORM_URLENCODED);
    reqEntity.setChunked(true);
    request.setEntity(reqEntity);
    CloseableHttpResponse response = null;
    try {
      response = restClient.execute(request);
    } catch (Exception e) {
      System.err.println("Error when starting session " + e);
    }
    HttpEntity responseEntity = response.getEntity();
    if (useCapella) {
      Header[] headerList = response.getAllHeaders();
      for (Header currentHeader : headerList) {
        if (currentHeader.getName().equals("Set-Cookie")) {
          String[] split = currentHeader.getValue().split("=", 2);
          String[] split2 = split[1].split(";", 2);
          sessionCookie = split2[0];
        }
      }
    } else {
      if (responseEntity != null) {
        InputStream stream = responseEntity.getContent();
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
        String line = "";
        while ((line = reader.readLine()) != null) {
          if (sessionCookie == null) {
            sessionCookie = readSessionCookie(line);
          }
          if (requestTimedout.isSatisfied()) {
            reader.close();
            stream.close();
            EntityUtils.consumeQuietly(responseEntity);
            response.close();
            restClient.close();
            throw new TimeoutException();
          }
        }
        timer.interrupt();
        stream.close();
      }
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    if (sessionCookie == null) {
      throw new IOException("No session cookie received from server");
    }
    return sessionCookie;
  }

  private int handleExceptions(Exception e, String url, String method) {
    System.err.println(new StringBuilder(method).append(" Request: ").append(url).append(" | ")
        .append(e.getClass().getName()).append(" occured | Error message: ")
        .append(e.getMessage()).toString());
    return 500;
  }

  private Status getStatus(int responseCode) {
    int rc = responseCode / 100;
    if (responseCode == 400) {
      return Status.BAD_REQUEST;
    } else if (responseCode == 200) {
      return Status.OK;
    } else if (responseCode == 201) {
      return Status.OK;
    } else if (responseCode == 401) {
      return Status.LOGIN_REQUIRED;
    } else if (responseCode == 403) {
      return Status.FORBIDDEN;
    } else if (responseCode == 404) {
      return Status.NOT_FOUND;
    } else if (responseCode == 409) {
      return Status.ERROR;
    } else if (responseCode == 423) {
      return Status.ERROR;
    } else if (responseCode == 501) {
      return Status.NOT_IMPLEMENTED;
    } else if (responseCode == 503) {
      return Status.SERVICE_UNAVAILABLE;
    } else if (rc == 5) {
      return Status.ERROR;
    }
    System.out.println("response code unhandled: " + responseCode);
    return Status.OK;
  }

  private String getRandomHost() {
    return host;
  }

  private String getResponseBody(String endpoint) throws IOException {
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    int responseCode = 200;
    HttpGet request = new HttpGet(endpoint);
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    if (useAuth) {
      request.setHeader("Cookie", "SyncGatewaySession=" +
          getSessionCookieByUser(currentIterationUser));
    }
    Map<String, Object> resultmap = new HashMap<String, Object>();
    CloseableHttpResponse response = restClient.execute(request);
    responseCode = response.getStatusLine().getStatusCode();
    HttpEntity responseEntity = response.getEntity();
    String responsestring = null;
    if (responseEntity != null) {
      responsestring = EntityUtils.toString(responseEntity, "UTF-8");
      if (requestTimedout.isSatisfied()) {
        EntityUtils.consumeQuietly(responseEntity);
        response.close();
        restClient.close();
        throw new TimeoutException();
      }
      timer.interrupt();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    return responsestring;
  }

  private String buildUpdateDocument(String key, String responsestring, Map<String, ByteIterator> values) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectMapper mapper = new ObjectMapper();
    JsonNode actualObj = null;
    try {
      actualObj = mapper.readTree(responsestring);
    } catch (JsonProcessingException e) {
      e.printStackTrace();
    } catch (IOException e) {
      e.printStackTrace();
    } catch (NullPointerException e) {
      e.printStackTrace();
    }
    ObjectNode root = factory.objectNode();
    ArrayNode channelsNode = factory.arrayNode();
    if (insertMode == SG_INSERT_MODE_BYKEY) {
      channelsNode.add(getChannelNameByKey(key));
    } else {
      channelsNode.add(getChannelForUser());
    }
    ((ObjectNode) actualObj).set("channels", channelsNode);
    String var1 = values.toString();
    for (Map.Entry<String, ByteIterator> mp : values.entrySet()) {
      ((ObjectNode) actualObj).put(mp.getKey(), var1);
    }
    return ((ObjectNode) actualObj).toString();
  }

  private String buildUpdateNestedDoc(String key, String responsestring, Map<String, ByteIterator> values) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectMapper mapper = new ObjectMapper();
    JsonNode actualObj = null;
    try {
      actualObj = mapper.readTree(responsestring);
    } catch (JsonProcessingException e) {
      e.printStackTrace();
    } catch (IOException e) {
      e.printStackTrace();
    }
    int depth = docdepth;
    ObjectNode[] valNode = new ObjectNode[docdepth + 1];
    for (int i = depth; i >= 1; i--) {
      valNode[i] = factory.objectNode();
      String levelname = "level" + Integer.toString(i) + "0";
      if (i == depth) {
        valNode[i] = (ObjectNode) actualObj.get(levelname);
      }
      if (i < depth) {
        valNode[i] = (ObjectNode) valNode[i + 1].get(levelname);
      }
    }
    ObjectNode finalValNode = factory.objectNode();
    String flevelname = null;
    for (int i = 1; i <= depth; i++) {
      String levelname = "level" + Integer.toString(i) + "0";
      if (i == 1) {
        String var1 = values.toString();
        for (Map.Entry<String, ByteIterator> mp : values.entrySet()) {
          valNode[i].put(mp.getKey(), var1);
        }
      }
      if (i > 1) {
        levelname = "level" + Integer.toString(i - 1) + "0";
        valNode[i].set(levelname, valNode[i - 1]);
      }
      levelname = "level" + Integer.toString(i) + "0";
      flevelname = levelname;
      finalValNode = valNode[i];
    }
    ((ObjectNode) actualObj).set(flevelname, finalValNode);
    return ((ObjectNode) actualObj).toString();
  }

  @SuppressWarnings("deprecation")
  private String buildnestedDocFromMap(String key, Map<String, ByteIterator> values) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    ArrayNode channelsNode = factory.arrayNode();
    values.forEach((k, v) -> {
      root.put(k, v.toString());
    });
    ObjectNode finalValNode = factory.objectNode();
    ObjectNode[] valNode = new ObjectNode[docdepth + 1];
    // String objectname = null ;
    for (int i = 1; i <= docdepth; i++) {
      valNode[i] = factory.objectNode();
      for (int j = 0; j <= values.size(); j++) {
        if (i == 1) {
          valNode[i].set("level" + Integer.toString(i) + Integer.toString(j), root);
        } else {
          valNode[i].set("level" + Integer.toString(i) + Integer.toString(j), valNode[i - 1]);
        }
      }
      finalValNode = valNode[i];
    }
    finalValNode.put("_id", key);
    return finalValNode.toString();
  }

  private String buildUserDef() {
    long id = (long) sgUserInsertCounter.nextValue();
    String userName = DEFAULT_USERNAME_PREFIX + id;
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    root.put("name", userName);
    root.put("password", password);
    ArrayNode channels = factory.arrayNode();
    String channelName;
    if (starChannel) {
      channelName = "*";
      channels.add(channelName);
    } else if ((totalChannels == totalUsers) && (channelsPerUser == 1)) {
      channelName = DEFAULT_CHANNEL_PREFIX + id;
      channels.add(channelName);
    } else {
      String[] channelsSet = getSetOfRandomChannels(channelsPerUser);
      for (int i = 0; i < channelsPerUser; i++) {
        channels.add(channelsSet[i]);
      }
      channelName = channelsSet[0];
    }
    saveChannelForUser(userName, channelName);
    // root.set("admin_channels", channels);
    root.set("collection_access", getPerCollectionAccess(channels, id));
    return root.toString();
  }

  // We need to set channels per collection when creating users.
  // This is the naive solutions that works for now.
  private ObjectNode getPerCollectionAccess(ArrayNode channels, long id) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    ObjectNode access = factory.objectNode();
    access.set("admin_channels", channels);
    for (Map.Entry<String, List<String>> entry : getCollectionsForUser(id).entrySet()) {
      ObjectNode colls = factory.objectNode();
      for (String collection : entry.getValue()) {
        colls.set(collection, access);
      }
      root.set(entry.getKey(), colls);
    }
    return root;
  }

  // Scope -> collections a user has access to. Users are created, granted access and
  // warmed up based on this, so they all need to agree on it.
  private Map<String, List<String>> getCollectionsForUser(long id) {
    Map<String, List<String>> userCollections = new LinkedHashMap<>();
    if (this.e2e) {
      // Our current e2e test only use one random user to initiate replication from
      // cblite. As such, we need the user to have access to all collections
      for (String scope : scopes) {
        userCollections.put(scope, Arrays.asList(collections));
      }
    } else {
      String scope = scopes[0]; // single named scope for now
      if (scope.equals(_DEFAULT)) {
        userCollections.put(scope, Collections.singletonList(_DEFAULT));
      } else {
        int currCollectionId = (int) (id / usersPerCollection) + 1;
        userCollections.put(scope, Collections.singletonList(COLLECTION_PREFIX + currCollectionId));
      }
    }
    return userCollections;
  }

  private int firstUserForCollection(String coll, int position) {
    if (coll.startsWith(COLLECTION_PREFIX)) {
      try {
        return (Integer.parseInt(coll.substring(COLLECTION_PREFIX.length())) - 1) * usersPerCollection;
      } catch (NumberFormatException e) {
        // not a collection-N name, fall back to its position
      }
    }
    return position * usersPerCollection;
  }

  private String buildDocumentFromMap(String key, Map<String, ByteIterator> values) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    ArrayNode channelsNode = factory.arrayNode();
    root.put("_id", key);
    if (insertMode == SG_INSERT_MODE_BYKEY) {
      channelsNode.add(getChannelNameByKey(key));
    } else {
      channelsNode.add(getChannelForUser());
    }
    root.set("channels", channelsNode);
    values.forEach((k, v) -> {
      root.put(k, v.toString());
    });
    return root.toString();
  }

  private String e2eBuildDocumentFromMap(String key, Map<String, ByteIterator> values) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    ArrayNode channelsNode = factory.arrayNode();
    root.put("_id", key);
    for (int i = 0; i < e2echannelList.length; i++) {
      channelsNode.add(e2echannelList[i]);
    }
    root.set("channels", channelsNode);
    values.forEach((k, v) -> {
      root.put(k, v.toString());
    });
    return root.toString();
  }

  private String buildDocumentWithChannel(String key, Map<String, ByteIterator> values, String channel) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    ArrayNode channelsNode = factory.arrayNode();
    root.put("_id", key);
    if (channelsPerDocument != 1) {
      String[] channelsSet = getSetOfRandomChannels(channelsPerDocument);
      for (int i = 0; i < channelsPerDocument; i++) {
        channelsNode.add(channelsSet[i]);
      }
    }
    channelsNode.add(channel);
    root.set("channels", channelsNode);
    values.forEach((k, v) -> {
      root.put(k, v.toString());
    });
    return root.toString();
  }

  private String getChannelNameByKey(String key) {
    int channelId = Math.abs(key.hashCode() % totalChannels);
    return DEFAULT_CHANNEL_PREFIX + channelId;
  }

  private String getChannelNameByTotalChannels() {
    int channelId = (int) (Math.random() * totalChannels);
    return DEFAULT_CHANNEL_PREFIX + channelId;
  }

  private String[] getSetOfRandomChannels(int noChannels) {
    String[] channels = new String[noChannels];
    int[] allChannels = new int[totalChannels];
    for (int i = 0; i < totalChannels; i++) {
      allChannels[i] = i;
    }
    shuffleArray(allChannels);
    for (int i = 0; i < noChannels; i++) {
      channels[i] = DEFAULT_CHANNEL_PREFIX + allChannels[i];
    }
    return channels;
  }

  private void shuffleArray(int[] array) {
    int index;
    for (int i = array.length - 1; i > 0; i--) {
      index = rand.nextInt(i + 1);
      if (index != i) {
        array[index] ^= array[i];
        array[i] ^= array[index];
        array[index] ^= array[i];
      }
    }
  }

  private void saveChannelForUser(String userName, String channelName) {
    memcachedClient.set("_channel_" + userName, 0, channelName);
  }

  private String getChannelForUser() {
    return memcachedClient.get("_channel_" + currentIterationUser).toString();
  }

  private void setLocalSequenceForUser(String userName, String seq) {
    memcachedClient.set("_sequenceCounter_" + userName, 0, seq);
  }

  private void setLocalSequenceGlobally(String seq) {
    memcachedClient.set("_sequenceCounterGlobal", 0, seq);
  }

  private String getLocalSequenceGlobal() {
    Object localSegObj = memcachedClient.get("_sequenceCounterGlobal");
    if (localSegObj == null) {
      setLocalSequenceGlobally(sequencestart);
      return memcachedClient.get("_sequenceCounterGlobal").toString();
    }
    return localSegObj.toString();
  }

  private void setLastSequenceGlobally(String seq) {
    memcachedClient.set("_lastsequenceCounterGlobal", 0, seq);
  }

  private void setLastSequenceChannel(String seq, String channel) {
    memcachedClient.set("_lastseq_" + channel, 0, seq);
  }

  private String getLastSequenceGlobal(String scope, String coll) {
    Object localSegObj = memcachedClient.get("_lastsequenceCounterGlobal");
    String lastseq = null;
    if (localSegObj == null) {
      try {
        lastseq = getlastSequenceFromSG();
      } catch (Exception e) {
        System.err.println(e);
      }
      setLastSequenceGlobally(lastseq);
      return memcachedClient.get("_lastsequenceCounterGlobal").toString();
    }
    return localSegObj.toString();
  }

  private String getLastSequenceChannel(String channel, String scope, String coll) {
    Object localSegObj = memcachedClient.get("_lastseq_" + channel);
    String lastseq = null;
    if (localSegObj == null) {
      try {
        lastseq = getlastSequenceFromSG();
      } catch (Exception e) {
        System.err.println(e);
      }
      setLastSequenceChannel(lastseq, channel);
      return memcachedClient.get("_lastseq_" + channel).toString();
    }
    return localSegObj.toString();
  }

  private String getlastSequenceFromSG() throws IOException {
    String fullUrl;
    if (useCapella) {
      fullUrl = http + getRandomHost() + ":" + portPublic + dbEndpoint;
    } else {
      fullUrl = http + getRandomHost() + ":" + portAdmin + dbEndpoint;
    }
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request = new HttpGet(fullUrl);
    String lastsequence = null;
    int counter = 10; // TODO: remove if not used
    if (useCapella) {
      String auth = "sg-user-0" + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    CloseableHttpResponse response = restClient.execute(request);
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        if (line.contains("update_seq")) {
          String[] arrOfstr = line.split("committed_update_seq");
          String[] arrOfstr1 = arrOfstr[1].split(":");
          String[] arrOfstr2 = arrOfstr1[1].split(",");
          lastsequence = arrOfstr2[0];
        }
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          System.err.println(" -= waitForLastSequenceInChangeFeed -= TIMEOUT! for ");
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
    return lastsequence;
  }

  private void incrementLocalSequenceGlobal() {
    memcachedClient.incr("_sequenceCounterGlobal", 1);
  }

  private String getLocalSequenceForUser(String userName) {
    Object localSegObj = memcachedClient.get("_sequenceCounter_" + userName);
    if (localSegObj == null) {
      syncronizeSequencesForUser(currentIterationUser);
      return memcachedClient.get("_sequenceCounter_" + userName).toString();
    }
    return localSegObj.toString();
  }

  private void incrementLocalSequenceForUser() {
    memcachedClient.incr("_sequenceCounter_" + currentIterationUser, 1);
  }

  private CloseableHttpClient createRestClient() {
    RequestConfig.Builder requestBuilder = RequestConfig.custom();
    requestBuilder = requestBuilder.setConnectTimeout(conTimeout);
    requestBuilder = requestBuilder.setConnectionRequestTimeout(readTimeout);
    requestBuilder = requestBuilder.setSocketTimeout(readTimeout);
    HttpClientBuilder clientBuilder = HttpClientBuilder.create().setDefaultRequestConfig(requestBuilder.build());
    // Keep connections alive and reuse them. Opening a new TCP connection per request leaves every
    // socket in TIME_WAIT on the client and exhausts the ephemeral port range
    // (java.net.BindException: Cannot assign requested address). Stale pooled connections are
    // re-validated by the pool after inactivity and retried by the retry handler.
    return clientBuilder.setConnectionManagerShared(true)
        .setMaxConnTotal(this.connMaxTotal).setMaxConnPerRoute(this.connMaxPerRoute)
        .setRetryHandler(new DefaultHttpRequestRetryHandler(2, true)).build();
  }

  private net.spy.memcached.MemcachedClient createMemcachedClient(String memHost, int memPort)
      throws Exception {
    String address = memHost + ":" + memPort;
    return new net.spy.memcached.MemcachedClient(
        new net.spy.memcached.ConnectionFactoryBuilder().setDaemon(true).setFailureMode(FailureMode.Retry).build(),
        net.spy.memcached.AddrUtil.getAddresses(address));
  }

  private void storeRevisions(String responseWithRevision, String keyspace) {
    Pattern pattern = Pattern.compile("\\\"id\\\".\\\"([^\\\"]*).*\\\"rev\\\".\\\"([^\\\"]*)");
    Matcher matcher = pattern.matcher(responseWithRevision);
    while (matcher.find()) {
      String revId = getRevisonIdForKeyspace(keyspace, matcher.group(1));
      memcachedClient.set(revId, 0, matcher.group(2));
    }
  }

  private String getRevisonIdForKeyspace(String keyspace, String id) {
    keyspace = keyspace.replace("/", "").trim();
    return keyspace + "." + id;
  }

  private String readSessionCookie(String responseWithSession) {
    Pattern pattern = Pattern.compile("\\\"session_id\\\".\\\"([^\\\"]*)");
    Matcher matcher = pattern.matcher(responseWithSession);
    if (matcher.find()) {
      return matcher.group(1);
    }
    return null;
  }

  private String readRemoteSequence(String responseWithSeq) {
    Pattern pattern = Pattern.compile("\\\"committed_update_seq\\\".([^,]*)");
    Matcher matcher = pattern.matcher(responseWithSeq);
    if (matcher.find()) {
      return matcher.group(1);
    }
    return null;
  }

  private boolean lookForDocID(String responseWithDocId, String docId) {
    responseWithDocId = responseWithDocId.replace("},{", "}\n{");
    Pattern pattern = Pattern.compile("\\\"id\\\".\\\"([^\\\"]*)");
    Matcher matcher = pattern.matcher(responseWithDocId);
    boolean found = false;
    while (matcher.find()) {
      if (matcher.group(1).equals(docId)) {
        found = true;
      }
    }
    return found;
  }

  private String getRevision(String key) {
    try {
      Object respose = memcachedClient.get(key);
      if (respose != null) {
        return memcachedClient.get(key).toString();
      }
    } catch (Exception e) {
      System.err.println(new StringBuilder("getRevision").append(" Memcached exception: ")
          .append(e.getClass().getName()).append("\n Error message: ")
          .append(e.getMessage()).toString());
    }
    return null;
  }

  private String buildAutorizationBody(String name) {
    JsonNodeFactory factory = JsonNodeFactory.instance;
    ObjectNode root = factory.objectNode();
    root.put("name", name);
    if (deltaSync || e2e || useCapella) {
      root.put("password", password);
    }
    return root.toString();
  }

  private void initAllUsers() {
    long userId = 0;
    System.out.println("Initializing sessions for all users...");
    System.err.println("Total users: " + totalUsers);
    while (userId < (totalUsers + insertUsersStart)) {
      userId = (long) sgUsersPool.nextValue() + insertUsersStart;
      if (userId < (totalUsers + insertUsersStart)) {
        String userName = DEFAULT_USERNAME_PREFIX + userId;
        Object storedSession = memcachedClient.get(userName);
        if (storedSession == null) {
          String requestBody = buildAutorizationBody(userName);
          String sessionCookie = null;
          try {
            sessionCookie = httpAuthWithSessionCookie(requestBody);
            memcachedClient.set(userName, 0, sessionCookie);
            syncLocalSequenceWithSyncGatewayForUserAndGlobally(userName);
          } catch (Exception e) {
            System.err.println("Autorization failure for user " + userName + ", exiting...");
            // System.exit(1);
          }
        }
        setLocalSequenceForUser(userName, sequencestart);
      }
    }
    setLocalSequenceGlobally(sequencestart);
  }

  private void grantAccessToAllUsers() {
    long userId = 0;
    assignRandomUserToCurrentIteration(_DEFAULT);
    while (userId < (totalUsers + insertUsersStart)) {
      userId = (long) sgAccessPool.nextValue() + insertUsersStart;
      if (userId < (totalUsers + insertUsersStart)) {
        String userName = DEFAULT_USERNAME_PREFIX + userId;
        for (Map.Entry<String, List<String>> entry : getCollectionsForUser(userId).entrySet()) {
          for (String coll : entry.getValue()) {
            insertAccessGrantForCollection(userName, entry.getKey(), coll);
          }
        }
      }
    }
  }

  private void warmupChannelCache() {
    long userId = 0;
    String port = (useAuth) ? portPublic : portAdmin;
    System.err.println("Warming up channel cache for all users on " + hosts.length + " hosts...");
    System.err.println("Total users: " + totalUsers);
    while (userId < (totalUsers + insertUsersStart)) {
      userId = (long) sgUsersWarmup.nextValue() + insertUsersStart;
      if (userId < (totalUsers + insertUsersStart)) {
        String userName = DEFAULT_USERNAME_PREFIX + userId;
        String auth = userName + ":" + password;
        byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
        String authHeader = "Basic " + new String(encodedAuth);
        List<String> keyspaces = new ArrayList<>();
        for (Map.Entry<String, List<String>> entry : getCollectionsForUser(userId).entrySet()) {
          for (String coll : entry.getValue()) {
            keyspaces.add(getKeyspace(entry.getKey(), coll));
          }
        }
        // The channel cache is per Sync Gateway node, so warm up every host rather than a random one
        for (String warmupHost : hosts) {
          for (String keyspace : keyspaces) {
            try {
              String fullUrl = http + warmupHost + ":" + port + documentEndpoint + keyspace + "/_changes";
              System.err.println("Warming up channel cache for user " + userName + " on " + fullUrl);
              HttpGet request = new HttpGet(fullUrl);
              for (int i = 0; i < headers.length; i = i + 2) {
                request.setHeader(headers[i], headers[i + 1]);
              }
              request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
              CloseableHttpResponse response = restClient.execute(request);
              System.err.println("Response code is " + response.getStatusLine().getStatusCode());
              response.close();
            } catch (Exception e) {
              System.err.println("Failed to warmup channel cache for user " + userId + " on " + warmupHost
                  + " (" + keyspace + "): " + e + ", skipping...");
            }
          }
        }
      }
    }
  }

  private void syncLocalSequenceWithSyncGatewayForUserAndGlobally(String userName) throws IOException {
    requestTimedout = new Criteria(false);
    Thread timer = new Thread(new Timer(execTimeout, requestTimedout));
    timer.start();
    HttpGet request;
    if (useCapella) {
      request = new HttpGet(http + getRandomHost() + ":" + portPublic + dbEndpoint);
    } else {
      request = new HttpGet(http + getRandomHost() + ":" + portAdmin + dbEndpoint);
    }
    if (useCapella) {
      String auth = userName + ":" + password;
      byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(Charset.forName("US-ASCII")));
      String authHeader = "Basic " + new String(encodedAuth);
      request.setHeader(HttpHeaders.AUTHORIZATION, authHeader);
    }
    for (int i = 0; i < headers.length; i = i + 2) {
      request.setHeader(headers[i], headers[i + 1]);
    }
    CloseableHttpResponse response = restClient.execute(request);
    HttpEntity responseEntity = response.getEntity();
    if (responseEntity != null) {
      InputStream stream = responseEntity.getContent();
      BufferedReader reader = new BufferedReader(new InputStreamReader(stream, "UTF-8"));
      StringBuffer responseContent = new StringBuffer();
      String line = "";
      while ((line = reader.readLine()) != null) {
        String remoteSeq = readRemoteSequence(line);
        if (remoteSeq == null) {
          throw new IOException();
        }
        setLocalSequenceForUser(userName, remoteSeq);
        setLocalSequenceGlobally(remoteSeq);
        if (requestTimedout.isSatisfied()) {
          reader.close();
          stream.close();
          EntityUtils.consumeQuietly(responseEntity);
          response.close();
          restClient.close();
          throw new TimeoutException();
        }
        responseContent.append(line);
      }
      timer.interrupt();
      stream.close();
    }
    EntityUtils.consumeQuietly(responseEntity);
    response.close();
    restClient.close();
  }

  private void syncronizeSequencesForUser(String userName) {
    try {
      syncLocalSequenceWithSyncGatewayForUserAndGlobally(userName);
    } catch (Exception e) {
      System.err.println("Failed to synchronize sequences" + e.getMessage());
    }
  }

  // Temporary workaround for user poll, will need to be refactored when we
  // support multiple named scopes
  private void assignRandomUserToCurrentIteration(String coll) {
    int start = collectionUsers.get(coll);
    currentIterationUser = DEFAULT_USERNAME_PREFIX + (start + rand.nextInt(usersPerCollection));
  }

  private String getSessionCookieByUser(String userName) throws IOException {
    Object sessionCookie = memcachedClient.get(userName);
    if (sessionCookie == null) {
      throw new IOException("No session cookie stored for user " + userName);
    }
    return sessionCookie.toString();
  }

  /**
   * Returns a {keyspace} in the form of db.scope.collection. The keyspace
   * replaces {db} for some endpoints in a multi-collection context.
   * 
   * @param scope
   * @param coll
   * @return
   */
  private String getKeyspace(String scope, String coll) {
    return this.database + "." + scope + "." + coll;
  }

  private boolean validateHttpResponse(String response) {
    Pattern pattern = Pattern.compile("error");
    Matcher matcher = pattern.matcher(response);
    if (matcher.find()) {
      return false;
    }
    return true;
  }

  class Timer implements Runnable {
    private long timeout;
    private Criteria timedout;

    public Timer(long timeout, Criteria timedout) {
      this.timedout = timedout;
      this.timeout = timeout;
    }

    @Override
    public void run() {
      try {
        Thread.sleep(timeout);
        this.timedout.setIsSatisfied(true);
      } catch (InterruptedException e) {
        // do nothing
      }
    }
  }

  class Criteria {
    private volatile boolean isSatisfied;

    public Criteria(boolean isSatisfied) {
      this.isSatisfied = isSatisfied;
    }

    public boolean isSatisfied() {
      return isSatisfied;
    }

    public void setIsSatisfied(boolean satisfied) {
      this.isSatisfied = satisfied;
    }

  }

  class TimeoutException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public TimeoutException() {
      super("HTTP Request exceeded execution time limit.");
    }
  }

  @Override
  public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
    return this.read(table, key, fields, result, _DEFAULT, _DEFAULT);
  }

  @Override
  public Status scan(String table, String startkey, int recordcount, Set<String> fields,
      Vector<HashMap<String, ByteIterator>> result) {
    return this.scan(table, startkey, recordcount, fields, result, _DEFAULT, _DEFAULT);
  }

  @Override
  public Status update(String table, String key, Map<String, ByteIterator> values) {
    return this.update(table, key, values, _DEFAULT, _DEFAULT);
  }

  @Override
  public Status insert(String table, String key, Map<String, ByteIterator> values) {
    return this.insert(table, key, values, _DEFAULT, _DEFAULT);
  }
}