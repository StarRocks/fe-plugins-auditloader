// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.plugin.audit;

import com.starrocks.plugin.*;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.common.SqlDigestBuilder;
import com.starrocks.sql.parser.SqlParser;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/*
 * This plugin will load audit log to specified starrocks table at specified interval
 */
public class AuditLoaderPlugin extends Plugin implements AuditPlugin {
    private final static Logger LOG = LogManager.getLogger(AuditLoaderPlugin.class);

    private static final SimpleDateFormat DATETIME_FORMAT = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

    private StringBuilder auditBuffer = new StringBuilder();
    private long lastLoadTime = 0;
    private BlockingQueue<AuditEvent> auditEventQueue;
    private StarrocksStreamLoader streamLoader;
    private Thread loadThread;

    private AuditLoaderConf conf;
    private volatile boolean isClosed = false;
    private volatile boolean isInit = false;

    /**
     * 是否包含新字段 candidateMvs，如果旧版本没有该字段则值为空
     */
    private boolean candidateMvsExists;
    /**
     * 是否包含新字段 hitMVsExists，如果旧版本没有该字段则值为空
     */
    private boolean hitMVsExists;
    /**
     * 是否包含新字段 queriedRelations，如果旧版本没有该字段则值为空
     */
    private boolean queriedRelationsExists;
    /**
     * 是否包含新字段 scanStats，如果旧版本没有该字段则值为空
     */
    private boolean scanStatsExists;
    /**
     * Whether the FE's AuditEvent has errorMessage; on an FE without it the column is NULL.
     */
    private boolean errorMessageExists;

    @Override
    public void init(PluginInfo info, PluginContext ctx) throws PluginException {
        super.init(info, ctx);

        synchronized (this) {
            if (isInit) {
                return;
            }
            this.lastLoadTime = System.currentTimeMillis();

            loadConfig(ctx, info.getProperties());
            this.auditEventQueue = new LinkedBlockingQueue<>(conf.maxQueueSize);
            this.streamLoader = new StarrocksStreamLoader(conf);
            this.loadThread = new Thread(new LoadWorker(this.streamLoader), "audit loader thread");
            this.loadThread.start();

            candidateMvsExists = hasField(AuditEvent.class, "candidateMvs");
            hitMVsExists = hasField(AuditEvent.class, "hitMVs");
            queriedRelationsExists = hasField(AuditEvent.class, "queriedRelations");
            scanStatsExists = hasField(AuditEvent.class, "scanStats");
            errorMessageExists = hasField(AuditEvent.class, "errorMessage");

            isInit = true;
        }
    }

    private void loadConfig(PluginContext ctx, Map<String, String> pluginInfoProperties) throws PluginException {
        Path pluginPath = FileSystems.getDefault().getPath(ctx.getPluginPath());
        if (!Files.exists(pluginPath)) {
            throw new PluginException("plugin path does not exist: " + pluginPath);
        }

        Path confFile = pluginPath.resolve("plugin.conf");
        if (!Files.exists(confFile)) {
            throw new PluginException("plugin conf file does not exist: " + confFile);
        }

        final Properties props = new Properties();
        try (InputStream stream = Files.newInputStream(confFile)) {
            props.load(stream);
        } catch (IOException e) {
            throw new PluginException(e.getMessage());
        }

        for (Map.Entry<String, String> entry : pluginInfoProperties.entrySet()) {
            props.setProperty(entry.getKey(), entry.getValue());
        }

        final Map<String, String> properties = props.stringPropertyNames().stream()
                .collect(Collectors.toMap(Function.identity(), props::getProperty));
        conf = new AuditLoaderConf();
        conf.init(properties);
        conf.feIdentity = ctx.getFeIdentity();
    }

    @Override
    public void close() throws IOException {
        super.close();
        isClosed = true;
        if (loadThread != null) {
            try {
                loadThread.join(60000);
            } catch (InterruptedException e) {
                LOG.debug("encounter exception when closing the audit loader", e);
            }
        }
    }

    public boolean eventFilter(AuditEvent.EventType type) {
        return type == AuditEvent.EventType.AFTER_QUERY ||
                type == AuditEvent.EventType.CONNECTION;
    }

    public void exec(AuditEvent event) {
        try {
            auditEventQueue.add(event);
        } catch (Exception e) {
            // In order to ensure that the system can run normally, here we directly
            // discard the current audit_event. If this problem occurs frequently,
            // improvement can be considered.
            LOG.debug("encounter exception when putting current audit batch, discard current audit event", e);
        }
    }

    private void assembleAudit(AuditEvent event) {
        String queryType = getQueryType(event);
        int isQuery = event.isQuery ? 1 : 0;
        // Compute digest for all queries
        if (conf.enableComputeAllQueryDigest && (event.digest == null || StringUtils.isBlank(event.digest))) {
            event.digest = computeStatementDigest(event.stmt);
            LOG.debug("compute stmt digest, queryId: {} digest: {}", event.queryId, event.digest);
        }
        String candidateMvsVal = candidateMvsExists ? event.candidateMvs : "";
        String hitMVsVal = hitMVsExists ? event.hitMVs : "";
        String queriedRelationsVal = queriedRelationsExists ? getQueriedRelationsJson(event) : "null";
        String scanStatsVal = scanStatsExists ? getScanStatsJson(event) : "null";
        String errorMessageVal = errorMessageExists ? getErrorMessageJson(event) : "null";
        String content = "{\"queryId\":" + jsonString(getQueryId(queryType, event)) + "," +
                "\"timestamp\":" + jsonString(longToTimeString(event.timestamp)) + "," +
                "\"queryType\":" + jsonString(queryType) + "," +
                "\"clientIp\":" + jsonString(event.clientIp) + "," +
                "\"user\":" + jsonString(event.user) + "," +
                "\"authorizedUser\":" + jsonString(event.authorizedUser) + "," +
                "\"resourceGroup\":" + jsonString(event.resourceGroup) + "," +
                "\"catalog\":" + jsonString(event.catalog) + "," +
                "\"db\":" + jsonString(event.db) + "," +
                "\"state\":" + jsonString(event.state) + "," +
                "\"errorCode\":" + jsonString(event.errorCode) + "," +
                "\"errorMessage\":" + errorMessageVal + "," +
                "\"queryTime\":" + event.queryTime + "," +
                "\"scanBytes\":" + event.scanBytes + "," +
                "\"scanRows\":" + event.scanRows + "," +
                "\"returnRows\":" + event.returnRows + "," +
                "\"cpuCostNs\":" + event.cpuCostNs + "," +
                "\"memCostBytes\":" + event.memCostBytes + "," +
                "\"stmtId\":" + event.stmtId + "," +
                "\"isQuery\":" + isQuery + "," +
                "\"feIp\":" + jsonString(event.feIp) + "," +
                "\"stmt\":" + jsonString(truncateByBytes(event.stmt)) + "," +
                "\"digest\":" + jsonString(event.digest) + "," +
                "\"planCpuCosts\":" + jsonDouble(event.planCpuCosts) + "," +
                "\"planMemCosts\":" + jsonDouble(event.planMemCosts) + "," +
                "\"pendingTimeMs\":" + event.pendingTimeMs + "," +
                "\"candidateMVs\":" + jsonString(candidateMvsVal) + "," +
                "\"hitMvs\":" + jsonString(hitMVsVal) + "," +
                "\"QueriedRelations\":" + queriedRelationsVal + "," +
                "\"warehouse\":" + jsonString(event.warehouse) + "," +
                "\"ScanStats\":" + scanStatsVal + "}";
        if (auditBuffer.length() > 0) {
            auditBuffer.append(",");
        }
        auditBuffer.append(content);
    }

    /**
     * A JSON string literal, quotes included. The whole batch is one JSON array, so a single statement with a quote,
     * a backslash or a control character (the FE keeps a newline after each "--" comment) would otherwise make the
     * batch invalid, and StarRocks rejects the whole load. A null becomes the text "null", as before.
     */
    static String jsonString(Object value) {
        String s = String.valueOf(value);
        StringBuilder sb = new StringBuilder(s.length() + 2);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    /** NaN and infinity are not valid JSON numbers: write them as null. */
    static String jsonDouble(double value) {
        return Double.isNaN(value) || Double.isInfinite(value) ? "null" : String.valueOf(value);
    }

    private String getQueryId(String prefix, AuditEvent event) {
        return (Objects.isNull(event.queryId) || event.queryId.isEmpty()) ? prefix + "-" + UUID.randomUUID() : event.queryId;
    }

    private String getQueryType(AuditEvent event) {
        try {
            switch (event.type) {
                case CONNECTION:
                    return "connection";
                case DISCONNECTION:
                    return "disconnection";
                default:
                    return (event.queryTime > conf.qeSlowLogMs) ? "slow_query" : "query";
            }
        } catch (Exception e) {
            return (event.queryTime > conf.qeSlowLogMs) ? "slow_query" : "query";
        }
    }

    private String computeStatementDigest(String stmt) {
        List<StatementBase> stmts = SqlParser.parse(stmt, 32);
        StatementBase queryStmt = stmts.get(stmts.size() - 1);

        if (queryStmt == null) {
            return "";
        }
        String digest = SqlDigestBuilder.build(queryStmt);
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            md.reset();
            md.update(digest.getBytes());
            return Hex.encodeHexString(md.digest());
        } catch (NoSuchAlgorithmException | NullPointerException e) {
            return "";
        }
    }

    private String truncateByBytes(String str) {
        byte[] sb = str.getBytes(StandardCharsets.UTF_8);
        int maxLen = Math.min(conf.maxStmtLength, sb.length);
        if (maxLen >= sb.length) {
            return str;
        }
        Charset utf8Charset = StandardCharsets.UTF_8;
        CharsetDecoder decoder = utf8Charset.newDecoder();
        ByteBuffer buffer = ByteBuffer.wrap(sb, 0, maxLen);
        CharBuffer charBuffer = CharBuffer.allocate(maxLen);
        decoder.onMalformedInput(CodingErrorAction.IGNORE);
        decoder.decode(buffer, charBuffer, true);
        decoder.flush(charBuffer);
        return new String(charBuffer.array(), 0, charBuffer.position());
    }

    private void loadIfNecessary(StarrocksStreamLoader loader) {
        if (auditBuffer.length() < conf.maxBatchSize && System.currentTimeMillis() - lastLoadTime < conf.maxBatchIntervalSec * 1000) {
            return;
        }
        if (auditBuffer.length() == 0) {
            return;
        }

        lastLoadTime = System.currentTimeMillis();
        // begin to load
        try {
            StarrocksStreamLoader.LoadResponse response = loader.loadBatch(auditBuffer);
            LOG.debug("audit loader response: {}", response);
        } catch (Exception e) {
            LOG.error("encounter exception when putting current audit batch, discard current batch", e);
        } finally {
            // make a new string builder to receive following events.
            this.auditBuffer = new StringBuilder();
        }
    }

    private String getQueriedRelationsJson(AuditEvent event) {
        try {
            Field queriedRelationsField = AuditEvent.class.getDeclaredField("queriedRelations");
            List<String> queriedRelations = (List<String>) queriedRelationsField.get(event);
            if (queriedRelations == null || queriedRelations.isEmpty()) {
                return "null";
            }
            return "[" + queriedRelations.stream()
                    .map(AuditLoaderPlugin::jsonString)
                    .collect(Collectors.joining(",")) + "]";
        } catch (Exception e) {
            LOG.debug("encounter exception when getting queriedRelations from audit event", e);
            return "null";
        }
    }

    /**
     * The FE's message for a failed statement, empty when it succeeded. The FE has already shortened it
     * (audit_log_error_message_max_length) and redacted credentials in it; it is cut like stmt so that the row
     * always fits the column. Read by reflection: the field is newer than the FE jar this plugin compiles against.
     */
    private String getErrorMessageJson(AuditEvent event) {
        try {
            Field errorMessageField = AuditEvent.class.getDeclaredField("errorMessage");
            Object value = errorMessageField.get(event);
            if (!(value instanceof String)) {
                return "null";
            }
            return jsonString(truncateByBytes((String) value));
        } catch (Exception e) {
            LOG.debug("encounter exception when getting errorMessage from audit event", e);
            return "null";
        }
    }

    /**
     * The FE writes scanStats as a JSON object (per scan read statistics, per execution attempt).
     * It is embedded as-is so that it lands in a JSON column; anything that does not look like
     * a JSON object is dropped to keep the batch loadable.
     */
    private String getScanStatsJson(AuditEvent event) {
        try {
            Field scanStatsField = AuditEvent.class.getDeclaredField("scanStats");
            Object value = scanStatsField.get(event);
            if (!(value instanceof String)) {
                return "null";
            }
            String scanStats = ((String) value).trim();
            if (scanStats.length() < 2 || scanStats.charAt(0) != '{' || scanStats.charAt(scanStats.length() - 1) != '}') {
                return "null";
            }
            return scanStats;
        } catch (Exception e) {
            LOG.debug("encounter exception when getting scanStats from audit event", e);
            return "null";
        }
    }

    /**
     * 类中是否包含指定字段
     *
     * @param clazz
     * @param fieldName
     * @return
     */
    private boolean hasField(Class<?> clazz, String fieldName) {
        Field[] fields = clazz.getDeclaredFields();
        for (Field field : fields) {
            if (field.getName().equals(fieldName)) {
                return true;
            }
        }
        return false;
    }

    public static class AuditLoaderConf {
        public static final String PROP_MAX_BATCH_SIZE = "max_batch_size";
        public static final String PROP_MAX_BATCH_INTERVAL_SEC = "max_batch_interval_sec";
        public static final String PROP_FRONTEND_HOST_PORT = "frontend_host_port";
        public static final String PROP_USER = "user";
        public static final String PROP_PASSWORD = "password";
        public static final String PROP_DATABASE = "database";
        public static final String PROP_TABLE = "table";
        // the max stmt length to be loaded in audit table.
        public static final String MAX_STMT_LENGTH = "max_stmt_length";
        public static final String QE_SLOW_LOG_MS = "qe_slow_log_ms";
        public static final String MAX_QUEUE_SIZE = "max_queue_size";
        public static final String ENABLE_COMPUTE_ALL_QUERY_DIGEST = "enable_compute_all_query_digest";
        public static final String CONNECT_TIMEOUT = "connect_timeout";
        public static final String READ_TIMEOUT = "read_timeout";

        public static final String STREAM_LOAD_FILTER = "filter";

        public long maxBatchSize = 50 * 1024 * 1024;
        public long maxBatchIntervalSec = 60;
        public String frontendHostPort = "127.0.0.1:8030";
        public String user = "root";
        public String password = "";
        public String database = "starrocks_audit_db__";
        public String table = "starrocks_audit_tbl__";
        // the identity of FE which run this plugin
        public String feIdentity = "";
        public int maxStmtLength = 1048576;
        public int qeSlowLogMs = 5000;
        public int maxQueueSize = 1000;

        public boolean enableComputeAllQueryDigest = false;

        public int connectTimeout = 1000;
        public int readTimeout = 1000;
        public String streamLoadFilter = "";

        public static final String PROP_SECRET_KEY = "secret_key";
        public String secretKey = "";

        public void init(Map<String, String> properties) throws PluginException {
            try {
                if (properties.containsKey(PROP_MAX_BATCH_SIZE)) {
                    maxBatchSize = Long.parseLong(properties.get(PROP_MAX_BATCH_SIZE));
                }
                if (properties.containsKey(PROP_MAX_BATCH_INTERVAL_SEC)) {
                    maxBatchIntervalSec = Long.parseLong(properties.get(PROP_MAX_BATCH_INTERVAL_SEC));
                }
                if (properties.containsKey(QE_SLOW_LOG_MS)) {
                    qeSlowLogMs = Integer.parseInt(properties.get(QE_SLOW_LOG_MS));
                }
                if (properties.containsKey(PROP_FRONTEND_HOST_PORT)) {
                    frontendHostPort = properties.get(PROP_FRONTEND_HOST_PORT);
                }
                if (properties.containsKey(PROP_USER)) {
                    user = properties.get(PROP_USER);
                }
                if (properties.containsKey(PROP_PASSWORD)) {
                    password = properties.get(PROP_PASSWORD);
                }
                if (properties.containsKey(PROP_SECRET_KEY)) {
                    secretKey = properties.get(PROP_SECRET_KEY);
                    if (secretKey.getBytes(StandardCharsets.UTF_8).length > 16) {
                        throw new PluginException("the maximum length of the key cannot exceed 16 bytes");
                    }
                }
                if (properties.containsKey(PROP_DATABASE)) {
                    database = properties.get(PROP_DATABASE);
                }
                if (properties.containsKey(PROP_TABLE)) {
                    table = properties.get(PROP_TABLE);
                }
                if (properties.containsKey(MAX_STMT_LENGTH)) {
                    maxStmtLength = Integer.parseInt(properties.get(MAX_STMT_LENGTH));
                }
                if (properties.containsKey(MAX_QUEUE_SIZE)) {
                    maxQueueSize = Integer.parseInt(properties.get(MAX_QUEUE_SIZE));
                }
                if (properties.containsKey(ENABLE_COMPUTE_ALL_QUERY_DIGEST)) {
                    enableComputeAllQueryDigest = Boolean.parseBoolean(properties.get(ENABLE_COMPUTE_ALL_QUERY_DIGEST));
                }
                if (properties.containsKey(STREAM_LOAD_FILTER)) {
                    streamLoadFilter = properties.get(STREAM_LOAD_FILTER);
                }
                if (properties.containsKey(CONNECT_TIMEOUT)) {
                    connectTimeout = Integer.parseInt(properties.get(CONNECT_TIMEOUT));
                }
                if (properties.containsKey(READ_TIMEOUT)) {
                    readTimeout = Integer.parseInt(properties.get(READ_TIMEOUT));
                }
            } catch (Exception e) {
                throw new PluginException(e.getMessage());
            }
        }
    }

    private class LoadWorker implements Runnable {
        private StarrocksStreamLoader loader;

        public LoadWorker(StarrocksStreamLoader loader) {
            this.loader = loader;
        }

        public void run() {
            while (!isClosed) {
                try {
                    AuditEvent event = auditEventQueue.poll(5, TimeUnit.SECONDS);
                    if (event != null) {
                        assembleAudit(event);
                    }
                    loadIfNecessary(loader);
                } catch (InterruptedException ie) {
                    LOG.debug("encounter exception when loading current audit batch", ie);
                } catch (Exception e) {
                    LOG.error("run audit logger error:", e);
                }
            }
        }
    }

    public static synchronized String longToTimeString(long timeStamp) {
        if (timeStamp <= 0L) {
            return DATETIME_FORMAT.format(new Date());
        }
        return DATETIME_FORMAT.format(new Date(timeStamp));
    }

}
