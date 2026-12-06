package org.apache.flink.table.endpoint.hive.util;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.hmsauth.JdbcUsers;
import org.apache.flink.hmsauth.ProxyUserHiveCatalog;
import org.apache.flink.table.api.SqlDialect;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.catalog.hive.client.HiveShimLoader;
import org.apache.flink.table.endpoint.hive.HiveServer2Endpoint;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.gateway.api.SqlGatewayService;
import org.apache.flink.table.gateway.api.session.SessionEnvironment;
import org.apache.flink.table.gateway.api.session.SessionHandle;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hive.service.rpc.thrift.TOpenSessionReq;
import org.apache.hive.service.rpc.thrift.TOpenSessionResp;
import org.apache.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.hive.service.rpc.thrift.TStatus;
import org.apache.hive.service.rpc.thrift.TStatusCode;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.configuration.ExecutionOptions.RUNTIME_MODE;
import static org.apache.flink.table.api.config.TableConfigOptions.TABLE_DML_SYNC;
import static org.apache.flink.table.api.config.TableConfigOptions.TABLE_SQL_DIALECT;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointVersion.HIVE_CLI_SERVICE_PROTOCOL_V10;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointVersion.valueOf;

/**
 * HiveServer2 endpoint that keeps the JDBC user as the HMS subject.
 *
 * <p>Flink's built-in endpoint ignores {@code TOpenSessionReq.username} and opens {@code
 * HiveCatalog} as the process Kerberos principal. This subclass builds a {@link
 * ProxyUserHiveCatalog} for that username instead.
 */
public class JdbcProxyHiveServer2Endpoint extends HiveServer2Endpoint {

    private static final Logger LOG = LoggerFactory.getLogger(JdbcProxyHiveServer2Endpoint.class);
    private static final TStatus OK_STATUS = new TStatus(TStatusCode.SUCCESS_STATUS);

    private final SqlGatewayService service;
    private final String catalogName;
    private final HiveConf hiveConf;
    private final @Nullable String defaultDatabase;
    private final String moduleName;

    public JdbcProxyHiveServer2Endpoint(
            SqlGatewayService service,
            InetSocketAddress socketAddress,
            long maxMessageSize,
            int requestTimeoutMs,
            int backOffSlotLengthMs,
            int minWorkerThreads,
            int maxWorkerThreads,
            Duration workerKeepAliveTime,
            String catalogName,
            HiveConf hiveConf,
            @Nullable String defaultDatabase,
            String moduleName) {
        super(
                service,
                socketAddress,
                maxMessageSize,
                requestTimeoutMs,
                backOffSlotLengthMs,
                minWorkerThreads,
                maxWorkerThreads,
                workerKeepAliveTime,
                catalogName,
                hiveConf,
                defaultDatabase,
                moduleName);
        this.service = service;
        this.catalogName = catalogName;
        this.hiveConf = hiveConf;
        this.defaultDatabase = defaultDatabase;
        this.moduleName = moduleName;
    }

    @Override
    public TOpenSessionResp OpenSession(TOpenSessionReq request) throws TException {
        LOG.debug("Client protocol version: {}.", request.getClient_protocol());
        TOpenSessionResp resp = new TOpenSessionResp();
        try {
            TProtocolVersion clientProtocol = request.getClient_protocol();
            org.apache.flink.table.endpoint.hive.HiveServer2EndpointVersion sessionVersion =
                    valueOf(
                            TProtocolVersion.findByValue(
                                    Math.min(
                                            clientProtocol.getValue(),
                                            HIVE_CLI_SERVICE_PROTOCOL_V10.getVersion().getValue())));

            Map<String, String> originSessionConf =
                    request.getConfiguration() == null
                            ? Collections.emptyMap()
                            : request.getConfiguration();
            String jdbcUser = JdbcUsers.resolve(request.getUsername(), originSessionConf);
            LOG.info("Opening Hive catalog for JDBC user {}.", jdbcUser);

            HiveConf conf = new HiveConf(hiveConf);
            Catalog hiveCatalog =
                    new ProxyUserHiveCatalog(
                            catalogName,
                            HiveJdbcParameterUtils.getUsedDefaultDatabase(originSessionConf)
                                    .orElse(defaultDatabase),
                            conf,
                            HiveShimLoader.getHiveVersion(),
                            false,
                            jdbcUser);
            hiveCatalog.open();

            SessionEnvironment.ModuleCreator hiveModuleCreator =
                    (readableConfig, classLoader) ->
                            FactoryUtil.createModule(
                                    moduleName, Collections.emptyMap(), readableConfig, classLoader);
            Map<String, String> sessionConfig = new HashMap<>();
            sessionConfig.put(TABLE_SQL_DIALECT.key(), SqlDialect.HIVE.name());
            sessionConfig.put(RUNTIME_MODE.key(), RuntimeExecutionMode.BATCH.name());
            sessionConfig.put(TABLE_DML_SYNC.key(), "true");
            HiveJdbcParameterUtils.setVariables(conf, sessionConfig, originSessionConf);
            SessionHandle sessionHandle =
                    service.openSession(
                            SessionEnvironment.newBuilder()
                                    .setSessionEndpointVersion(sessionVersion)
                                    .registerCatalogCreator(
                                            catalogName, (readableConfig, classLoader) -> hiveCatalog)
                                    .registerModuleCreatorAtHead(moduleName, hiveModuleCreator)
                                    .setDefaultCatalog(catalogName)
                                    .addSessionConfig(sessionConfig)
                                    .build());
            resp.setStatus(OK_STATUS);
            resp.setServerProtocolVersion(sessionVersion.getVersion());
            resp.setSessionHandle(ThriftObjectConversions.toTSessionHandle(sessionHandle));
            resp.setConfiguration(service.getSessionConfig(sessionHandle));
        } catch (Throwable t) {
            LOG.error("Failed to OpenSession.", t);
            resp.setStatus(ThriftObjectConversions.toTStatus(t));
        }
        return resp;
    }
}
