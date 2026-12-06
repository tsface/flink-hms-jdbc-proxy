package org.apache.flink.table.endpoint.hive;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.hive.HiveCatalog;
import org.apache.flink.table.endpoint.hive.util.JdbcProxyHiveServer2Endpoint;
import org.apache.flink.table.gateway.api.endpoint.SqlGatewayEndpoint;
import org.apache.flink.table.gateway.api.endpoint.SqlGatewayEndpointFactory;
import org.apache.flink.table.gateway.api.endpoint.SqlGatewayEndpointFactoryUtils;

import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.CATALOG_DEFAULT_DATABASE;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.CATALOG_HIVE_CONF_DIR;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.CATALOG_NAME;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.MODULE_NAME;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_HOST;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_LOGIN_BEBACKOFF_SLOT_LENGTH;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_LOGIN_TIMEOUT;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_MAX_MESSAGE_SIZE;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_PORT;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_WORKER_KEEPALIVE_TIME;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_WORKER_THREADS_MAX;
import static org.apache.flink.table.endpoint.hive.HiveServer2EndpointConfigOptions.THRIFT_WORKER_THREADS_MIN;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * SQL Gateway endpoint {@code hiveserver2-proxy}. Same options as {@code hiveserver2}, but the
 * session catalog talks to HMS as the JDBC user.
 */
public class JdbcProxyHiveServer2EndpointFactory implements SqlGatewayEndpointFactory {

    public static final String IDENTIFIER = "hiveserver2-proxy";

    @Override
    public SqlGatewayEndpoint createSqlGatewayEndpoint(Context context) {
        SqlGatewayEndpointFactoryUtils.EndpointFactoryHelper helper =
                SqlGatewayEndpointFactoryUtils.createEndpointFactoryHelper(this, context);
        ReadableConfig configuration = helper.getOptions();
        validate(configuration);
        return new JdbcProxyHiveServer2Endpoint(
                context.getSqlGatewayService(),
                getInetSocketAddress(configuration),
                checkNotNull(configuration.get(THRIFT_MAX_MESSAGE_SIZE)),
                (int) configuration.get(THRIFT_LOGIN_TIMEOUT).toMillis(),
                (int) configuration.get(THRIFT_LOGIN_BEBACKOFF_SLOT_LENGTH).toMillis(),
                configuration.get(THRIFT_WORKER_THREADS_MIN),
                configuration.get(THRIFT_WORKER_THREADS_MAX),
                configuration.get(THRIFT_WORKER_KEEPALIVE_TIME),
                configuration.get(CATALOG_NAME),
                HiveCatalog.createHiveConf(configuration.get(CATALOG_HIVE_CONF_DIR), null),
                configuration.get(CATALOG_DEFAULT_DATABASE),
                configuration.get(MODULE_NAME));
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Collections.singleton(CATALOG_HIVE_CONF_DIR);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        THRIFT_HOST,
                        THRIFT_PORT,
                        THRIFT_MAX_MESSAGE_SIZE,
                        THRIFT_LOGIN_TIMEOUT,
                        THRIFT_LOGIN_BEBACKOFF_SLOT_LENGTH,
                        THRIFT_WORKER_THREADS_MIN,
                        THRIFT_WORKER_THREADS_MAX,
                        THRIFT_WORKER_KEEPALIVE_TIME,
                        CATALOG_NAME,
                        CATALOG_DEFAULT_DATABASE,
                        MODULE_NAME));
    }

    private static InetSocketAddress getInetSocketAddress(ReadableConfig configuration) {
        Optional<String> host = configuration.getOptional(THRIFT_HOST);
        if (host.isPresent()) {
            return new InetSocketAddress(host.get(), configuration.get(THRIFT_PORT));
        }
        return new InetSocketAddress(configuration.get(THRIFT_PORT));
    }

    private static void validate(ReadableConfig configuration) {
        int port = configuration.get(THRIFT_PORT);
        if (port < 0 || port > 65535) {
            throw new ValidationException(
                    "The specified port is " + port + ", which should range from 0 to 65535.");
        }
        if (configuration.get(THRIFT_WORKER_THREADS_MIN) <= 0
                || configuration.get(THRIFT_WORKER_THREADS_MAX) <= 0) {
            throw new ValidationException("Thrift worker thread counts must be larger than 0.");
        }
    }
}
