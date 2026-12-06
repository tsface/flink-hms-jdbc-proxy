package org.apache.flink.hmsauth;

import java.util.Map;

/**
 * Turns the Hive JDBC user into the HMS authorization subject.
 *
 * <p>The Kerberos principal of the SQL Gateway is only the trusted proxy. Policies in SQLStd or
 * Ranger must name this JDBC user, not the service principal.
 */
public final class JdbcUsers {

    static final String PROXY_USER_CONF = "hive.server2.proxy.user";

    private JdbcUsers() {}

    public static String resolve(String thriftUsername, Map<String, String> configuration) {
        String fromRequest = normalize(thriftUsername);
        String fromConf =
                configuration == null ? null : normalize(configuration.get(PROXY_USER_CONF));
        if (fromRequest != null && fromConf != null && !fromRequest.equals(fromConf)) {
            throw new IllegalArgumentException(
                    "JDBC username '"
                            + fromRequest
                            + "' does not match "
                            + PROXY_USER_CONF
                            + " '"
                            + fromConf
                            + "'.");
        }
        String user = fromRequest != null ? fromRequest : fromConf;
        if (user == null) {
            throw new IllegalArgumentException(
                    "JDBC username is required. Connect with the business user, for example "
                            + "jdbc:hive2://gateway:10000/default and the JDBC user property. "
                            + "The Kerberos service principal is not the authorization subject.");
        }
        return user;
    }

    /**
     * @return a Hadoop short name, or null when the raw value is blank
     */
    public static String normalize(String raw) {
        if (raw == null) {
            return null;
        }
        String user = raw.trim();
        if (user.isEmpty()) {
            return null;
        }
        int realm = user.indexOf('@');
        if (realm >= 0) {
            if (user.indexOf('@', realm + 1) >= 0) {
                throw new IllegalArgumentException("Invalid JDBC username: " + raw);
            }
            user = user.substring(0, realm);
        }
        if (user.indexOf('/') >= 0) {
            throw new IllegalArgumentException(
                    "JDBC username must be a short name, not a Kerberos service principal: " + raw);
        }
        if (!user.matches("[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("Invalid JDBC username: " + raw);
        }
        return user;
    }

    public static void rejectServiceIdentity(String jdbcUser, String serviceShortName) {
        if (serviceShortName != null && serviceShortName.equals(jdbcUser)) {
            throw new IllegalArgumentException(
                    "JDBC user '"
                            + jdbcUser
                            + "' is the Kerberos service principal. Refusing to authorize as the"
                            + " service account, because Hive treats a proxyuser principal as a"
                            + " metastore superuser and skips authorization.");
        }
    }
}
