package org.apache.flink.hmsauth;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.Test;

import java.security.PrivilegedExceptionAction;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JdbcUsersTest {

    @Test
    void usesJdbcUsernameRatherThanAKerberosPrincipal() {
        assertEquals("alice", JdbcUsers.resolve("alice", Collections.emptyMap()));
        assertEquals("alice", JdbcUsers.resolve(" alice@EXAMPLE.COM ", Collections.emptyMap()));
    }

    @Test
    void fallsBackToHiveProxyUserConf() {
        Map<String, String> conf = new HashMap<>();
        conf.put(JdbcUsers.PROXY_USER_CONF, "bob");
        assertEquals("bob", JdbcUsers.resolve(null, conf));
        assertEquals("bob", JdbcUsers.resolve("bob", conf));
    }

    @Test
    void rejectsMissingUserServicePrincipalAndConflict() {
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcUsers.resolve("  ", Collections.emptyMap()));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcUsers.resolve("flink/gateway.example.com@REALM", Collections.emptyMap()));
        Map<String, String> conf = new HashMap<>();
        conf.put(JdbcUsers.PROXY_USER_CONF, "bob");
        assertThrows(IllegalArgumentException.class, () -> JdbcUsers.resolve("alice", conf));
        assertThrows(
                IllegalArgumentException.class,
                () -> JdbcUsers.rejectServiceIdentity("flink", "flink"));
        assertNull(JdbcUsers.normalize(null));
    }

    @Test
    void proxyUserBecomesTheCurrentUser() throws Exception {
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation service = UserGroupInformation.createRemoteUser("flink");
        UserGroupInformation alice = UserGroupInformation.createProxyUser("alice", service);
        String current =
                alice.doAs(
                        (PrivilegedExceptionAction<String>)
                                () -> UserGroupInformation.getCurrentUser().getShortUserName());
        assertEquals("alice", current);
        assertEquals("flink", alice.getRealUser().getShortUserName());
    }
}
