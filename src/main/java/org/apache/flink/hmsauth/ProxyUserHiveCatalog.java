package org.apache.flink.hmsauth;

import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.hive.HiveCatalog;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.security.UserGroupInformation;

import javax.annotation.Nullable;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import java.util.Map;

/**
 * Hive catalog whose metastore calls run as the JDBC user.
 *
 * <p>The process stays logged in as the Kerberos service principal. Each call is wrapped in {@code
 * UserGroupInformation.createProxyUser(jdbcUser, loginUser)}.
 */
public class ProxyUserHiveCatalog extends HiveCatalog {

    private final String jdbcUser;
    private UserGroupInformation proxyUser;

    public ProxyUserHiveCatalog(
            String catalogName,
            @Nullable String defaultDatabase,
            @Nullable HiveConf hiveConf,
            String hiveVersion,
            boolean allowEmbedded,
            String jdbcUser) {
        super(catalogName, defaultDatabase, hiveConf, hiveVersion, allowEmbedded);
        this.jdbcUser = JdbcUsers.normalize(jdbcUser);
        if (this.jdbcUser == null) {
            throw new IllegalArgumentException("JDBC username is required.");
        }
    }

    public String getJdbcUser() {
        return jdbcUser;
    }

    @Override
    public void open() throws CatalogException {
        UserGroupInformation login = loginUser();
        JdbcUsers.rejectServiceIdentity(jdbcUser, login.getShortUserName());
        proxyUser = UserGroupInformation.createProxyUser(jdbcUser, login);
        try {
            proxyUser.doAs(
                    (PrivilegedExceptionAction<Void>)
                            () -> {
                                super.open();
                                MetastoreProxy.install(this, proxyUser);
                                return null;
                            });
        } catch (IOException e) {
            closeQuietly();
            throw new CatalogException(
                    "Failed to open Hive catalog as JDBC user " + jdbcUser, e);
        } catch (InterruptedException e) {
            closeQuietly();
            Thread.currentThread().interrupt();
            throw new CatalogException(
                    "Interrupted while opening Hive catalog as JDBC user " + jdbcUser, e);
        } catch (RuntimeException e) {
            closeQuietly();
            throw e;
        }
    }

    private void closeQuietly() {
        try {
            super.close();
        } catch (Throwable ignored) {
            // The open already failed. Keep the original error.
        }
    }

    @Override
    public void loadTable(
            Path loadPath, ObjectPath tablePath, boolean isOverwrite, boolean isSrcLocal) {
        asJdbcUser(
                () -> {
                    super.loadTable(loadPath, tablePath, isOverwrite, isSrcLocal);
                    return null;
                });
    }

    @Override
    public void loadPartition(
            Path loadPath,
            ObjectPath tablePath,
            Map<String, String> partSpec,
            boolean isOverwrite,
            boolean isSrcLocal) {
        asJdbcUser(
                () -> {
                    super.loadPartition(loadPath, tablePath, partSpec, isOverwrite, isSrcLocal);
                    return null;
                });
    }

    private void asJdbcUser(PrivilegedExceptionAction<Void> action) {
        if (proxyUser == null) {
            throw new CatalogException("Hive catalog is not open for JDBC user " + jdbcUser);
        }
        try {
            proxyUser.doAs(action);
        } catch (IOException e) {
            throw new CatalogException(
                    "Hive metastore call failed for JDBC user " + jdbcUser, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CatalogException(
                    "Interrupted during a Hive metastore call for JDBC user " + jdbcUser, e);
        }
    }

    private static UserGroupInformation loginUser() {
        try {
            return UserGroupInformation.getLoginUser();
        } catch (IOException e) {
            throw new CatalogException(
                    "The SQL Gateway must kinit the Kerberos service keytab before it can proxy a"
                            + " JDBC user to HMS.",
                    e);
        }
    }
}
