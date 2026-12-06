package org.apache.flink.hmsauth;

import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.hive.HiveCatalog;
import org.apache.flink.table.catalog.hive.client.HiveMetastoreClientWrapper;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.security.UserGroupInformation;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.lang.reflect.UndeclaredThrowableException;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;

/**
 * Re-enters the JDBC proxy user on every metastore RPC.
 *
 * <p>The Thrift connection is created as that user, and reconnects also call {@code
 * UserGroupInformation.getCurrentUser()}. Without this wrapper a reconnect on a Gateway thread
 * would fall back to the Kerberos service principal, which Hive skips authorization for.
 */
final class MetastoreProxy {

    private MetastoreProxy() {}

    static void install(HiveCatalog catalog, UserGroupInformation proxyUser) {
        try {
            Field catalogClient = HiveCatalog.class.getDeclaredField("client");
            catalogClient.setAccessible(true);
            Object wrapper = catalogClient.get(catalog);
            if (!(wrapper instanceof HiveMetastoreClientWrapper)) {
                throw new CatalogException(
                        "HiveCatalog client is " + wrapper + ", expected HiveMetastoreClientWrapper.");
            }
            Field inner = HiveMetastoreClientWrapper.class.getDeclaredField("client");
            inner.setAccessible(true);
            IMetaStoreClient raw = (IMetaStoreClient) inner.get(wrapper);
            if (raw == null) {
                throw new CatalogException("Hive metastore client was not created.");
            }
            if (Proxy.isProxyClass(raw.getClass())) {
                return;
            }
            InvocationHandler handler = (proxy, method, args) -> invoke(proxyUser, raw, method, args);
            IMetaStoreClient proxied =
                    (IMetaStoreClient)
                            Proxy.newProxyInstance(
                                    IMetaStoreClient.class.getClassLoader(),
                                    new Class<?>[] {IMetaStoreClient.class},
                                    handler);
            inner.set(wrapper, proxied);
        } catch (CatalogException e) {
            throw e;
        } catch (ReflectiveOperationException e) {
            throw new CatalogException(
                    "Cannot bind the Hive metastore client to the JDBC user. Refusing to continue"
                            + " as the Kerberos service principal.",
                    e);
        }
    }

    private static Object invoke(
            UserGroupInformation proxyUser, IMetaStoreClient raw, Method method, Object[] args)
            throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return method.invoke(raw, args);
        }
        try {
            return proxyUser.doAs(
                    (PrivilegedExceptionAction<Object>)
                            () -> {
                                try {
                                    return method.invoke(raw, args);
                                } catch (InvocationTargetException e) {
                                    Throwable target = e.getTargetException();
                                    if (target instanceof Exception) {
                                        throw (Exception) target;
                                    }
                                    if (target instanceof Error) {
                                        throw (Error) target;
                                    }
                                    throw e;
                                }
                            });
        } catch (Throwable thrown) {
            throw unwrap(thrown);
        }
    }

    private static Throwable unwrap(Throwable thrown) {
        Throwable current = thrown;
        while (current != null) {
            if (current instanceof InvocationTargetException
                    && ((InvocationTargetException) current).getTargetException() != null) {
                current = ((InvocationTargetException) current).getTargetException();
                continue;
            }
            if ((current instanceof UndeclaredThrowableException
                            || current instanceof PrivilegedActionException)
                    && current.getCause() != null) {
                current = current.getCause();
                continue;
            }
            if (current instanceof IOException
                    && current.getCause() != null
                    && !(current.getCause() instanceof IOException)) {
                current = current.getCause();
                continue;
            }
            return current;
        }
        return thrown;
    }
}
