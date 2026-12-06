# Flink HMS 鉴权：Kerberos 代理 JDBC 用户

按 Flink 1.19.3 编译，适用于 1.19.x 的 SQL Gateway。不要把按 1.20 编译的 jar 放进 1.19 的 `lib`。

策略存在 Hive Metastore 里，默认用 Hive SQL Standard Authorization。Flink 不保存权限。Kerberos 只证明 SQL Gateway 这个服务账号，HMS 上的库表主体是 JDBC 连接里的用户名。

```text
JDBC user=alice
    -> SQL Gateway（keytab: flink/...）
    -> createProxyUser("alice", flink)
    -> HMS HiveMetaStoreAuthorizer
    -> GRANT / Ranger 策略里的 alice
```

官方 `hiveserver2` Endpoint 会丢掉 `TOpenSessionReq.username`，整条连接都以服务 principal 访问 HMS。本模块换成 `hiveserver2-proxy`：每个 Session 建一个 `ProxyUserHiveCatalog`，元数据 RPC 都在该 JDBC 用户的 `doAs` 里执行。

## 1. 策略存储

默认是 SQLStd，不新加 Ranger。管理员用 `conf/sqlstd/grants.sql` 把权限授给 JDBC 短名（`alice`），不要授给 `flink`。

已经有 Ranger 时，把 `conf/hms/ranger-overlay.xml` 里的 `hive.security.authorization.manager` 换进 HMS 的 `hive-site.xml`，并给 HMS 加上 `ranger-hive-plugin`。策略资源仍是 database/table，用户填 JDBC 名。

先确认发行版带了授权钩子：

```bash
jar tf $HIVE_HOME/lib/hive-exec-*.jar | grep HiveMetaStoreAuthorizer
```

没有输出就不要启用这份 HMS 配置。`HiveMetaStoreAuthorizer` 随 Hive 4 提供，Hive 3.1 只有部分发行版回移了 HIVE-21753。standalone-metastore 的默认 classpath 不含这个类，HMS 需要能加载 `hive-exec`。

## 2. HMS

1. 把 `conf/hms/hive-site.xml` 配进 HMS 并改 URI、realm、keytab。
2. 把 `conf/hadoop/core-site.xml` 配进 HMS。`hadoop.proxyuser.<短名>` 的短名是 Gateway keytab 的第一段。principal `flink/gateway.example.com@EXAMPLE.COM` 对应 `hadoop.proxyuser.flink.hosts`。
3. 重启 HMS。
4. 用 Beeline 执行 `conf/sqlstd/grants.sql`。

`flink` 配进 `hadoop.proxyuser.flink.*` 之后，Hive 会把它当成 metastore superuser，直接跳过鉴权。所以业务请求必须 `doAs` 成 JDBC 用户。服务账号不要再 `GRANT` 任何库表。

## 3. Flink SQL Gateway

Gateway 使用服务 keytab，见 `conf/flink/config.yaml`。`conf/flink/hive-site.xml` 只放 metastore 地址和 Kerberos，不要放 `hive.security.authorization.manager`。

```bash
mvn -DskipTests package
cp target/flink-hms-jdbc-proxy-1.0.0.jar $FLINK_HOME/lib/
```

`$FLINK_HOME/lib` 里还要有现有的 Hive connector。启动：

```bash
sql-gateway.sh start
```

客户端把业务用户放进 JDBC 用户字段，例如 Beeline 的 `-n alice`，或 `jdbc:hive2://gateway:10000/default` 的 user 属性。不要把用户写成带 `/` 的服务 principal。

Flink 这个 Endpoint 不做 SASL 认证，JDBC 用户名是客户端自己填的。只有你们自己的平台能连到 Gateway 时，这个名字才可信。

## 4. 验证

1. `alice`：`SHOW DATABASES` 能看到已授权的库，`DESCRIBE` 成功。
2. `bob`：列表里没有该库，直接 `DESCRIBE` 失败。
3. Gateway 日志里 OpenSession 打印的是 JDBC 用户，不是 `flink`。
4. 用服务 principal 直连 HMS 做一次 `get_table` 会跳过鉴权。这是 proxyuser 的 superuser 行为，所以平台入口必须走 `hiveserver2-proxy`。

## 5. 边界

Gateway 上的 `SHOW`、`DESCRIBE`、`CREATE`、`DROP` 以及查询编译期的 `get_table` 按 JDBC 用户判断。

作业提交到 TaskManager 之后，Flink 自带的 Hive source 会用进程里的 Kerberos 身份重新连 HMS。那个身份能跳过鉴权，所以运行期的分区列举不是按 JDBC 用户做的。编译期没通过的查询不会被提交。数据文件本身也不经过 HMS，HDFS 或对象存储还要单独授权。

Ranger 的行过滤和列脱敏发生在 HiveServer2 编译期，Flink 读文件时不会套用。
