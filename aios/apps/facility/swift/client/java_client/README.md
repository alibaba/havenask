## 编译步骤：

- 1. 安装[protobuf 2.5](../../wikis/protobuf_250_install)，用于把proto文件转成java
- 2. 设置 PROTOBUF_HOME 指向含 bin/protoc 和 include 的 Protobuf 2.5 安装目录。需要时在 Maven 参数中指定 protocBin 和 dependProtoPath。
- 3. 运行mvn compile编译
- 4. 运行mvn package打包  mvn package -Dmaven.test.skip=true 跳过ut  export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:./
- 5. 上传java包


## 跑jar:
- java -Xbootclasspath/a:./protobuf-java-2.5.0.jar:./jna-4.2.1.jar:./swift_client-1.1.0.jar  com.alibaba.search.swift.perf.SwiftClientWriteReadPerf "zkPath=$SWIFT_TEST_ZK_PATH;logConfigFile=./swift_alog.conf;useFollowerAdmin=false"
- 可能存在zk地址错误与alog文件不存在问题
- 多个人同时跑topic 会相同

高级用法： client_config message_size reader_config writer_config

    java -Xbootclasspath/a:./protobuf-java-2.5.0.jar:./jna-4.2.1.jar:./swift_client-1.1.0.jar  com.alibaba.search.swift.perf.SwiftClientWriteReadPerf "zkPath=$SWIFT_TEST_ZK_PATH;logConfigFile=./swift_alog.conf;useFollowerAdmin=false" 10 topicName=sdd_test1 "topicName=sdd_test1;functionChain=HASH,hashId2partId##topicName=sdd_test2;;functionChain=HASH,hashId2partId"


 -Djna.debug_load=true  #显示加载的so
 -Djna.tmpdir=./target/  #设置临时目录

## 测试集群配置

集成测试会创建和删除主题，请只连接独立的测试集群。用 SWIFT_TEST_ZK_PATH 指定完整的 zfs:// 地址。多写入端测试还需用 SWIFT_TEST_SECOND_ZK_PATH 指定同一隔离测试集群的另一入口，两个入口必须能访问同一组测试主题。未配置时 JUnit 跳过对应集成测试。性能程序的第一个参数必须是完整的客户端配置。
