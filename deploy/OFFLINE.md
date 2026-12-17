# Linux x86_64 离线验收包

在解压后的项目根目录运行。使用打包的 Debian 12 镜像无需在线拉取依赖。也可以直接运行 `target/linux/hive` 和 `target/linux/hive-service`。镜像和服务为单机验收版本，安全配置见 [运维手册](README.md)。

```sh
sha256sum -c SHA256SUMS
docker image load -i hive-rust.docker.tar
export HIVE_IMAGE=hive-rust:verified-7c94f026
docker run --rm --network none "$HIVE_IMAGE" --version
```

准备服务端证书、客户端信任根和授权策略后才能启动 Compose。包内不包含身份凭证。默认端口仅发布到本机回环地址。

```sh
export HIVE_TLS_DIR=/etc/hive-rust/server
docker compose -p hive-rust -f deploy/compose.yaml up -d --wait
docker compose -p hive-rust -f deploy/compose.yaml ps
```

查看 [验证与性能报告](../compat/4.2.1/benchmark.md)。包内包含源码和锁文件，从源码重编译时需要 Rust 依赖源。独立客户端测试依赖另行安装。
