---
title: 快速上手
---

本指南以默认的 **Linux + Firecracker** 模式演示一条完整闭环：启动 `bowld`、拉取镜像、创建沙箱、执行命令、提交更改、派生分支，最后清理资源。

## 前置条件

- Go `1.26.5`（用于源码构建 `bowl` 与 `bowld`）
- 可访问的 **PostgreSQL** 实例
- Linux 宿主机及 `firecracker` 二进制与 Guest 内核镜像（`vmlinux`）
- 如需启用出站代理与密钥注入：一个 64 位十六进制（32 字节）主密钥

更完整的环境依赖与可选参数（Jailer、Ingress TLS、TAP CIDR 等）见[部署与配置](./deployment.md)。

## 1. 构建二进制

在仓库根目录构建客户端与守护进程：

```bash
go build -o ./bin/bowld ./cmd/bowld
go build -o ./bin/bowl ./cmd/bowl
```

## 2. 启动 `bowld`

导出数据库连接串和出站主密钥，然后启动守护进程（默认监听 Unix Socket `/tmp/bowl/bowld.sock`）：

```bash
export BOWL_DATABASE_URL="postgres://bowl:bowl@127.0.0.1:5432/bowl?sslmode=disable"
export BOWL_EGRESS_MASTER_KEY="$(openssl rand -hex 32)"

./bin/bowld \
  --data-dir ./data \
  --driver firecracker \
  --firecracker-bin /usr/local/bin/firecracker \
  --kernel-image /var/lib/bowl/vmlinux
```

另开终端验证健康状态：

```bash
./bin/bowl health
```

输出应包含 `driver` 为 `firecracker`、`database` 正常以及 `egress` 启用状态。

:::note

上述参数与环境变量也可以统一写入 `bowl.yaml`（参考仓库根目录 `bowl.example.yaml`），并通过 `--config <path>` 或默认搜索路径（`./bowl.yaml`、`~/.config/bowl/bowl.yaml`、`/etc/bowl/bowl.yaml`）加载；详见[部署与配置](./deployment.md)。

:::

:::tip

**非 Linux 本地开发模式（`mock`）**：在 macOS 等非 Linux 平台上，`--driver auto`（默认值）会自动回退到 `mock` 驱动，且会自动在 `<data-dir>/egress.key` 生成本地开发主密钥。你可以直接运行：

```bash
./bin/bowld --data-dir ./data --driver mock
```

`mock` 驱动仅用于控制面与卷/镜像 API 调试，不提供真实虚拟机或 TAP/eBPF 网络隔离。

:::

## 3. 拉取 OCI 镜像

```bash
./bin/bowl image pull alpine:latest
./bin/bowl image ls
```

当前仅支持匿名访问镜像仓库（无需登录私有仓库）。更多参数（如 `--platform`、`--policy`）见[镜像管理](./guide/images.md)。

## 4. 创建并运行沙箱

基于镜像一步创建新的 `rootfs` 卷并启动沙箱：

```bash
./bin/bowl sandbox create --id demo --image alpine:latest
./bin/bowl sandbox ls
```

:::note

如果计划后续为沙箱启用[入站访问](./guide/ingress.md)，请确保沙箱 ID 符合 DNS label 规范（仅小写字母、数字和连字符 `-`）。

:::

在沙箱内执行命令：

```bash
./bin/bowl sandbox exec demo -- uname -a
```

`sandbox exec` 会原样透传 Guest 的 `stdout`/`stderr` 与退出码；超时默认 `30s`，超时返回退出码 `124`。

## 5. 提交变更与派生分支

将当前沙箱的文件系统改动提交为一个版本化提交，并等待缓存构建完成：

```bash
./bin/bowl sandbox commit demo -m "initial change" --wait
```

基于该沙箱派生一个运行在新分支 `exp` 上的子沙箱：

```bash
./bin/bowl sandbox fork demo --branch exp --id demo-exp
./bin/bowl volume ls
```

查看提交历史或分支信息可参考[卷与版本控制](./guide/volumes.md)。

## 6. 在宿主机直接读写卷（可选）

不启动沙箱时，也可以直接从宿主机访问卷分支中的文件：

- **跨平台单文件读写（`bowl volume fs`）**：适合在 Linux 或 macOS 上读写单个文件或查看目录。

```bash
./bin/bowl volume fs ls <vol-id> /etc --ref main
echo "hello" | ./bin/bowl volume fs write <vol-id> /tmp/hello.txt --branch main
./bin/bowl volume commit <vol-id> --branch main -m "add hello.txt" --wait
```

- **Linux 本地目录 FUSE 挂载（`bowl volume mount`）**：在具备 `/dev/fuse` 的 Linux 客户端上，可将任意未挂给沙箱的 `data` 或 `rootfs` 卷分支挂载到本地目录直接编辑（支持 `--subpath` 与 `--ro`）：

```bash
mkdir -p /tmp/mnt-vol
./bin/bowl volume mount <vol-id> /tmp/mnt-vol --branch main
# 在另一终端读写 /tmp/mnt-vol 后，按 Ctrl+C 卸载释放租约，再执行 bowl volume commit 固化提交
```

更多挂载租约与同步零缓存说明见[卷挂载与文件操作](./guide/volume-mounts-and-fs.md)。

## 7. 清理沙箱

```bash
./bin/bowl sandbox rm demo
./bin/bowl sandbox rm demo-exp
```

:::warning

`bowl sandbox rm` **不会自动提交**沙箱内尚未提交的文件改动。如需保留变更，请在销毁前显式执行 `bowl sandbox commit`。

:::

## 下一步

- 配置生产参数、Jailer 隔离与 Ingress TLS：[部署与配置](./deployment.md)
- 了解分支、标签、合并与冲突策略：[卷与版本控制](./guide/volumes.md)
- 在宿主机 FUSE 挂载或直接读写卷文件：[卷挂载与文件操作](./guide/volume-mounts-and-fs.md)
- 为沙箱绑定出站白名单与密钥注入：[出站网络与密钥注入](./guide/egress-and-secrets.md)
- 通过子域名访问沙箱内服务：[入站访问](./guide/ingress.md)
