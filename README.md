# Pi 投机执行与子计算复用

PatternAware、Drafter 和 Self-Speculation 提前发出工具调用，Actor 和这些调用可以互相复用经过验证的计算成果。

## 安装与配置

从源码加载扩展需要 Node.js 22.19 或更新版本。

```sh
npm ci
npm run build
pi -e /absolute/path/to/pi-speculative-action
```

在 Pi 中运行 `/speculative-action`。打开 `enabled` 可启用提前执行，`reuseEnabled` 单独控制缓存复用。全局配置放在 `<agent-dir>/speculative-action.json`，项目配置放在 `.pi/speculative-action.json`。例如下面的设置允许受控子进程自行计算并发布步骤。其余选项及默认值见[配置定义](src/config-schema.ts)。

```json
{
  "enabled": true,
  "config": {
    "subcomputation": { "exposeToControlledProcesses": true }
  }
}
```

## 接入自己的工具或后端

加载本包扩展后，用 `pi -e /absolute/path/to/speculative-tool.ts` 加载[可运行的工具示例](examples/speculative-tool.ts)。示例的两个工具共享报表计算，写文件的工具在分支提交时发布结果。覆盖同名基础工具时，先注册覆盖工具，再加载本扩展。

直接嵌入时，可向 `createSpeculativeActionHost` 传入 `config`、`trustedSteps` 或自己的 `executionSession`。公开会话类型经包的 `/core` 导出。[Host API](src/index.ts) · [会话签名](src/execution-session.ts) · [工具 API](src/speculative-tool.ts)

## 接入外部程序

在 Host 管理的工具调用中取得 `await subcomputeEnvironment()`，把 `PI_SUBCOMPUTE_SOCKET` 和 `PI_SUBCOMPUTE_CONTEXT` 传给子进程。通过 Unix socket 或 Windows named pipe 逐行交换 JSON。一个令牌有效期间可以在同一连接上连续计算多个步骤。

- **客户端计算**。先发送 `compute`，提交命名空间、键和已知输入。`hit` 直接返回结果。`miss` 返回步骤令牌与快照元数据，需要内容时带上 `includeInputContent: true`。发现更多输入时，发送 `observe` 并等待 `observed` 后读取。用同一令牌 `publish` 结果。可运行的客户端见 [JavaScript](test/subcompute-client.mjs) 和 [Python](test/subcompute-client.py)。
- **宿主计算**。注册受信步骤后，用 `compute` 提交 `inputDigest`。收到 `input` 时发送原始字节，解码 `hit` 或 `published` 后发送 `consumed`，等待 `ready`。默认存储按工作区隔离。配置解析示例展示了何时可以跨工作区共享。[受信步骤示例](examples/config-parsing.ts)

Linux 上可用 `subcomputation.pythonImports: false` 关闭 Python 源码编译适配。自定义 uv 或 pyenv 安装可通过 `UV_PYTHON_INSTALL_DIR` 或 `PYENV_ROOT` 指定。

## Linux 进程复用

在 Linux 原生文件系统上构建。执行域需要 cgroup v2、内核 BTF、eBPF tracing/kprobe 与 `bpf_loop`。安装程序会检查构建依赖。

```sh
npm run setup:linux
sudo ~/.local/bin/pi-speculative-domain --user "$(id -u)" env PATH="$PATH" "$(command -v pi)"
```

子进程观测另需合格的 `PI_SPEC_HELD_EXEC_OBSERVER`。编译参数在 `config.nativeBuild`；修改后将底层配置保存为 JSON，执行 `npm run setup:linux -- --config /path/to/config.json` 再重启执行域。[安装与诊断脚本](src/setup-linux-process-backend.mjs)

## Windows 文件资源复用

对象租约助手使用 Python 3。可通过 `filesystem.windowsObjectLeaseCommand` 选择解释器，例如 `["py", "-3"]`。助手不可用时普通文件工具仍可执行。[Windows 文件测试](test/filesystem-lease.test.ts)

## 验证

```sh
npm run check
npm run bench:check
npm test -- --maxWorkers=1 --no-file-parallelism
```

[运行基准与读取报告](bench/README.md) · [历史变更](CHANGELOG.md)
