# 运行与读取基准

## 本地验证

```sh
npm run build
node bench/pattern-workflows.mjs
node bench/portable-kernel.mjs
node bench/grep-captured-qualification.mjs
```

在合格的 Linux 执行域中可运行 `npm run bench:exec-boundary` 与 `npm run bench:overlay-probe`。从 Windows 验证原生 Linux checkout 的入口及环境参数见 [WSL 脚本](../scripts/wsl-verify.sh)。

## 模型任务

```sh
npm run bench:ablation -- --instance axios__axios-5316 --prepare-only
npm run bench:ablation -- --instance axios__axios-5316 --prepared-run /path/to/prepared-run --label prepared
npm run bench:suite -- --suite swe_smoke --max-turns 32 --timeout-ms 360000 --label validation
```

先在准备好的 checkout 安装任务依赖，再把其上一级目录传给 `--prepared-run`。模型请求会产生 API 费用。默认 DeepSeek 使用 `DEEPSEEK_API_KEY`。自建端点可传 `--models-file`、`--actor provider/id`、`--drafter provider/id`，通过 `--api-key-stdin` 提供同一供应方的密钥。[选项](run.ts) · [任务套件](suite.json)

`--pattern-aware --pattern-state <目录>` 加载已学模式。可先从早于评估的会话生成留出被测仓库的训练集，再使用输出目录运行模型任务。

```sh
node --import tsx bench/pattern-trace-replay.mjs --seed-for <被测仓库> --state-dir <新目录> <历史会话.session.jsonl...>
node --import tsx bench/pattern-trace-replay.mjs <不同仓库的会话.session.jsonl...>
```

## 查看结果

每次模型运行都会写入 `.events.jsonl`。中断后可用 `node --import tsx bench/run-journal.ts <日志路径>` 查看已写入的调用、参数和等待下界。补丁候选的任务测试结果需由对应项目的评测程序验证。

同一条轨迹的工具掩盖比例为已测调用的 `ΣhiddenComputeMs / ΣtoolComputeMs`。`timedCalls` 给出可用于该比例的调用数。Actor 等待时间单列在 `toolWaitMs`。计算区间、汇总与报告字段见[计时实现](../src/task-timing.ts)、[套件报告](suite-report.ts)和[日志恢复](run-journal.ts)。
