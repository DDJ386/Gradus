# scripts/ 目录结构与功能总结

`scripts/` 是仓库的实验脚本系统，覆盖实验矩阵编排、benchmark 入口、日志解析、结果绘图和主机环境准备。脚本主要面向本地多进程实验：runner 负责按 host 数启动多个 benchmark 进程，日志写入 `results/logs/<workload>/`，parse/plot 脚本再从日志或 trace 文件生成结构化记录、图表和总结。

## 顶层脚本

- `run.py`: 通用长测和实验矩阵驱动脚本。它定义基础参数 `BASE_ARGS`、TPCC/YCSB 默认参数和参数矩阵，通过 `iter_experiment_configs()` 展开笛卡尔积配置，再在每组实验前调用 `kill_exps()`、`clear_cxl_memory()` 清理旧进程和 CXL 共享内存，最后调用 `run_tpcc()` 或 `run_ycsb()`。当前 `main()` 默认运行 YCSB 矩阵，TPCC 矩阵调用保留为注释，适合按实验需要临时调整。
- `common.py`: 跨脚本共享的日志文件名协议。`TPCC_LOG_FILE_RE` / `YCSB_LOG_FILE_RE` 解析日志文件名中的协议、host/partition/worker、workload 参数和 Gradus hotset 参数；`make_tpcc_logfile_name_template()` / `make_ycsb_logfile_name_template()` 生成 runner 写日志时使用的文件名模板。

## runners/

`runners/` 存放 benchmark 运行入口和进程管理工具。它们不解析结果，核心职责是组装 C++ benchmark 命令、创建每个 host 的日志文件，并启动多个本地进程模拟分布式节点。

- `runners/utilities.py`
  - `kill_exps()`: 使用 `pkill -9` 清理 `bench_tpcc`、`bench_ycsb`、`bench_smallbank`、`bench_tatp`。
  - `clear_cxl_memory()`: 删除 `/dev/shm/cxl_pod-*`，清理 CXL transport 共享内存文件。
  - `launch_processes()`: 为每个 host 追加 `--id=<host>`，用 `subprocess.Popen` 启动 benchmark，将 stdout/stderr 写入对应日志；等待所有进程结束，超时后发送 `SIGQUIT`。
- `runners/run_tpcc.py`: TPCC 入口。`run_tpcc()` 组装 `numactl --membind=0 ./build/bench_tpcc` 命令，传入 host/partition/thread、WAL、CXL transport、协议、query、远程比例、consistency check、Gradus hotset 等参数。日志默认写入 `results/logs/tpcc/`，文件名由 `scripts.common.make_tpcc_logfile_name_template()` 生成。作为模块直接运行时会执行两组 Gradus 短测，并支持 `--` 后的透传 benchmark 参数。
- `runners/run_ycsb.py`: YCSB 入口。`run_ycsb()` 组装 `numactl --membind=0 ./build/bench_ycsb` 命令，传入 host/partition/thread、WAL、CXL transport、协议、query、read-only/read-write/cross ratio、Zipf theta、key 数和 Gradus hotset 参数。日志默认写入 `results/logs/ycsb/`，文件名由 `scripts.common.make_ycsb_logfile_name_template()` 生成。作为模块直接运行时会执行一组 Gradus 短测，并支持 `--` 后的透传参数。
- `experiments/run/hotset_pause.py`: 在 YCSB 上扫描 key number，对比 Gradus hotset switch 是否在暂停 worker 前预计算 slot/hotset 的累计停顿时间。每组运行检查全部 host 日志，并将跨 host 的 sum/mean/max pause time 与 rebuild count 写入 `results/hotset_pause.csv`。
- `experiments/run/hotset_pause_size.py`: 固定 YCSB key number 并扫描全局 Gradus hotset size，对比启用与关闭 pre-pause preparation 时的累计停顿和单次 rebuild 停顿，结果写入 `results/hotset_pause_size.csv` 及其 aggregate 文件。
- `experiments/run/ycsb_dynamic_pause.py`: 运行长时间稳定的 YCSB Zipf 负载，在指定秒数将每个 partition 的 key 热区平移半个 key space，并提取 shift 后第一次 hotset switch 的停顿时间。

常用调用方式：

```bash
python3 -m scripts.runners.run_tpcc [--debug] -- [extra benchmark flags]
python3 -m scripts.runners.run_ycsb [--debug] -- [extra benchmark flags]
python3 -m scripts.run
```

## experiments/

`experiments/` 将正式实验拆分为 run、parse、plot 三个阶段。

- `run/parameter_sensitivity.py`: 在 TPCC 以及 YCSB 100R、95R/5W、50R/50W、100W 上对 hotset 大小、hotset 采样概率、每 host promotion 内存预算和 promotion 采样概率做单变量扫描；日志按重复轮次、负载和扫描维度隔离。
- `parse/parameter_sensitivity.py`: 按负载和预期矩阵路径生成 host、单轮和跨轮 CSV，并保留配置完整性信息。
- `plot/parameter_sensitivity.py`: 为每个负载和参数分别生成吞吐量和 abort rate 曲线，只绘制 host 和重复轮次均完整的配置。
- `run/system_scalability.py`: 在 1、2、4、8 个 host 上运行 TPCC、YCSB 50R/50W 和 YCSB 95R/5W；每个 host 固定增加 3 workers、3 partitions，并对比 Gradus、Tigon 和 Sundial。
- `parse/system_scalability.py`: 将各 host throughput 求和为系统总吞吐量，生成 host、单轮和跨轮 CSV，并标记缺 host 或缺重复轮次的配置。
- `plot/system_scalability.py`: 为三个负载分别生成 host 数对总吞吐量曲线，并输出一张组合图；不完整配置保留在 CSV 中但不进入图表。

## parse/

`parse/` 存放 logfile parse 脚本，当前主要服务 TPCC 日志。它们把 runner 生成的日志文件名和日志内容转换成 Python 记录，供绘图脚本复用。

- `parse/common.py`: 定义通用内容正则。
  - `THROUGHPUT_RE`: 从包含 `average commit:` 的行提取吞吐。
  - `ABORT_RATE_RE`: 从包含 `abort_rate:` 的行提取 abort rate。
- `parse/parse_args.py`: parse/plot 共用的简单 CLI 参数结构，默认读取 `results/logs/tpcc`，输出到 `results/figures/tpcc`。
- `parse/parse_tpcc.py`: TPCC 日志解析器。
  - `TPCCRecord`: 保存协议、host/worker/partition、host id、NewOrder/Payment 比例、Gradus hotset 参数、吞吐和 abort rate。
  - `parse_log_file()`: 先用 `TPCC_LOG_FILE_RE` 从文件名解析实验配置，再扫描日志中的 `average commit:` 和 `abort_rate:`；缺少指标或非有限数值时返回 `None`。
  - `parse_log_files()`: 遍历目录下所有文件并收集有效 `TPCCRecord`。

## plot/

`plot/` 存放结果可视化脚本，输入主要来自 `results/logs/` 和 `results/tracks/`，输出 PDF/PNG/CSV/JSON/Markdown 到 `results/figures/` 或 `results/summaries/`。

绘图脚本约束：

- 所有绘图脚本都应该首先 import `scripts.plot.common` 或从 `scripts.plot.common` import 所需对象，因为该文件包含 Matplotlib 顶层设置、输出格式、绘图风格、formatter 和共享绘图工具。
- 绘图脚本不能自己实现 logfile parse。需要解析日志时必须使用 `parse/` 下的脚本；如果现有 parse 脚本无法支持目标功能，应停下来告知维护者，由维护者决定是否修改或新增 parse 脚本。

- `plot/common.py`: Matplotlib PDF 后端、论文风格、协议颜色/marker、吞吐和 abort rate formatter，以及通用 `plot_line_chart()`。
- `plot/plot_tpcc.py`: 旧版/实验性 TPCC 绘图模块，复用 `parse.parse_tpcc` 的记录。包含固定 host 数、固定本地冲突、固定总 worker、固定 host+worker、远程比例 hotset 对比、hotset size sweep 等图表函数。文件末尾当前默认调用 `plot_remote_ratio_hotset_size_throughput()`，参数是硬编码实验配置。
- `plot/plot.py`: 较新的独立 TPCC 绘图入口，支持通过 CLI 选择 log/output 目录、协议过滤、固定 host 数、固定总 worker 和远程比例组合。它会按 host/worker/ratio 分组，优先选择 host 0 的记录代表该组，生成吞吐和 abort rate 的两栏 PDF 图。该脚本包含历史遗留的内联日志解析逻辑；后续修改解析行为前，应先按上面的约束把所需解析能力迁移到 `parse/`。
- `plot/plot_trace.py`: trace 覆盖率绘图脚本。根据 TPCC/YCSB 参数在 `results/tracks/` 下寻找 trace 目录，读取 `trace_coordinator0_worker0.csv`，按事务步长累计每张表访问过的 key 集合，计算 key coverage，并按 table 输出覆盖率随时间变化的 PDF。该脚本的 trace 目录/CSV 读取属于历史遗留的内联输入解析；后续修改解析行为前，应先确认是否需要抽到 `parse/`。

常用调用方式示例：

```bash
python3 -m scripts.plot.plot --log-dir results/logs/tpcc --output-dir results/figures/tpcc
python3 -m scripts.plot.plot_trace tpcc 8 2 16 mixed hot_occ-cold_occ --new-order-ratio 10 --payment-ratio 30
```

## host_setup/

`host_setup/` 是实验主机环境准备工具，会修改系统级 CPU、NUMA、内存和频率配置，通常需要 sudo/root 权限。它面向可重复性能实验，而不是普通 benchmark 启动流程的一部分。

- `host_setup/setup.sh`: 对外入口，参数为 `setup` 或 `restore`。
  - `setup`: 设置 host 实验环境，调整 socket 0/1 uncore 频率，关闭 SMT、KSM、NUMA balancing、THP，并设置 CPU performance governor。
  - `restore`: 恢复 SMT，并把两个 socket 的 uncore 频率恢复到 2400 MHz。
- `host_setup/cxl_global.sh`: CXL/base 实验环境的 shell 函数库。包含系统信息收集、drop caches、关闭 NMI watchdog/turbo/ASLR/swap/KSM/NUMA balancing/THP、启停 SMT、CPU online/offline、performance governor、pmqos 检查，以及 base/CXL 两种 CPU 拓扑配置检查。
- `host_setup/uncore_freq.py`: Intel uncore 频率 CLI。通过本目录下的 `pwr` 包读取 socket 信息，支持 `print` 打印当前 uncore 频率，支持 `set --freq <MHz> --socket <id>` 固定某个 socket 的 uncore min/max。
- `host_setup/pwr/`: 本地 Python power/sysfs/MSR helper 包。
  - `pwr.py`: 封装 core、CPU、system 对象，读取/设置 core 频率、EPP、C-state、uncore 频率、功耗等；底层使用 `/sys/devices/system/cpu`、`/sys/devices/virtual/powercap/intel-rapl` 和 `/dev/cpu/<core>/msr`。
  - `internal/cpuinfo.py`: 简单解析 `/proc/cpuinfo` 的 flags，用于判断 EPP 等能力。
  - `__init__.py` 文件只负责导出包内对象。

## 数据流与命名约定

1. `scripts.run` 或 `scripts.runners.run_*` 启动 `./build/bench_tpcc` / `./build/bench_ycsb`，每个 host 一个进程。
2. 日志写到 `results/logs/tpcc/` 或 `results/logs/ycsb/`，文件名编码协议、拓扑、workload 参数和 Gradus hotset 参数。
3. `parse/` 或 `plot/` 根据文件名恢复实验配置，并从日志内容提取 `average commit`、`abort_rate` 等 summary 指标。
4. `plot/` 将记录聚合为 PDF/PNG 图，部分脚本还会输出 CSV、JSON 和 Markdown summary。

修改脚本时要同步维护日志命名协议：runner 生成的文件名、`scripts.common.TPCC_LOG_FILE_RE` / `scripts.common.YCSB_LOG_FILE_RE`、以及 `parse/` 中对应解析逻辑必须保持一致，否则实验能运行但后续解析和绘图会静默漏掉记录。
