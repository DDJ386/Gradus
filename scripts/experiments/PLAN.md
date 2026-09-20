# Gradus 实验计划

本文档是当前实现对应的可执行实验计划。每次运行使用固定的 host/worker 拓扑、事务参数和 warmup/run 时长，并在解析阶段标记缺失 host 或未完成 run。

## 1. 实验约定

- E2E 协议：Sundial、Tigon（`PashaLog`）和 Gradus-core（`hot_2pl-cold_2pl`）。Gradus-core 包含 Ownership、Anycast 和 Hotset，但不启用 promotion；完整设计在消融实验中单独报告。
- HCR 容量：实验矩阵按字节配置 `{0, 1, 5, 10, 20, 30}` MiB。启动
  PashaLog/Gradus 时按 1:8 换算为 record budget；结果中的 `hcr_capacity`
  和 `hcr_size_bytes` 均为字节。PashaLog（Tigon）跳过 0 MiB 配置。
- 主要 workload：TPCC；YCSB 100R、95R/5W、50R/50W、100W。YCSB 默认 Zipf 0.99，TPCC 默认 NewOrder/Payment remote ratio 为 90/90。
- 主要指标：aggregate commit throughput、average transaction latency、average message wait。实验 CSV 和图表不记录或绘制 abort rate；原始 host 日志仍保留运行时诊断信息。只有在增加消息时间戳埋点后，才报告 control-message P99；不能把 average message wait 直接称为 P99。
- 正式运行建议 YCSB 60 s（warmup 50 s）、TPCC 40 s（warmup 30 s）；短测使用 10 s/5 s。
- 结果有效性：每个 host 都应有日志和 `Coordinator exits`，commit 数应非零且增长；出现 `FATAL`、`ERROR`、`Check failed` 或持续零 commit 时，该配置视为失败。

## 2. 核心实验

### E1：HCR capacity scalability

问题：HCR/Hotset 容量受限时，Gradus 是否比现有方案更稳健？

- 自变量：HCR capacity `{0, 1, 5, 10, 20, 30}` MiB（结果字段以 bytes 表示）。
- 对比：Sundial、Tigon、Gradus-core。
- 指标：throughput 为主，average transaction latency 为辅。
- 控制：同一 workload、拓扑和 transaction mix；对 Tigon 使用相同 record budget 语义。
- 解释：重点观察小容量下的退化斜率，而不是假设曲线一定单调。

### E2：Working-set scalability

问题：working set 增大而 HCR 固定时，系统是否仍能有效利用有限 hotset？

- YCSB key count：`50K, 100K, 200K, 400K, 600K`；TPCC partition：`24, 48, 72, 96`。
- HCR 固定为 2,097,152 entries。
- 对比和指标同 E1。

### E3：Feature ablation

问题：Anycast、Hotset 和 Promotion 各自贡献多少？

固定相同 workload，并使用容量充足的 8,388,608-entry HCR，依次比较：

1. Ownership；
2. Ownership + Anycast；
3. Ownership + Anycast + Hotset；
4. Ownership + Anycast + Hotset + Promotion；
5. Sundial（外部参照）。

主指标为 throughput；同时记录 promotion summary、message wait 及可获得的 ownership/消息计数。
HCR 容量不是本实验的自变量；容量不足的影响由 E1 单独评估。

### E4：Contention sweep

问题：随着跨分区或远程事务比例增加，Dual-path/Hotset 是否减少 ownership 协调？

- 负载：YCSB 50R/50W、YCSB 95R/5W 和 TPC-C。
- 自变量：`{0, 10, 25, 50, 75, 100}`；YCSB 使用 `cross_ratio`，TPC-C 同时设置 `neworder_remote_ratio` 和 `payment_remote_ratio`。YCSB 固定 Zipf 和 key count。
- 对比：Ownership-only、Ownership + Anycast、Ownership + Anycast + Hotset。
- 指标：throughput、average message wait、hotset hit ratio；若已有计数器，再报告 ownership request/invalidation per commit。
- 注意：YCSB cross-partition ratio 和 TPC-C remote ratio 都不等于 conflict ratio，也不能直接视为彼此相同的访问分布；按 workload 分图，并在论文中使用各自的精确定义。

### E5：Promotion effectiveness

问题：promotion 在何种 reuse/locality 下值得付出迁移成本？

- 优先使用可定量的 hot-subset access ratio；若暂时无法实现，则扫 Zipf theta，并将结论限定为 skew sensitivity。
- 对比：关闭 promotion 与完整 promotion；其他机制固定。
- 指标：throughput、promotion count、promoted bytes、migration traffic、useful promotion ratio/local DRAM hit ratio。
- 解释：寻找 promotion cost 被 reuse amortize 的 crossover，而不是只报告“promotion 越多越快”。

### E6：System scalability

问题：增加 host、worker 和 partition 后，系统总吞吐量能否持续扩展？

- 自变量：host 数 `{1, 2, 4, 8}`；每个 host 固定 3 workers 和 3 partitions。
- 负载：TPC-C、YCSB 50R/50W、YCSB 95R/5W；YCSB 每 partition 固定 100K keys。
- 对比：Sundial、Tigon、Gradus-core。
- HCR：全局固定为 2,097,152 entries，可被所有测试 host 数整除。
- 指标：所有 host 的 commit throughput 之和；重复实验报告均值和标准差。
- 有效性：只有 host 日志和重复轮次均完整的点才进入图表。

## 3. 辅助实验

- Hotset size：当前支持的 `{0, 8192, 32768, 131072, 524288, 2097152}` entries；报告 throughput 和 hotset coverage。
- Hotset sampling probability：`{0, .01, .05, .1, .5, 1.0}`；报告 coverage 与 sampling overhead。
- Promotion memory budget：`{0, 16, 64, 256, 512, 1024}` MiB；报告 promoted bytes 和 useful ratio。
- Promotion sampling probability：`{0, .01, .05, .1, .5, 1.0}`。
- Anycast group size：只有在确认 `cxl_worker_group_size` 的合法语义并加入消息 queue instrumentation 后再执行；它不是当前 parameter-sensitivity 脚本已有的 sweep。

## 4. 执行顺序

先运行 E1/E2 验证 E2E，再运行 E3 消融；随后执行 E4 contention 和 E5 promotion，最后运行参数敏感性。每项实验保存原始 host logs、host-level CSV、run-level CSV 和 figure，并记录失败配置，不 silently drop。

## 5. 论文图表建议

- E1/E2：throughput 主图。
- E3：分组 throughput bar chart。
- E4：contention-x 的 throughput 与 message-wait 两张图。
- E5：locality/reuse-x 的 throughput 与 promotion-usefulness 两张图。
- 参数实验：每个 sweep 一张 throughput 图，必要时配 coverage 图；不把参数变化解释为必然单调关系。
