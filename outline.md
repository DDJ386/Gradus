# Outline

慎用加粗
2.2具体讲一下是谁这么做（引用一下）
Host A 改为 H_A
Once this entry is published 句
togging the locking bits in HCR
access data via load/store instructions
频繁访问的数据倾向于保留在HCR，
2.2 更详细的讲一下tigon怎么做
为什么要用 HWcc + SWcc 的方法，怎么做的
2.3 将罗列改为自然段

Naive Adaptation 合并，并引出两个问题。不说 Suboptimal Data Placement
challenge 1 讲一下为什么直接将 metadata 放在 NCR 不行
challenge 2 renaming
challenge 3 修改，缩短
## Background and motivation

### 什么是 CXL


### CXL pod 架构及 CXL memory 的部分 cache 一致性
1. 什么是 CXL pod 架构
2. 什么是 CXL memory 的部分 cache 一致性，为什么会有部分 cache 一致性。
引导未来机架 CXL 设想

### Distributed Database on CXL pod
现在已经有基于 CXL pod 的分布式数据库，它们的结构可以由 [图] 描述。总体来讲，它们将 CXL 作为一种 cross host sharing 的途径。数据经过 partition 被分为多个分区，并按照分区结果放到不同 host 上。当一个 host 需要访问另一个 host 的数据时，它会请求对方将数据迁移到 shared region 的 NCR 中，并且在 HCR 中创建条目以管理 NCR 中数据的 cache 一致性，随后这个 host 就可以直接访问 shared region 中的数据而无需额外的通信。通过这种方式，在提交时就无需与其他 host 进行通信，避免了传统分布式数据库中的 2PC。另外基于访问的时间局部性，之前访问过的元素在下一次访问时，有较大的可能仍停留在 shared region 中，从而可以在全程无需其他 host 协调的情况下完成访问。
然而现有的研究仅仅只将 CXL 作为主机间的共享内存使用，而海量的非共享数据仍是存放在主机本地内存中，这与我们对基于 CXL 的分离式内存架构的设想是不相符的。在分离式内存架构中，计算节点往往只有很有限的 DRAM 资源，而数据主要存储在拥有大量存储的存储节点中。因此基于 CXL 的分离式内存架构应该是像 [图] 描述的那样，数据主要存放在 CXL 内存中，类似存储节点的功能，而计算节点本身只保留少量 DRAM 用于自身运行与数据缓存。


近年来，基于CXL Pod的分布式数据库主要将CXL Pod用作高速的主机间共享基础设施，如图所示。在这些架构中，主数据按照传统的“无共享”模式在各台主机之间进行分区。当某台主机（例如主机A）需要访问由另一台主机（例如主机B）所拥有的数据时，主机B会将目标数据从本地DRAM迁移到CXL共享内存的非一致性区域（NCR），并在硬件一致性区域（HCR）中创建相应的控制元数据，以维护缓存一致性和并发控制。一旦该条目被发布，主机A即可通过内存级速度的原子操作直接访问并验证CXL内存中的共享数据，从而避免了进一步的主机间消息传递，并在事务提交时完全绕过了复杂的两阶段提交（2PC）网络协议。此外，由于时间局部性，先前访问过的数据往往会在多个事务中持续驻留在共享区域，使得后续访问无需任何主机间的协调即可完成。

### Drawbacks of Directly Applying Existing Solutions to the CXL Disaggregated Memory Architecture
直观来讲有几种方式将现有的方案应用到 CXL 分离式内存架构上：
1. 第一种是仍然按照现有方案将数据分区，分区后由于本地 DRAM 容量不足可能放不下，这时我们可以将 CXL 内存的一部分划分给 host 作为该 host 本地内存的扩展。这种方式解决了本地 DRAM 容量不足的问题，但是带来了新的问题。首先是数据冗余，对于那些原本就已经放在 CXL 扩展内存区域的数据，如果要将其分享给其他 host，就必须将其拷贝进 shared region。这时同一份数据同时在 CXL 的扩展内存区域和共享区域同时出现，造成大量冗余。另外，这样使用 CXL 进行内存扩展的方式只能机械地将数据随机摆放在本地内存或者 CXL 扩展内存，对于频繁访问的数据，如果它恰好被放在了 CXL 扩展内存区域，CXL 相对于本地 DRAM 的高延迟和低带宽就会显著拉低系统整体性能。
2. 一种更好的方案是将所有的数据都放在 CXL 内存中， 在共享数据时只需在 HCR 区域内创建条目，条目可以直接指向现有的数据，无需拷贝，因此也就不存在数据冗余。然而这样的方案仍然存在一些问题。首先是这样的方案在共享数据时仍然必须在 HCR 中创建条目以管理共享数据的 cache 一致性，然而在 HCR 大小不足以容纳所有共享数据时，想要共享新的数据就必须解除对旧数据的共享。这种方案对于 HCR 的大小以及负载本身的时间局部性要求很高。[贴一张实验图] 实验表明，当 HCR 的大小变小时，系统的性能会显著下降。另外，这种对现有方案的简单修改仍然无法充分利用主机本地的 DRAM，所有的数据访问都会集中在 CXL 上，很容易受限于 CXL 本身的带宽瓶颈。

### Our Approach and Challenges
我们设计了一种 dual path 的 sharing 路径。具体而言，对于共享的数据，我们不会无脑地全部使用 HCR 条目来进行共享，而是在运行时对访问模式进行监测，将真正频繁访问的共享数据使用 HCR 来进行共享。同时，我们在运行时检测那些从来没被共享过且本地频繁访问的数据，并将它们迁移到本地。这会引入一些 challenge。
1. sharing without HCR：由于我们只使用 HCR 共享热数据，因此我们必须设计一种机制可以高效地进行冷数据的共享。
2. hotset switch：对于任意一条数据，它可能走冷数据路径进行共享也可能走热数据进行共享，但是在任意时刻，必须保证对于任意数据，所有线程只能通过一条路径进行共享。因此我们必须保证所有现在在任意时刻看到的 hotset 都是一样的。做对、做快、开销低
3. data promotion：在运行时将数据迁移到本地会引入一些额外开销：1. 数据拷贝开销。2. 管理开销。3. 决断数据是在本地还是 CXL。由于 CXL 和本地 DRAM 的性能差距相对较小，因此如果不能很好地控制这些开销，将数据迁移到本地所带来的优势很可能会被开销所抹平。

## Design
### Overview
Figure X presents the overall architecture of Sys, an in-memory OLTP database tailored for CXL pod architectures. To navigate the tight capacity limits of Hardware Coherence Regions (HCR) while fully capitalizing on local memory performance, Sys decouples physical data placement from concurrency control through a temperature-aware dual-path sharing mechanism paired with access-driven data promotion. All primary data natively resides in CXL memory as cold data and is initially accessed via a lightweight, non-HCR Ownership protocol to conserve bounded HCR metadata. At runtime, Sys continuously monitors transaction access patterns: high-contention shared accesses are routed through an HCR-backed Hotset mechanism, while Non-shared Hot data alongside qualified Shared Hot data are dynamically promoted to host local DRAM to harness its superior latency and bandwidth advantages. By combining lightweight sharing paths with selective DRAM promotion, Sys sustains high transaction throughput under strict HCR resource constraints.
Figure X presents the overall architecture of Sys, an in-memory OLTP database designed for CXL pod architectures that natively places all primary data in CXL memory. To navigate the strict capacity constraints of Hardware Coherence Regions (HCR) while fully capitalizing on the superior latency and bandwidth of local DRAM, Sys introduces a temperature-aware dual-path sharing mechanism paired with access-driven data promotion. Under this architecture, cold and low-contention data is accessed directly in CXL memory via a lightweight, non-HCR Ownership protocol to conserve bounded HCR resources, whereas high-contention shared accesses are routed through an HCR-backed Hotset mechanism. Concurrently, Sys continuously monitors access patterns to dynamically promote Non-shared Hot data and qualified Shared Hot data into host local DRAM to harness its performance advantages. Together, these mechanisms enable Sys to sustain high transaction throughput while operating within strict HCR resource limits.
图 X 展示了 Sys 的整体架构。 作为一款专为 CXL pod 解耦内存架构设计的内存 OLTP 数据库，Sys 将所有主数据原生置于 CXL 内存中。针对硬件一致性区域（HCR）资源受限的瓶颈，并为了充分发挥本地内存的性能优势，Sys 将数据的并发共享控制与物理放置进行解耦，提出了温度感知的双路径共享机制（temperature-aware dual-path sharing）与访问驱动的数据 Promotion（access-driven data promotion）。在共享控制层面，占绝大多数的冷数据直接留在 CXL 内存中并经由轻量级的非 HCR Ownership 协议访问以避免 HCR Thrashing，仅将高争用的 Shared Hot 数据接入基于 HCR 的 Hotset 机制；在物理放置层面，Sys 在运行时实时监测访问热度，将 Non-shared Hot 数据以及满足条件的部分 Shared Hot 数据动态 Promotion 至宿主机本地 DRAM，以享受本地 DRAM 更低的访问延迟与更高的带宽，从而在有限的 HCR 资源约束下最大化系统吞吐。

```
func Access(key, mode)
    st <- GetOwnership(key)
    if ((mode == READ && st != NONE) || (mode == WRITE && st == WRITE))
        AccessRow(key)
    p <- GetPrimaryNode(key)
    SendRequest(key, mode)

func HandleReadRequest(key, req_node)
    st <- Get
```


### Ownership 机制
为什么，怎么做，有什么优化

1. Motivation & Core Principles（为什么 + 核心原则）：
   - 点明为什么非 HCR 数据需要 Ownership 机制（避免消耗 HCR 元数据）。
   - 明确 Read/Write Ownership 的不变性（Invariants）。

2. Protocol Workflow（怎么做：协议流程）：
   - Local Access Phase：本地命中直接执行。
   - Directory Handling Phase：未命中时请求 Primary Node，详细说明 read_request_handler 和 write_request_handler。

3. Optimization: Message Anycast（如何进一步加速：优化项）：
    - Finding/Problem：传统的 1-to-1 Worker ID 绑定消息机制引发的队头阻塞（Head-of-line blocking）与延迟。
    - Mechanism：Group Public Queue + Worker Private Queue 的多级分发机制。

原则：ownership 分为 read ownership 和 write ownership，拥有 ownership 的 host 可以缓存对应的数据，拥有 write ownership 的 host 可以写入对应的数据。
流程：
    read/write：尝试获取 read ownership，若没有 ownership，则向 primary node 发送请求。primary node 解决 ownership 冲突并将 ownership 赋予请求者。获取到对应 ownership 后方可继续执行 read/write 操作。
    read_request_handler：若 record 处于 shared 状态，则直接赋予请求者 read ownership。否则，向 owner 发送 invalidate 信息，成功 invalidate 后将 ownership 赋予请求者
    write_request_handler：向所有 owner 发送 invalidate 消息，当所有 owner 确认放弃 ownership 后，将 ownership 赋予请求者

### hotset 机制
整体流程：采样+周期性重建
采样过程：类似 TinyLFU，worker 线程将需要采样的 key 插入一个环形缓冲区，maintenance 线程不断从缓冲区中取出数据并维护一个 top-k 集合。维护集合的方式为：先将数据通过 count-min sketch 获取其粗略的访问计数，随后维护一个最多 k 个元素的小顶堆。
重建过程：
    1. 确定 hotset 集合：maintenance 线程将 top-k 集合拷贝进 SWcc 中的 buffer 并刷新 cache line，接着所有 host 上的 maintenance 线程经过一个同步点，确保所有 maintenance 线程都已经成功将 top-k 集合发布在 SWcc 中，随后 maintenance 线程扫描所有 buffer，合并相同元素并维护一个 top-m 的集合，这个集合即为新的 hotset。
    2. 构建 hotset：maintenance 线程首先将所有的 worker 阻塞在执行新事物之前，随后 maintenance 线程经过一个同步点确保所有 maintenance 线程都完成这一过程。随后 maintenance 线程根据 hotset 集合构建哈希表并初始化 metadata。完成后 maintenance 线程解除对 worker 线程的阻塞。

### 数据 promotion
#### 为什么需要 Promotion

Sys 将所有数据的 canonical copy 统一放在 CXL memory 中。这种设计消除了本地分区和共享副本之间的数据冗余，也使任意 host 都能直接访问同一个稳定地址，但它同时意味着大量本机访问仍会消耗 CXL 带宽并承受高于本地 DRAM 的访问延迟。尤其对于长期由同一 host 访问的 Non-shared Hot 数据，以及已经获得 read ownership、可在本机稳定读取的 Shared Hot 数据，反复访问 CXL 并没有必要。因此，Sys 使用数据 Promotion，在运行时为这些记录创建 host-local DRAM 副本，将后续 value access 从 CXL 转移到本地内存。

Promotion 的难点在于其收益并非无条件成立。相较于磁盘或远程网络，CXL 与本地 DRAM 的性能差距较小；访问采样、热度判断、内存分配、数据复制、地址选择和副本淘汰产生的开销，都可能抵消本地访问带来的收益。此外，DRAM 容量有限，频繁 promotion 和 demotion 会造成严重的数据搬移与缓存抖动；一旦记录的 ownership 发生变化，本地副本还必须在远端开始访问前完成同步或失效。设计目标因此是：以很低的在线开销识别具有持续本地复用的记录，在严格的 DRAM 预算内保存副本，并复用已有的 ownership 协议保证副本一致性，而不引入一套新的分布式一致性协议。

#### 我们如何实现 Promotion

Sys 保留 CXL 中的 canonical copy，不改变表中原有的 value pointer；Promotion 只额外分配一份 host-local DRAM copy。事务访问记录时，在 metadata latch 的保护下优先选择本地副本；若副本不存在，则直接访问 CXL value。因此，promotion 失败、DRAM 空间不足或副本被回收时，事务都可以自然回退到 CXL 路径。

对于普通 cold record，Sys 使用概率采样与 metadata 中的 `referenced` bit 实现轻量级的两阶段准入。第一次采样命中只设置 `referenced`，后续采样再次观察到该位时才尝试 promotion，从而过滤偶发访问而不维护额外的频率统计结构。候选记录必须有效、未被 row lock、没有 pending ownership 操作、尚未拥有本地副本，并且当前 host 持有该记录的 read 或 exclusive ownership。准入成功后，系统将 CXL value 复制到 DRAM，并在 metadata 中发布 `local_ptr`、promotion slot、`dirty` 和 `referenced` 状态。之后对本地副本的访问会重新设置 `referenced`，供替换策略判断近期复用。

每个 host 使用一个共享的 promotion manager 控制本地内存。管理器同时施加字节预算和 slot 数量限制，并采用有界 CLOCK 完成 cold record 的并发替换。每次准入最多扫描 `clock_scan_limit` 个 slot：近期被访问的副本会被清除 `referenced` 并获得一次 second chance；只有能够获取 metadata latch、当前未被事务使用且 ownership 仍然有效的记录才能成为 victim。若一个候选比单个 victim 更大，系统可以在一次准入中回收多个 victim；若有限扫描内无法获得足够空间，则撤销已经 claim 的 slot 并放弃本次 promotion，从而限制事务关键路径上的最坏管理开销。

Promotion 与 ownership 生命周期协同维护一致性。本地写提交只修改 DRAM copy 并设置 `dirty`。当 exclusive ownership 转为 shared ownership 时，系统先将 dirty value 写回 CXL并清除 `dirty`，但保留本地副本供后续只读访问；若之后重新获得 exclusive ownership，该副本可以直接恢复为可写副本。当本机完全失去 ownership、CLOCK 淘汰该记录或记录被删除时，系统在必要时写回 dirty value，然后释放 DRAM copy。ownership 发布导致的 demotion 会暂时保留 slot 注册，使该记录不能立即被重新 promotion；后续 CLOCK 扫描再回收这一空 slot，以抑制 ownership 抖动引起的反复复制。

Hotset record 采用更简单的只读 Promotion。读访问只有在本机已经持有对应 ownership 且通过概率采样时才创建本地副本；写或删除操作始终使用 CXL value，并在开始前直接释放本地副本，因此 hotset 副本不需要 `dirty` 或写回。Hotset 与 cold promotion 共享同一个 DRAM 字节预算，但 hotset 副本不占用 CLOCK slot；当预算不足时，管理器可以通过 CLOCK 回收 cold 副本为 hotset promotion 腾出空间。Hotset 周期性重建时，保留的 entry 转移其本地副本，被移除的 entry 则释放副本，以保证本地内存的所有权和生命周期明确。

### Transaction Execution
#### read, write and range query

#### insert and delete

### Message anycast
作为 ownership 的一项优化
发现：在当前的系统中，每一个 worker 只会与其他 host 中 worker id 相同的线程进行通信，而 worker 线程处理消息的方式是主动查看 message box，这会导致 requester 的请求无法及时得到处理。而实际上很多请求，例如 ownership 获取请求，不严格需要相同 worker id 的线程处理。相反，同一个 host 上的任何一个 worker 都可以处理来自其他 host 的任意一个 worker 的请求。因此我们引入了 message anycast 机制，使得一些 message 可以不指定唯一一个接收者，多个工作线程都可以获取并处理这类 message。
方式：将多个 worker 合并为一个 group，每个 group 有一个 public queue，每个 worker 还有一个 private queue。sender 将 message 投入目标 worker 所在的 group queue 中；worker 在处理 message 时，依次扫描 public queue 和 private queue。在扫描 public queue 时，对于每一个扫描到的 message，检查自己是否可以处理，如果不能处理，则将 message 塞入能处理这个 message 的 worker 的 private queue 中。

## Evaluation

在 evaluation 阶段，我们想要回答这样几个问题：
1. 相比于传统方案，Sys 的在不同的硬件条件，端到端性能如何
2. 相比于传统方案，Sys 的在不同的工作负载下，端到端性能如何
3. 在 Sys 的多项优化中，每一项优化起了多大的作用（消融测试）
4. Hotset switch 会对性能造成多大影响
5. Sys 会产生哪些开销，以及如何平衡开销和性能

### 端到端性能测试
Baseline: 调整后的 tigon，Sundial
Workload: TPCC，YCSB（多种不同负载）
横轴：HCR 容量 {record 数/memory size}
#### Performance of improved baselines.
我们分别在标准 TPC-C 和 两种不同读写比例的 YCSB 负载下测量了 Tigon 和 Tigon+ 的性能表现。如图所示，随着 HCR size 的减少，Tigon 在更早的地方出现明显的性能下降，这是由于 Tigon 将完整的 index 存放在 HCR 中，使得它更容易受到 HCR 容量上限的影响。在 HCR 容量充足的时候，改进后的 Tigon 仍然有着[xx]倍的优势，这则是因为优化后的 Tigon 通过 shared log 将 index 复制在了 host 本地，享受更快的访问速度。而在 HCR size 非常小的时候，Tigon+ 的性能会降到比 Tigon 更低，这是由于 Tigon+ 在频繁换入换出时需要频繁地读取 shared log 并调整 index。

#### End-to-end performance as the HCR size varies.
我们在不同的 HCR size 下测量了 TPC-C 以及三种不同读写比例的 YCSB 负载，分别是 50% 读 + 50% 写（类似 YCSB-A），95% 读 + 5% 写（类似 YCSB-B）以及 100% 读（类似 YCSB-C）。如图[] 所示，在四种负载中，当 HCR size 从 30 MB 降低到 1MB 的时候，Gradus 吞吐的下降分别比 Tigon 降低了 8.54% ~ 77.25%。这里面有两方面原因，一方面是 Sys 使用 dual-path 的 sharing 路径，使得冷数据的访问无需将 HCR 中更热数据的 metadata 逐出，避免了访问冷数据导致的热数据先被移出随后再次访问时再次被移入的 trashing。另一方面是由于 Tigon+ 使用 shared log 将 index replica 到每个 host 的 DRAM ，这更加剧了频繁换入换出情景下的性能下降。如果不考虑 shared log 带来的额外开销，Sys 相比于 Tigon，在 HCR 资源非常充足到 HCR 资源非常有限，Sys 的性能下降依然比 Tigon 小 4.81% ~ 11.29%

我们注意到 Sys 在读多写少的负载下表现的更好，在 YCSB 95% read 5% writes 的情况下，随着 HCR 容量下降，性能仅仅下降 3.66%，这是由于 Ownership 可以在不使用 HCR 的情况下进行高效的读共享，
在只读场景下，HCR 容量越小性能反而越高，这是由于 Ownership 机制原本可以将所有共享数据的所有权均共享给所有 host，并且不会发生冲突，而 hotset 机制的加入反而使得其metadata被移到了 CXL 中，因此反而更慢

#### Sensitivity to Workload Characteristics
我们评估了系统对工作负载特征变化的敏感性，如图所示，Sys 在各个负载下均表现出最优性能。
In standard TPC-C, each OrderLine in a NewOrder transaction has a 1% probability of selecting a remote warehouse as its supplying warehouse. Since each NewOrder transaction contains 10 OrderLines on average, the probability that a NewOrder transaction accesses data from a remote warehouse is approximately 10%. For Payment transactions, the customer resident warehouse is the home warehouse 85% of the time and a randomly selected remote warehouse 15% of the time.

In our experiments, we sweep the remote-access probabilities of NewOrder and Payment from 0% to 90%, denoted as \((p_N, p_P)\), where \(p_N\) represents the remote-warehouse selection probability for each OrderLine in NewOrder, and \(p_P\) represents the probability that a Payment transaction accesses a remote customer warehouse. The sweep ranges from \((0\%, 0\%)\) to \((90\%, 90\%)\), with \((1\%, 15\%)\) corresponding to the standard TPC-C configuration.

随着跨 partition 比率的增加，Gradus 比 Tigon 的性能下降低了 4.29%，并且比 Sundial 低了 30.25%。这是由于 Gradus 可以让热数据的 metadata 保留在 HCR 中，避免了频繁的消息通信，并且避免了冷数据访问导致的热数据先逐出而在后续访问中重新移入导致的trashing。

对于 YCSB，我们使用 50% 的读写比例，并且改变负载的偏斜程度。zipfan theta 从 0.5 - 0.9，Sys 的吞吐上升了 6.82%，这是由于偏斜性的上升使得数据的冷热更加分明。而在极端偏斜的情况下(0.99)，Sys 的性能下降，这是由于事务冲突加剧导致 abort rate 上升

#### System Scalability
为了测试系统的 Scalability，我们将 host 数量从 1 增长到 8，并且将每个 host 的数据量保持不变。

### 消融测试
在不同情况读写以及偏斜情况下运行消融测试
纯 ownership
ownership + message anycast
ownership + message anycast + hotset
ownership + message anycast + hotset + promotion
Sundial

Workload: tpcc small hcr, tpcc large hcr, ycsb r50 small hcr, ycsb r50 large hcr,  ycsb r100 small hcr, ycsb r100 large hcr
### 参数敏感性测试
hotset：size、sample 概率
promotion：size、sample 概率


Motivation 意见
2.2 指明讲的是谁
Shared-Nothing 不要大写
结构图补充一下协议流程
2.3 不说 adaption，直接合并到 2.2 说这种 sharing 方式本身就会有 threshing 的问题
2.3 扩展一下 threshing 导致的开销在哪（data copy，index 管理，节点间的协调），2.4 讲一下我们的 dual-path 是如何解决这些开销的。
2.4 第一句，dual path   
2.4 基于观察，使用 dual path，写完写一下 dual path 有什么好处。
challenge 2：inter-Transaction 和 intral-Transaction
Efficient Non-HCR Cold Data Sharing. 标题改一下
段内小标题小写


Design 意见
3.2.1
第一段可以简单点
第二段把设计目标说清楚了，状态定义说清楚了，但是设计思路没说，导致后面看起来很突兀，为什么有下面这些小节？
这句话因果关系不对：By guaranteeing that local data access occurs if and only if the host holds the appropriate owner-ship, Gradus ensures strict cache coherence at the tuple level：

3.2.2
这一节：缺少铺垫的先导细节：数据、元数据的摆放，owner是什么？owner和tuple的映射等等，导致后面直接说过程时，信息缺失：local metadata是什么？消息谁处理？工作线程？单独的线程？如果是工作线程，什么时机？
很容易让人觉得没啥新的东西。
the write owner downgrades its status to Read Ownership
没什么需要额外注意的吗？直接就能downgrade？
Stateless Execution & Anycast Foundation. 感觉可以和下一个小节merge到一起
Upon processing an incoming message, a handler dispatches any necessary control requests and returns immediately without maintaining thread-local context or executing synchronous waiting cycles. 这句话不好理解。


3.2.3
可以配个图
传统为什么要1on1？
Scheduling bottlenecks，这个名词容易引起误解，host-level load smoothing？
Priority Polling & Rationale：看local queue不是等自己的回复吗？什么时机poll，这些都是设计部分，不能缺

3.3
叙述方法：两条独立的路径，而不是hot是cold的提升
第一段：关于两条路径的区别与关联、特点、优势等，都在our approach说清楚了，这里，就是安心叙述hot path的构建过程。
叙述过程应该是：我先assume有一个hotset，我该怎么组织数据和访问数据（按着读者关心的顺序来叙述）。

然后，再跟大家讲hotset怎么获得，怎么switch，当然，这里也缺一个思路和总体流程的叙述
Hot Target Definition.：讲了如何辨别热，如何辨别冷？

Hotset Construction & Transition. 第一段引入了跟多数据结构/概念，这个意识是对的，但是引入后并没有解释清楚他们的用途，而且是集中式引入，大家读起来就很confusing了。

swap-based sharing
paragraph 改成加粗，段首没有空格
2.2 最后一段前 call back 一下后面的数据（吞吐降低了多少）
前面说结构时说清楚 HCR 里有 index，后面第三点说频繁的换入换出需要频繁维护 index，带来开销
统一一下名字
our approach 第三点，我们的 index 在 epoch 内是固定的，因此我们可以在 Background 更新，

图：
Hot metadata RD.ownership
画两个 host，Metadata 展平放上面
不同之处高亮出来

desigon overview 首先先讲一下 figure 里的数据结构，并给一个例子说一下整体运行流程。
名字统一且小写。

3.2.1 

Message Anycast.第二段 When a request requires
invalidating existing owners, the handling thread dispatches in-
validation messages and returns immediately without waiting for
ACKs. 主语不清晰
handlers 为什么是 state-less 的（pending）

fig4 


promotion reference bit

我们从 \subsubsection{Hotset Construction \& Transition.} 开始。第一段我们需要重新写。现在这里花了很多篇幅去介绍 slot，然而我现在觉得这没必要，我想把这种实现细节埋藏起来。

第一段我们给一个整体的视图，首先介绍在 sample 后，我们会定期构建新的 hotset（不使用 Reconstructing 这样的描述）并完成切换。具体而言这涉及到几个细分的步骤。首先，在前面我们采样的单位是 host，而这里我们需要获取一个全局的 hotset，因此第一步我们要将所有 host 的 maintenance thread  采样结果进行合并排序，并截取前 k 个作为 hotset。这一步就是合并。到这一步每个 host 都有了相同的 hotset view，下一步就是根据这个 view 完成新 hotset 数据结构的初始化。这一步会遇到一个问题，如果我们使用完全后台并行的方式构建 hotset，即 worker 正常执行事务， maintainance 线程同时在后台构建 hotset，那么对于一个 item，maintainance 线程可能已经完成了其 hotset 中 entry 的初始化，然而前台工作线程在执行事务时修改了这个 item 的状态，例如删除了这个 item，那么 maintainance 线程将无法获知这个消息，随后在切换时，这个已经被删除掉的 item 就会重新出现在 hotset 中，造成不一致。暂时抛开这个问题不谈，假如我们在某一刻构造好了 hotset，我们需要开始进行 hotset 的切换，这时我们有两种办法：一种是所有 worker 都拥有一个指针的引用，这个指针指向 hotset，这样切换时只需要原子地修改这个指针的值即可；另一种方式是 worker 在运行新事务之前主动检查 hotset 是否更新。然而这两种方法是不可行的，原因在于 hotset 中包含了 item 的控制信息（例如 CC metadata），这两种切换方式都会遇到一个问题，那就是有些线程通过 cold 路径访问并维护 item 的并发控制信息，而有些线程则通过新的 hot 路径访问。一个同时可以解决这两个问题的简单方案是在开始构造 hotset 时就将所有 worker 都暂停在一个事务执行完毕，开始执行新事务之前的这个阶段，并在 hotset 构建完毕以后恢复这些线程的执行。然而这样的简单方案会遇到很严重的性能问题，随着 hotset 的尺寸越来越大，构建 hotset 的时间会呈线型增长，因此精确地识别出一些操作可以放在暂停 worker 之前进行，从而降低 worker 被暂停的时间。

\subsubsection{Hotset Construction \& Transition.}
Periodically, \sysname constructs a new global hotset from local sampling logs and transitions worker execution to this updated view.
This process begins by merging and sorting the top candidates collected across all host-local maintenance threads, establishing an identical global top-$m$ hotset view on every host.
Each host then initializes the new hotset data structures based on this shared view.
However, executing this construction and transition safely introduces two fundamental consistency hazards.
First, constructing the hotset purely in the background alongside active transactions risks state divergence: if a worker mutates or deletes a tuple while a background thread initializes its hotset entry, the stale initialized entry will resurrect upon activation, corrupting data integrity.
Second, simply swapping a global hotset pointer or having workers poll for map updates allows threads to cross the transition boundary asynchronously.
Because hotset entries embed active concurrency control metadata, asynchronous switching causes protocol divergence, where some workers manage a tuple via the software cold path while others concurrently use the new hot path.

A straightforward solution to both hazards is forcing global worker quiescence at transaction boundaries before starting hotset construction, keeping workers paused until the new hotset is fully built and activated.
However, this naive approach severely degrades performance because the pause duration scales linearly with hotset size.
To eliminate this bottleneck, \sysname precisely identifies non-conflicting preparation operations that can safely run off-path while workers continue executing, confining the synchronous worker pause strictly to state-mutating transitions.



With the global top-$m$ view established, maintenance threads on each host compare it against the active hotset $H$ to categorize tuples into retained ($R$), removed ($D$), and inserted ($I$) sets.
Transitioning worker access to this updated view requires reallocating slot metadata authority between the software cold path and the hardware HCR path.
Executing these state mutations concurrently with active transactions introduces severe consistency hazards.
For instance, if a worker accesses a tuple via the software ownership protocol while a background thread simultaneously initializes its HCR slot, their concurrency control mechanisms diverge, inevitably causing dirty reads or state corruption.
To guarantee strict single-authority invariants, worker threads must reach global quiescence at transaction boundaries before state-mutating updates take place.

To minimize worker stall duration, \sysname decouples non-conflicting preparation steps from the critical path, confining worker pauses strictly to state-mutating operations.
Off-path, maintenance threads derive a deterministic slot mapping $P$ that assigns reclaimed slots released by $D$ to inserted tuples $I$.
Concurrently, maintenance threads allocate a new hotset map $H'$ and pre-populate all retained entries $R$ from $H$, allowing workers to continue transaction processing against $H$ without interruption.
Once off-path preparation finishes, \sysname pauses worker threads at transaction boundaries and confirms global quiescence via a CXL barrier.
During this synchronous pause, primary nodes initialize HCR metadata for inserted tuples by inheriting state from their cold-path directory entries, while any host holding write ownership flushes its dirty payload to CXL memory using \texttt{clwb} before revoking its cold-path ownership.
A final CXL barrier confirms slot initialization across all nodes, after which maintenance threads resolve newly initialized slots into $H'$, atomically swap active map pointers to $H'$, and resume worker execution.


Crucially, even for operations requiring ownership invalidation, all control protocol handlers (HandleReadReq, HandleWriteReq, and HandleInvAck) are designed to be completely stateless and non-blocking. 
When a worker thread on a primary host receives a request requiring ownership invalidation, it dispatches invalidation messages to existing owner hosts and returns immediately without waiting for ACKs. 
Instead of binding context to thread-local memory, Gradus embeds protocol state directly into the records and messages: the record’s metadata maintains invalidation state (e.g., a pending field tracking outstanding invalidation ACKs), while message payloads carry requester context (e.g., originating host_id and thread_id) that is echoed back through returning ACKs. 
This enables any available worker thread to process an incoming ACK, update the in-record pending state, and, upon receiving the final ACK, route the response using the context embedded in the message. 
Because handler execution carries no thread-bound state, any active worker thread on the target host can service incoming ownership messages interchangeably. This thread-agnostic property provides the critical foundation for decoupling control message processing from specific thread bindings, allowing threads to cooperatively process incoming messages and significantly reduce message queuing delays.

\begin{table}[t]
  \centering
  \caption{Effect of the YCSB key count on the first post-shift
  hotset-switch pause. The hotset size is fixed at 131,072 records.
  Pause time is averaged across eight hosts.}
  \label{tab:key-count-pause}
  \begin{tabular}{rrrr}
    \toprule
    Key count & Precompute (ms) & Pause-all (ms) & Reduction (\%) \\
    \midrule
     50,000 & 106.84 & 358.88 & 70.23 \\
    100,000 & 106.98 & 384.05 & 72.15 \\
    200,000 & 108.47 & 410.20 & 73.56 \\
    400,000 & 111.49 & 440.64 & 74.70 \\
    \bottomrule
  \end{tabular}
\end{table}

\begin{table}[t]
  \centering
  \caption{Effect of the hotset size on the first post-shift
  hotset-switch pause. The YCSB key count is fixed at 400,000.
  Hotset size is measured in records, and pause time is averaged
  across eight hosts.}
  \label{tab:hotset-size-pause}
  \begin{tabular}{rrrr}
    \toprule
    Hotset size & Precompute (ms) & Pause-all (ms) & Reduction (\%) \\
    \midrule
     32,768 &  28.69 & 257.77 & 88.87 \\
     65,536 &  53.87 & 320.77 & 83.21 \\
    131,072 & 111.58 & 432.77 & 74.22 \\
    262,144 & 223.70 & 637.15 & 64.89 \\
    \bottomrule
  \end{tabular}
\end{table}


为了测试 hotset switch 的开销 和我们做的优化带来的效果。我们使用 YCSB-A，theta=0.99 搭建了一个动态变化的负载。我们对比的是一种在构建hotset之前就直接将所有worker暂停的保守方案。我们从两个维度作为自变量进行了实验：一个维度是固定 hotset 大小为 1,310,720 record，即 10 MB HCR，key number 为  2,400,000、4,800,000、9,600,000、19,200,000；第二组是固定 key number 为，HCR 容量为 1 MiB、5 MiB、10 MiB、20 MiB

Partially coherent CXL shared memory allows in-memory databases  to expand beyond host-local memory through direct access to  shared records. It combines a small hardware-coherent region (HCR)  with a much larger non-coherent region (NCR). Existing designs  allocate per-record HCR metadata to coordinate accesses to NCR-  resident data. Under capacity pressure, admitting cold records can  evict reusable hot metadata, causing repeated registration and costly  cross-host coordination. We present Gradus, an in-memory transac-  tional database that decouples record access from HCR admission.  The core design is an adaptive dual-path architecture, which retains  hot metadata in HCR while serving cold accesses through software  ownership without per-record HCR entries. Gradus further intro-  duces thread-agnostic message handling to reduce queuing delays,  and a lightweight hotset switching mechanism to adapt to changes  in access patterns. Evaluation with TPC-C and YCSB demonstrates  that Gradus achieves higher throughput and better scalability than  existing approaches under bounded HCR capacity.