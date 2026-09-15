# Outline

## Background and motivation

### 什么是 CXL


### CXL pod 架构及 CXL memory 的部分 cache 一致性
1. 什么是 CXL pod 架构
2. 什么是 CXL memory 的部分 cache 一致性，为什么会有部分 cache 一致性。
引导未来机架 CXL 设想

### Distributed Database on CXL pod
现在已经有基于 CXL pod 的分布式数据库，它们的结构可以由 [图] 描述。总体来讲，它们将 CXL 作为一种 cross host sharing 的途径。数据经过 partition 被分为多个分区，并按照分区结果放到不同 host 上。当一个 host 需要访问另一个 host 的数据时，它会请求对方将数据迁移到 shared region 的 NCR 中，并且在 HCR 中创建条目以管理 NCR 中数据的 cache 一致性，随后这个 host 就可以直接访问 shared region 中的数据而无需额外的通信。通过这种方式，在提交时就无需与其他 host 进行通信，避免了传统分布式数据库中的 2PC。另外基于访问的时间局部性，之前访问过的元素在下一次访问时，有较大的可能仍停留在 shared region 中，从而可以在全程无需其他 host 协调的情况下完成访问。
然而现有的研究仅仅只将 CXL 作为主机间的共享内存使用，而海量的非共享数据仍是存放在主机本地内存中，这与我们对基于 CXL 的分离式内存架构的设想是不相符的。在分离式内存架构中，计算节点往往只有很有限的 DRAM 资源，而数据主要存储在拥有大量存储的存储节点中。因此基于 CXL 的分离式内存架构应该是像 [图] 描述的那样，数据主要存放在 CXL 内存中，类似存储节点的功能，而计算节点本身只保留少量 DRAM 用于自身运行与数据缓存。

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
Sys 是一款基于 CXL pod 架构的内存 OLTP 数据库。与现有的 CXL pod 数据库不同，Sys 能够充分利用 CXL 的大容量以及共享特性，并将有限的 HCR 资源调配给频繁访问的数据，从而在 HCR 资源有限的情况下仍然能保持较高的吞吐。
Sys 的架构如 [图] 所示，数据最初被放置在 CXL memory 上，并都被视为是冷数据，通过 ownership 机制进行访问。在运行时 Sys 会检测事务的访问模式以及热度，并将数据分为 cold、shared hot 和 non-shared hot 三部分。其中 shared hot 数据通过 hotset 机制访问，non-shared hot 则部分则会被迁移到 local DRAM。

### Ownership 机制
原则：ownership 分为 read ownership 和 write ownership，拥有 ownership 的 host 可以缓存对应的数据，拥有 write ownership 的 host 可以写入对应的数据。
流程：
    read/write：尝试获取 read ownership，若没有 ownership，则向 primary node 发送请求。primary node 解决 ownership 冲突并将 ownership 赋予请求者。获取到对应 ownership 后方可继续执行 read/write 操作。
    read_request_handler：若 record 处于 shared 状态，则直接赋予请求者 read ownership。否则，向 owner 发送 invalidate 信息，成功 invalidate 后将 ownership 赋予请求者
    write_request_handler：向所有 owner 发送 invalidate 消息，当所有 owner 确认放弃 ownership 后，将 ownership 赋予请求者

### hotset 机制
整体流程：采样+周期性重建
采样过程：类似 TinyLFU 和 Nap，worker 线程将需要采样的 key 插入一个环形缓冲区，maintenance 线程不断从缓冲区中取出数据并维护一个 top-k 集合。维护集合的方式为：先将数据通过 count-min sketch 获取其粗略的访问计数，随后维护一个最多 k 个元素的小顶堆。
重建过程：
    1. 确定 hotset 集合：maintenance 线程将 top-k 集合拷贝进 SWcc 中的 buffer 并刷新 cache line，接着所有 host 上的 maintenance 线程经过一个同步点，确保所有 maintenance 线程都已经成功将 top-k 集合发布在 SWcc 中，随后 maintenance 线程扫描所有 buffer，合并相同元素并维护一个 top-m 的集合，这个集合即为新的 hotset。
    2. 构建 hotset：maintenance 线程首先将所有的 worker 阻塞在执行新事物之前，随后 maintenance 线程经过一个同步点确保所有 maintenance 线程都完成这一过程。随后 maintenance 线程根据 hotset 集合构建哈希表并初始化 metadata。完成后 maintenance 线程解除对 worker 线程的阻塞。

### 数据 promotion
目标：仅把本机独占访问且近期有本地访问的数据放入 DRAM；维护开销小，并允许频率估计有误差。

实现采用 TinyLFU + CLOCK。对普通 local row read 以概率 `p` 采样；候选数据必须不在 hotset、仍在 CXL、metadata 有效且未加 row lock、无 pending 请求，并且本机拥有唯一 ownership。候选的本地访问频率记录在 Count-Min Sketch 中；远端访问单独记录，远端 sketch 非零时不准入。Sketch 按配置的周期右移衰减。

每个 promotion slot 保存 metadata、CXL value 指针和 key；metadata 记录 DRAM 指针、slot、dirty 与 referenced 位。准入时按表的固定 value size 分配 DRAM，并以“频率/字节数”与 CLOCK victim 比较：只有候选密度更高才淘汰 victim。CLOCK 每次最多扫描 `clock_scan_limit` 个 slot；referenced 位提供二次机会，victim 还必须能 try-lock metadata，且有效、未加锁、无 pending、仍由本机独占。按字节预算原子预留空间，可一次淘汰多个 victim 后完成拷贝并发布 DRAM 指针。

访问 DRAM 副本会设置 referenced 位；若 ownership 即将发布给其他节点，先在 metadata latch 下将 dirty 数据回写 CXL、释放 DRAM，但暂不立即移除 slot。之后 CLOCK 扫描到 local pointer 为空的 slot 时清理它并复用。删除数据则直接 detach、释放副本并清理 slot；进程关闭时逐 slot demote 并回写 dirty 数据。

### Transaction Execution
#### read, write and range query

#### insert and delete

### Message anycast
作为 ownership 的一项优化
发现：在当前的系统中，每一个 worker 只会与其他 host 中 worker id 相同的线程进行通信，而 worker 线程处理消息的方式是主动查看 message box，这会导致 requester 的请求无法及时得到处理。而实际上很多请求，例如 ownership 获取请求，不严格需要相同 worker id 的线程处理。相反，同一个 host 上的任何一个 worker 都可以处理来自其他 host 的任意一个 worker 的请求。因此我们引入了 message anycast 机制，使得一些 message 可以不指定唯一一个接收者，多个工作线程都可以获取并处理这类 message。
方式：将多个 worker 合并为一个 group，每个 group 有一个 public queue，每个 worker 还有一个 private queue。sender 将 message 投入目标 worker 所在的 group queue 中；worker 在处理 message 时，依次扫描 public queue 和 private queue。在扫描 public queue 时，对于每一个扫描到的 message，检查自己是否可以处理，如果不能处理，则将 message 塞入能处理这个 message 的 worker 的 private queue 中。

## Evaluation
### 端到端性能测试
Baseline: 调整后的 tigon，Sundial
Workload: TPCC，YCSB（多种不同负载）
横轴：HCR 容量 {record 数/memory size}

### 消融测试
在不同情况读写以及偏斜情况下运行消融测试
纯 ownership
ownership + message anycast
ownership + message anycast + hotset
ownership + message anycast + hotset + promotion
Sundial

### 参数敏感性测试
hotset：size、sample 概率
promotion：size、sample 概率
