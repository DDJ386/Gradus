# Outline

## Background and motivation

### CXL pod 架构及 CXL memory 的部分 cache 一致性
1. 什么是 CXL pod 架构
2. 什么是 CXL memory 的部分 cache 一致性，为什么会有部分 cache 一致性。

### Distributed Database on CXL pod
1. 简单介绍一下 tigon
2. 介绍一下 MEGALON，主要介绍其解决了 tigon 的什么问题。

### Limitations of current works: 
1. 先前工作倾向于将所有数据静态地放置在 DRAM 层，以此获得最优的本地访问性能。然而，该策略默认数据放置是一次性的，缺乏基于数据热度变化在两个层级之间进行启发式动态迁移的机制。随着数据库规模持续增长，这种全量驻留的方式将导致 DRAM 容量需求线性膨胀，即便挂载了 CXL 扩展内存，由于数据无法在 DRAM 与 CXL 之间按需流动，系统的水平扩展能力将受到严重制约。
2. 先前的工作仅仅将 CXL 作为共享内存的工具，没有充分利用 CXL 内存容量大的特性。
3. 在先前的工作中，使用 CXL 进行数据共享需要将数据完整地拷贝到 CXL memory，极端情况下会造成大量冗余。
4. 在先前的工作中，一个节点访问远端节点的数据时必须请求远端节点将数据及其元数据拷贝进 CXL memory，而对于 working set 大于 CXL memory 容量的场景，频繁的换入换出会由于抖动导致性能显著下降


## Design
### Overview
随着数据规模的扩大，会发生两个问题：1. 本地 DRAM 可能不够用，这时一个简单的处理方式是使用 CXL memory 作为 local 的扩展，然而这样一个简单的处理方式会进一步引发两个问题，首先是先前的工作并没有根据数据的访问特征对数据的位置进行优化，数据会随机地分布在 local 和 CXL 中，这可能导致一些频繁被访问的数据被放置在 CXL 中，没有充分利用本地 DRAM 低延迟和高带宽的特性；其次是对那些被随机放到 CXL 中的数据，在 sharing 过程中仍需进行一次额外的拷贝，造成不必要的开销。2. 随着数据规模的扩大，需要共享的元数据可能超过 HWcc 限制，而基于动态准入的方案在这种情况下会陷入严重的抖动问题。因此我们设计了一种全新的架构，使得数据可以根据访问热度在本地与 CXL 之间灵活迁移，并且使用固定的 hotset 以降低抖动情况。使用固定 hotset，当 hotset miss 情况发生时我们不能直接将 request 的数据移入 hotset，因此我们引入了 ownership 机制以在无需 HWcc 的情况下共享数据。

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

### Message anycast
发现：在当前的系统中，每一个 worker 只会与其他 host 中 worker id 相同的线程进行通信，而 worker 线程处理消息的方式是主动查看 message box，这会导致 requester 的请求无法及时得到处理。而实际上很多请求，例如 ownership 获取请求，不严格需要相同 worker id 的线程处理。相反，同一个 host 上的任何一个 worker 都可以处理来自其他 host 的任意一个 worker 的请求。因此我们引入了 message anycast 机制，使得一些 message 可以不指定唯一一个接收者，多个工作线程都可以获取并处理这类 message。
方式：将多个 worker 合并为一个 group，每个 group 有一个 public queue，每个 worker 还有一个 private queue。sender 将 message 投入目标 worker 所在的 group queue 中；worker 在处理 message 时，依次扫描 public queue 和 private queue。在扫描 public queue 时，对于每一个扫描到的 message，检查自己是否可以处理，如果不能处理，则将 message 塞入能处理这个 message 的 worker 的 private queue 中。


### split CC 


## Evaluation

### RQ1: 使用分层存储能够扩大数据库容量并且基于热度的 promotion 要优于静态随机分配
自变量：Dataset size / Local DRAM capacity：0.5x，1x，2x，4x，8x，16x
纵轴：Throughput
BaseLine A：Tigon （在 1x 往上应该没有结果）
BaseLine B：不进行 promote
BaseLine C：初始随机将数据 promote 到 DRAM，将 DRAM 预算填满，运行时只按需 demote，不再 promote
BaseLine D：运行时根据热度 promote

### RQ2：固定 hotset 是否真的解决了 trashing
实验 1：HCR Size Sensitivity

实验 2：HCR Records Count Sensitivity

实验 3：HCR miss rate

### RQ3：无 HCR 的 ownership 有多慢
自变量：skew 程度
BaseLine A：使用完全可以覆盖的 HCR
BaseLine B：完全不使用 HCR 做 hotset

### RQ4：message any cast 带来的性能提升有多少
实验 1： 不同 group size 情况下吞吐量对比
实验 2： 不同 group size 下平均 message 等待时间对比
