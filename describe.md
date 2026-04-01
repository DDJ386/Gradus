# GradusMessage
GradusMessage 共有6种message类型，分别为read, write, insert, delete, scan and invalidate. 每种message都有request和response类型。在handler中，每种message都需要有对应的handler。

## Read
Read request handler 由该数据的 primary node 接收（可以用CHECK保证），它需要正确管理Read Ownership，Read Ownership是一种 Shared Ownership，多个节点可以共享，但是不能与Write Ownership同时存在（通过is_shared标记区分）
