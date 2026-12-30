# MongoDB-Lab

比较 MongoDB 单机上按用户和订单状态查询最近 20 笔订单的三种索引配置。查询按 `created_at`、`_id` 双降序返回，以订单编号打破时间戳并列。返回金额等业务字段，便于区分索引扫描与回表。

| 组别 | 索引配置 | 比较目的 |
| --- | --- | --- |
| A | 仅默认 `_id_` | 测量无业务索引时的扫描和排序 |
| B | A 加 `{user_id: 1}` | 观察按用户缩小候选集的效果 |
| C | B 加 `{user_id: 1, status: 1, created_at: -1, _id: -1}` | 衡量有序复合索引的增量收益 |

## 环境与离线检查

使用 Python 3.12 和 [requirements.txt](requirements.txt) 中的依赖。资源采样与实例管理针对 Windows、PowerShell 5.1 和本地磁盘布局设计，实验使用 MongoDB 9.0.2。以下命令在项目根目录执行，只显示帮助或运行离线测试，不启动服务、连接数据库或生成订单。

```powershell
python -B main.py
python -B scripts/generate_orders.py --help
python -B scripts/standalone_lab.py --help
python -B scripts/performance_lab.py --help
python -B scripts/verify_performance.py --help
python -B -m unittest discover -s tests -p 'test_*lab.py' -v
```

缺少固定输入时，依赖该数据的只读用例会跳过。[生成器测试](tests/test_generate_orders.py)另会创建独立副本，用于验证分布、固定种子、排序及防覆盖行为，不在上面的命令中。

## 脚本与输入

- [合成数据](scripts/generate_orders.py)使用固定种子生成订单、均匀与热点请求、预期答案和 SHA-256 清单。`--out` 必须指定新目录。原始毫秒时间在装载时转换为 UTC BSON Date。
- [资源预检](scripts/resource_check.py)采集 Windows 可用内存、提交余量、换页、C/D/E 盘空间及端口状态，写入本地采样目录。
- [只读连接检查](scripts/mongo_check.py)是独立的联网入口。依次使用进程中的 `MONGO_LAB_URI`、本地 `.env`、默认回环地址的 27017 端口。它不用于选择写入目标。
- [实例管理](scripts/standalone_lab.py)负责隔离启动、进程身份核对、精确 CRUD、订单导入、有序结果验证和正常停机。
- [索引对照](scripts/performance_lab.py)复用实例管理，采集驱动事件、数据库 Profiler 和执行计划，随后单独计时。
- [结果校验](scripts/verify_performance.py)按批次目录名读取本地输入、计时及追踪文件，离线核对有序 ID、关联关系、统计值和停机记录。

公开仓库提供实现和测试，未附历史输入、数据库文件、原始追踪或机器配置。单机和对照脚本默认预览，需要固定输入及本地路径配置。生成任意新批次不会替代固定输入。校验脚本也需要对应的原始结果目录。

## 实例隔离

[配置示例](config/standalone.example.json)仅说明字段。实际配置位于被忽略的 `config/standalone.local.json`，`data_root` 和 `mongod` 对应独立实验根目录及服务端程序。二者受固定路径指纹约束，示例中的空值不能启动实例。配置缺失、路径未获准、输入指纹不符或资源不足时不得启动。

显式指定 `--run` 会创建新目录、启动回环地址 27117 上的独立进程并写入数据。脚本校验端口、进程创建时间、可执行文件、角色、数据库目录和缓存配置。只对本次启动且通过身份核验的进程执行正常关闭，保留实验目录。身份异常时应先核对本地记录，不按进程名强制关闭。

## 计量范围

对照使用相同的 10,000 条合成订单，按 ABC、BCA、CAB 轮换。每次预热 100 条，再串行重放 1,000 条均匀请求。诊断客户端通过命名空间与唯一标记关联命令事件和服务端记录。诊断结束后恢复并检查 Profiler 配置，正式计时使用无监听器的普通客户端。

P50、P95 按成功请求的完整游标读取耗时取最近秩。短请求的驱动计时或服务器整数毫秒可能为零，正式计时使用 `perf_counter_ns`。成功吞吐量等于成功数除以整轮墙钟秒数。先计算同轮相对变化，再取三轮中位数。单机、预热后的串行查询不能代表生产并发上限或分布式性能。
