# 从第 14 号事件看懂 V7.4

在 v7.4 目录执行 `node lesson.js`，只读查看最新完成的 E、I 或 J 批次。本文用的是 [实测报告](results/assembly.json) 中的 E 组。原始实验库只保留在本机。若本机没有样例库，先执行 `node run.js 10000` 生成新批次。网关流水随实际并发变化。

~~~powershell
node lesson.js e0301719-4eae-4095-8622-67a1c7dd3445
~~~

## 1. 为什么总装有三个前置事件却写了七条关系？

网关 1、2、3 分别完成三个准备步骤，产生 11、12、13。网关 4 的事件 14 为 motor-1 的总装，依赖前面三步。它同时记录七个零件 101–107 分别装在父件 100 的位置 1–7。前置事件数量描述工艺顺序，装配关系数量描述实物构成。

~~~sql
SELECT parent, child, ok FROM dep WHERE child=14 ORDER BY parent;
SELECT child, parent, pos, exec FROM relation WHERE exec=14 ORDER BY pos;
~~~

事件 14 的 ID、网关流水 103 和对象版本 1 是三种编号。[发送器](sender.js)用 ID 识别重发，中心按网关和代次下的连续流水发现漏传，按对象版本和前一事件防止跳步。网关 5 发来的终检事件 15 使用本机流水 185、对象版本 2、前一事件 14。103 和 185 属于不同流水，不能相减来推断丢了多少条消息。

## 2. 数据库用两次事务回答两个问题

**中心收到过 14 吗？** 在接收事务中检查摘要、ID、对象版本和流水冲突。写入 event_store、inbox、dep，更新网关接收水位，整批提交成功后才发回执。即使原始正文中的 result 为 OK，中心也可能还在等依赖。

**中心已经应用 14 吗？** [调度逻辑](inbox.js)只认已应用凭据。14 先到时记录未满足依赖，上游应用后通过 reverseDep 唤醒。14 晚到时直接匹配现有凭据。满足条件后，中心按 ID 取正文，[投影逻辑](project.js)生成库存和装配关系。状态、进度、凭据、下游唤醒与正式表修改在同一事务提交。网关间的实物交接仍沿用原来的直接 HTTP 通信。

下面的只读查询可区分两种状态。将 14 换成任意事件 ID 即可。

~~~sql
SELECT e.id, i.status, i.leftN,
       json_extract(e.body,'$.event.result') AS reported_result,
       a.id IS NOT NULL AS applied
FROM event_store e
JOIN inbox i ON i.id=e.id
LEFT JOIN applied a ON a.id=e.id
WHERE e.id=14;
~~~

应用完成后，事件 15 才能把 motor-1 推进到版本 2。此时 progress 只有一行指向 15，但仍然能通过 history 查看 14。

~~~sql
SELECT p.entity,p.v,p.last,json_extract(e.body,'$.event.result') AS result
FROM progress p JOIN event_store e ON e.id=p.last
WHERE p.entity='motor-1';
SELECT id,body FROM history WHERE id IN (14,15);
~~~

## 3. 旧方案的开销去了哪里？

A 收到正文后写 Inbox，应用时再将业务事件写入 History，完整消息写入 Progress.value，过一段时间再把 Inbox.body 置空。E 用一行 event_store 保存完整载荷，Progress 只留下 entity、v、last。History 变成下面的视图。视图保存查询定义，读取时需要做关联和 JSON 提取。常用的装配关系和库存仍物化为表，避免每次查询重放所有事件。

~~~sql
CREATE VIEW history AS
SELECT s.id,json_extract(s.body,'$.event') AS body
FROM event_store s JOIN applied a ON s.id=a.id;
~~~

[两轮在线大批次](results/assembly.json)各组均为 10 万台、500,800 条事件。Inbox 表平均从 311.24 MiB 降到 64.39 MiB，Progress 从 185.81 MiB 降到 9.30 MiB。新表也占空间，评估收益应比较整库。A 到 E 的主库缩小 37.1%，估算 WAL 写入减少 53.0%。E 仍需给原始事件和凭据制定保留策略。

## 4. 为什么把 E 设为默认，仍然保留 J？

E 和 A 都使用 SQLite 默认 1000 页自动检查点。J 只在 E 基础上改变检查点调度。业务写线程先把修改提交到 WAL，后台连接再把已提交页面回填到主库。这两个阶段分开，仍然要求 FULL 持久化。WAL 文件峰值看同时占了多少空间，累计写入看反复写了多少帧。

J 对比 E，主库只再小 0.2%，但 COMMIT P95 从 23.15 ms 降到 6.40 ms。代价是 WAL 文件峰值均值由 6.99 MiB 上升至 78.11 MiB。RESTART 允许等待锁，10 ms 是等待预算，长读事务可能阻碍复用。详见 [检查点实现](checkpoint.js)。

## 5. 建议按这个顺序读实验

1. 看 [只读示例](lesson.js) 的六组输出，区分三种编号和两种确认。
2. 看 [消息引擎](inbox.js) 中的 recv、apply、promote，找出前置先到与下游先到哪一步发生区别。
3. 看 [故障结果](results/recovery.json)。接收提交前被杀，重发返回 RECEIVED。接收提交后、投影完成前被杀，重发返回 DUPLICATE，原先的待处理记录继续推进。
4. 看 [重放代码](replay.js) 和 [逐表结果](results/replay.json)。仅当前路线可以用模拟 ID 排出合法顺序。不得把通用跨网关 ID 当成工艺顺序，也不要在重放期间驱动实体设备。
