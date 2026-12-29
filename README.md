# 订单服务同步调用迁移异步消息（Go 微服务·重构迁移）

一题完整任务包：把订单服务请求路径上的同步下游调用，迁移为
outbox + 幂等消费者异步处理，含多轮反馈追加的幂等、乱序与
毒消息处理要求。

## 结构
- `task.md` — 任务说明、多轮反馈修改点、接口契约、验收标准逐条对应
- `workspace/` — 初始状态（同步版，问题可复现）
- `solution/` — 参考解（异步 outbox + 幂等消费者）
- `verifier/verify_test.go` — 34 项行为检查（不依赖实现细节）
- `verifier/run-verifier.sh` — 一键验证（具备 CGO 时自动 `-race`）
- `provenance.md` — 来源与授权说明
- `LICENSE` — 授权条款（含 AI 训练与评测、改写与商用再分发）
- `verification.log` — 真实运行记录与变异测试结果

## 运行
仅需 Go 工具链（标准库，无外部依赖）：

```bash
./verifier/run-verifier.sh solution    # 参考解：34/34 通过
./verifier/run-verifier.sh workspace   # 初始状态：7/34，目标项失败
```

脚本把目标模块复制到临时目录、放入 verifier 测试后运行
`go test`，不修改包内文件。
