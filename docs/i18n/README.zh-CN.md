# Dotomation — 项目概览

[English](README.en.md) | [日本語](README.ja.md) | [한국어](README.ko.md) | **简体中文**

本页是项目概览，不是完整翻译。详细命令与当前行为请以链接的主要文档为准。

Dotomation 是用于协调 Dots 智能体、保留工作上下文并根据证据检查进度的 Python 工具集。

## 主要内容

- 提供两种模式：由 Dots 主导的 `dots-only`，以及由本地会话指挥 Dots 子智能体的 `sub-dots`。
- 通过 `tools/dots.py` 提供直接消息、回复、状态面板、会话记忆和带检查点的任务循环。
- `tools/subdots.py` 提供反向 MCP 桥接，另有监控与 pilot 工具，并支持角色和确认应答检查。

## 开始使用

先阅读 [主 README](../../README.md) 的模式比较，再查看对应模式指南。基于标准库的工具需要 Python 3.9 或更高版本。仅配置获得授权的主机和智能体连接路径。

## 支持范围与限制

- 本工具集提供协调工具与契约，不提供模型账户或智能体运行环境。
- 主机、权限、配额以及实际运行验证取决于所选环境。监控记录本身不能证明任务成功。

## 常见问题

### 应该选择哪种模式？

由 Dots 主导执行时选择 `dots-only`；从现有本地会话指挥 Dots 子智能体时选择 `sub-dots`。两种模式的配置与配额路径请查阅各自指南。

### 有进度记录就代表完成了吗？

不是。进度、回复和实际检查结果是不同的证据。接受结果前，需要查看相关产物和验证记录。

## 相关文档

- [README](../../README.md)
- [Dots-only mode](../../modes/dots-only/README.md)
- [Sub-dots mode](../../modes/sub-dots/README.md)
- [Feature matrix](../../FEATURES.md)
- [Direct mail](../../workflows/direct-mail.md)
