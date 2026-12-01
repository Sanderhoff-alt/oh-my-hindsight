# `pg-bank-sharding`

[English](README.md)

面向 **oh-my-hindsight** 的 PostgreSQL 按 Bank 分表扩展。该扩展在同一租户 Schema 内按 Bank 拆分 8 张核心数据面表（`STORE_TABLES`），保持存量 Bank 留在原共享表不动，仅对新建 Bank 或新客户通过 `MemoriesExtension` 进行混合分流。

> **当前状态**：已完成架构设计，待编码实现。

## 文档

- [设计文档（简体中文）](DESIGN.zh-CN.md)
- [Design Document (English)](DESIGN.md)
