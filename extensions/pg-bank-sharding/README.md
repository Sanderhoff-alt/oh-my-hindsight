# `pg-bank-sharding`

[简体中文](README.zh-CN.md)

Per-bank PostgreSQL table sharding extension for **oh-my-hindsight**. It keeps all tables inside the tenant's existing PostgreSQL schema, leaves existing banks untouched on shared core tables, and routes newly created banks (or newly onboarded customers) to dedicated per-bank `STORE_TABLES` via `MemoriesExtension`.

> **Status**: Design complete; implementation pending.

## Documentation

- [Design Document (English)](DESIGN.md)
- [设计文档 (简体中文)](DESIGN.zh-CN.md)
