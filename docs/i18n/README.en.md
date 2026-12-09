# Dotomation — Project overview

**English** | [日本語](README.ja.md) | [한국어](README.ko.md) | [简体中文](README.zh-CN.md)

This page is a project overview, not a complete translation. Follow the linked primary documentation for detailed commands and current behavior.

Dotomation is a Python toolkit for coordinating Dots agents, preserving work context, and reviewing progress through recorded evidence.

## What it provides

- Two operating modes: `dots-only` for Dots-led work and `sub-dots` for a local session steering Dots subagents.
- Direct mail, replies, status boards, session memory, and checkpointed task loops through `tools/dots.py`.
- A reverse MCP bridge in `tools/subdots.py`, plus monitoring and pilot helpers with role and acknowledgement gates.

## Getting started

Start with the mode comparison in the [main README](../../README.md), then read the matching mode guide. Python 3.9+ is required by the standard-library tools. Configure only the hosts and agent routes you are authorized to use.

## Support and limits

- This toolkit supplies coordination tools and contracts; it does not itself provide a model account or an agent runtime.
- Available hosts, permissions, quota, and live verification depend on the selected environment. Monitoring records are not proof that a task succeeded.

## Frequently asked questions

### Which operating mode should I choose?

Choose `dots-only` for Dots-led execution or `sub-dots` when an existing local session will steer Dots subagents. The mode documents describe their different setup and quota paths.

### Does monitoring automatically establish completion?

No. Progress records, replies, and observed checks are separate evidence. Review the relevant output and verification record before accepting a result.

## Documentation

- [README](../../README.md)
- [Dots-only mode](../../modes/dots-only/README.md)
- [Sub-dots mode](../../modes/sub-dots/README.md)
- [Feature matrix](../../FEATURES.md)
- [Direct mail](../../workflows/direct-mail.md)
