# 独立模型试做记录（Order #22575）

- **试做模型**：Google Gemini Pro（通过独立隔离对话上下文执行单次盲测）。
- **时间界限**：输入副本于 `2026-12-27T12:53:59Z` 准备完毕，答卷于 `2026-12-27T13:00:01Z` 收录完成。
- **盲测隔离边界**：独立子代理仅获得 `task.md` 与 `starter/` 下 5 个起始文件（`engine.py`、`test_base.py`、`sample.json`、`SEED.txt`、`README.md`），未提供 `solution/`、`tests/`、`RUBRIC.md`、`BLOCKING.md` 或任何隐藏测试用例。
- **原始答卷产物**：本目录 `engine.py`（SHA-256: `479d52d44cc9263163c895db134677c2c12060d20d8b80da26c9281bdd8ff3b0`）、`test.py`（24 项自测含 40 组随机压力测试，全部通过）、`notes.md` 均原样保留；`answer.patch` 由 `diff -u starter/engine.py trial/engine.py` 生成。
- **独立判分结果**（由根目录 `python3 verify.py --all` 实跑独立 Oracle `tests/oracle.py` 得出）：
  - 基础回归 `starter/test_base.py`：**8/8 PASS**
  - 独立自测 `trial/test.py`：**24/24 PASS**（含 40 组确定性随机压力与每阶段不变量检查）
  - 隐藏 42 项评测套件：**42/42 PASS（`1.0000`，即 `60.00/60.00`）**（`core 16/16`、`edge 20/20`、`legacy 6/6`）
  - 阻断项（B0–B7）：**0 项**
  - 综合评分：自动化行为 **60.00/60.00** + 结构化审阅 **40.00/40.00** = **100.00/100.00**（详见 `review.json`）。
- **复现命令**：`python3 verify.py --all`；原始重放日志见 `trial/replay.stdout`、`trial/replay.stderr`、`trial/replay.exit` 与 `evidence/report.json`。
