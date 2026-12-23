---
name: qa-test-case-generator
description: Use before every KafkaDuo release/update and whenever the user asks to generate or update test cases ("生成测试用例", "更新测试用例", "补 XX 模块用例", "按规则出 vX.Y.Z 测试用例"). Produces/updates docs/test-cases-vX.Y.Z.md following the project test case rules, with priorities P0/P1/P2, normal flows, boundary values and exception scenarios; only executes tests after user confirmation.
---

# QA test case generator

Follow `docs/qa-test-case-rules.md` as the source of truth. Do not invent
behavior: read the current code, diff since the last release tag,
`CHANGELOG.md`, `docs/guide.md`, the previous version's test cases and the
confirmed-decision baseline in the rules.

Workflow:

1. Determine the version (`mygo.json` / CHANGELOG / user input) and read
   `docs/test-cases-vX.Y.Z.md` if it exists.
2. Reuse old case IDs; append new IDs (`<MODULE>-NN`); never reuse retired IDs;
   keep all previous P0 cases.
3. Cover every changed feature plus normal flow, boundary values
   (`min-1/min/min+1/max-1/max/max+1`), exception paths, security guards,
   compatibility, performance/capacity and regressions.
4. Write or update `docs/test-cases-vX.Y.Z.md` with the mandatory 9-column
   table (`用例编号 | 所属模块 | 用例标题 | 前置条件 | 测试步骤 | 测试数据 | 预期结果 | 优先级 | 用例类型`),
   status, confirmed decisions / open questions, and a verified statistics
   table (counts must match the rows).
5. Report summary to the user. Do NOT execute tests before explicit user
   confirmation. If the user says "本次暂不测试" / "只生成不执行", stop after
   the document and mark it as pending execution.
6. After confirmation, execute P0 -> P1 -> P2, then produce a test report and
   defect list in the format defined by the rules.

Environment red lines: isolated temp `KAFKADUO_HOME`, prefer kfake/mock, local
real Kafka/ksqlDB containers on `127.0.0.1` are allowed, never touch remote or
production clusters or real credentials, sanitize evidence.

Release gate: before tagging/releasing `vX.Y.Z`, ensure the current version's
test cases were generated/updated and the confirmation/execution/report
requirements in the rules are satisfied.
